use std::{
    collections::{BTreeMap, BTreeSet},
    hash::Hash,
    sync::{Arc, Mutex, RwLock},
    time::Duration,
};

use apache_avro::Schema;
use async_trait::async_trait;
use indexmap::IndexMap;
use schema_registry_converter::{
    async_impl::schema_registry::{
        SrSettings, get_referenced_schema, get_schema_by_id_and_type,
        get_schema_by_subject_and_version,
    },
    schema_registry_common::{RegisteredSchema, SchemaType},
};
use tokio::sync::OnceCell;

use crate::{KafkaError, Result};

/// The PHP sentinel for the latest registered version.
pub const LATEST_VERSION: i32 = -1;
const CACHE_CAPACITY: usize = 256;
const MAX_REFERENCES: usize = 64;

/// An Avro subject/version mapping, optionally with a local definition and its registered ID.
#[derive(Clone, Debug)]
pub struct KafkaAvroSchema {
    subject: String,
    version: Option<u32>,
    definition: Option<Arc<ResolvedAvroSchema>>,
}

impl KafkaAvroSchema {
    /// Selects an explicit version or `LATEST_VERSION`.
    pub fn new(subject: impl Into<String>, version: i32) -> Result<Self> {
        let version = match version {
            LATEST_VERSION => None,
            n if n > 0 => Some(n as u32),
            _ => {
                return Err(KafkaError::SchemaRegistry(
                    "schema version must be positive or -1".into(),
                ));
            }
        };
        let subject = subject.into();
        if subject.trim().is_empty() {
            return Err(KafkaError::SchemaRegistry(
                "schema subject must not be empty".into(),
            ));
        }
        Ok(Self {
            subject,
            version,
            definition: None,
        })
    }

    /// Selects the latest schema under a subject.
    pub fn latest(subject: impl Into<String>) -> Self {
        Self {
            subject: subject.into(),
            version: None,
            definition: None,
        }
    }

    /// Supplies a verified definition and wire ID for encoding without a registry request.
    pub fn with_definition(mut self, schema: ResolvedAvroSchema) -> Self {
        self.definition = Some(Arc::new(schema));
        self
    }

    /// Returns the configured subject.
    pub fn name(&self) -> &str {
        &self.subject
    }

    /// Returns the configured version or `LATEST_VERSION`.
    pub fn version(&self) -> i32 {
        self.version
            .map_or(LATEST_VERSION, |version| version as i32)
    }

    /// Returns a locally supplied definition.
    pub fn definition(&self) -> Option<&ResolvedAvroSchema> {
        self.definition.as_deref()
    }
}

/// A parsed Avro schema and its references under a Confluent schema ID.
#[derive(Debug)]
pub struct ResolvedAvroSchema {
    pub(super) id: u32,
    pub(super) schema: Schema,
    pub(super) references: Vec<Schema>,
}

impl ResolvedAvroSchema {
    /// Parses the definition and its referenced schemas.
    pub fn parse<'a>(
        id: u32,
        definition: &str,
        references: impl IntoIterator<Item = &'a str>,
    ) -> Result<Self> {
        if id == 0 {
            return Err(KafkaError::SchemaRegistry(
                "schema ID must be positive".into(),
            ));
        }
        let (schema, references) = Schema::parse_str_with_list(definition, references)
            .map_err(|error| KafkaError::SchemaRegistry(error.to_string()))?;
        Ok(Self {
            id,
            schema,
            references,
        })
    }

    /// ID used in the wire prefix.
    pub fn id(&self) -> u32 {
        self.id
    }

    /// Parsed Apache Avro schema.
    pub fn schema(&self) -> &Schema {
        &self.schema
    }

    pub(super) fn all_schemata(&self) -> Vec<&Schema> {
        self.references
            .iter()
            .chain(std::iter::once(&self.schema))
            .collect()
    }
}

/// Retrieves registered Avro schemas by subject/version and wire ID.
#[async_trait]
pub trait SchemaRegistryClient: Send + Sync {
    /// Fetches the currently selected subject/version.
    async fn subject(&self, name: &str, version: Option<u32>) -> Result<Arc<ResolvedAvroSchema>>;
    /// Resolves an Avro schema by its wire ID.
    async fn id(&self, id: u32) -> Result<Arc<ResolvedAvroSchema>>;
}

/// Provides topic mappings and writer schemas for an Avro codec.
#[async_trait]
pub trait AvroSchemaRegistry: Send + Sync {
    /// Finds the configured reader/writer schema for a value.
    async fn body_schema(&self, topic: &str) -> Result<Option<Arc<ResolvedAvroSchema>>>;
    /// Finds the configured reader/writer schema for a key.
    async fn key_schema(&self, topic: &str) -> Result<Option<Arc<ResolvedAvroSchema>>>;
    /// Resolves the writer's actual schema.
    async fn writer_schema(&self, id: u32) -> Result<Arc<ResolvedAvroSchema>>;
}

/// Configurable body and key mappings over a schema client.
pub struct TopicSchemaRegistry {
    client: Arc<dyn SchemaRegistryClient>,
    mappings: RwLock<Mappings>,
}

#[derive(Default)]
struct Mappings {
    body: BTreeMap<String, KafkaAvroSchema>,
    key: BTreeMap<String, KafkaAvroSchema>,
}

impl TopicSchemaRegistry {
    /// Creates an empty set of mappings.
    pub fn with_client(client: Arc<dyn SchemaRegistryClient>) -> Self {
        Self {
            client,
            mappings: RwLock::default(),
        }
    }

    /// Adds or replaces a topic value mapping.
    pub fn add_body_schema_for_topic(&self, topic: impl Into<String>, schema: KafkaAvroSchema) {
        self.mappings
            .write()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .body
            .insert(topic.into(), schema);
    }

    /// Adds or replaces a topic key mapping.
    pub fn add_key_schema_for_topic(&self, topic: impl Into<String>, schema: KafkaAvroSchema) {
        self.mappings
            .write()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .key
            .insert(topic.into(), schema);
    }

    /// Returns the configured value mapping without fetching its definition.
    pub fn body_mapping(&self, topic: &str) -> Option<KafkaAvroSchema> {
        self.mappings
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .body
            .get(topic)
            .cloned()
    }

    /// Returns the configured key mapping without fetching its definition.
    pub fn key_mapping(&self, topic: &str) -> Option<KafkaAvroSchema> {
        self.mappings
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .key
            .get(topic)
            .cloned()
    }

    /// Snapshots all configured body mappings.
    pub fn body_mappings(&self) -> BTreeMap<String, KafkaAvroSchema> {
        self.mappings
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .body
            .clone()
    }

    /// Snapshots all configured key mappings.
    pub fn key_mappings(&self) -> BTreeMap<String, KafkaAvroSchema> {
        self.mappings
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .key
            .clone()
    }

    async fn resolve(
        &self,
        mapping: Option<KafkaAvroSchema>,
    ) -> Result<Option<Arc<ResolvedAvroSchema>>> {
        match mapping {
            Some(mapping) => match mapping.definition {
                Some(definition) => Ok(Some(definition)),
                None => self
                    .client
                    .subject(&mapping.subject, mapping.version)
                    .await
                    .map(Some),
            },
            None => Ok(None),
        }
    }
}

#[async_trait]
impl AvroSchemaRegistry for TopicSchemaRegistry {
    async fn body_schema(&self, topic: &str) -> Result<Option<Arc<ResolvedAvroSchema>>> {
        self.resolve(self.body_mapping(topic)).await
    }

    async fn key_schema(&self, topic: &str) -> Result<Option<Arc<ResolvedAvroSchema>>> {
        self.resolve(self.key_mapping(topic)).await
    }

    async fn writer_schema(&self, id: u32) -> Result<Arc<ResolvedAvroSchema>> {
        self.client.id(id).await
    }
}

/// A Confluent registry with topic mappings and bounded lookup caches.
pub type ConfluentSchemaRegistry = TopicSchemaRegistry;

impl ConfluentSchemaRegistry {
    /// Creates a registry with a bounded HTTP timeout and no topic mappings.
    pub fn new(url: impl Into<String>) -> Result<Self> {
        let url = url.into();
        let scheme = url.split_once("://");
        if !matches!(scheme, Some(("http" | "https", host)) if !host.is_empty()) {
            return Err(KafkaError::SchemaRegistry(
                "expected an HTTP(S) registry URL".into(),
            ));
        }
        let settings = SrSettings::new_builder(url)
            .set_timeout(Duration::from_secs(5))
            .build()
            .map_err(|error| KafkaError::SchemaRegistry(error.to_string()))?;
        Ok(Self::from_settings(settings))
    }

    /// Uses custom converter settings for authentication, TLS, or failover.
    pub fn from_settings(settings: SrSettings) -> Self {
        Self::with_client(Arc::new(HttpRegistry {
            settings,
            subjects: Cache::default(),
            ids: Cache::default(),
        }))
    }
}

type Entry = Arc<OnceCell<Arc<ResolvedAvroSchema>>>;
struct Cache<K>(Mutex<IndexMap<K, Entry>>);

impl<K> Default for Cache<K> {
    fn default() -> Self {
        Self(Mutex::default())
    }
}

impl<K: Eq + Hash> Cache<K> {
    fn entry(&self, key: K) -> Entry {
        let mut entries = self
            .0
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if let Some(entry) = entries.shift_remove(&key) {
            entries.insert(key, entry.clone());
            return entry;
        }
        if entries.len() >= CACHE_CAPACITY {
            entries.shift_remove_index(0);
        }
        let entry = Arc::new(OnceCell::new());
        entries.insert(key, entry.clone());
        entry
    }
}

struct HttpRegistry {
    settings: SrSettings,
    subjects: Cache<(String, Option<u32>)>,
    ids: Cache<u32>,
}

#[async_trait]
impl SchemaRegistryClient for HttpRegistry {
    async fn subject(&self, name: &str, version: Option<u32>) -> Result<Arc<ResolvedAvroSchema>> {
        let entry = self.subjects.entry((name.into(), version));
        let cached = entry
            .get_or_try_init(|| async {
                let raw = get_schema_by_subject_and_version(&self.settings, name, version)
                    .await
                    .map_err(schema_error)?;
                self.parse(raw).await
            })
            .await?;
        Ok(cached.clone())
    }

    async fn id(&self, id: u32) -> Result<Arc<ResolvedAvroSchema>> {
        let entry = self.ids.entry(id);
        let cached = entry
            .get_or_try_init(|| async {
                let raw = get_schema_by_id_and_type(id, &self.settings, SchemaType::Avro)
                    .await
                    .map_err(schema_error)?;
                self.parse(raw).await
            })
            .await?;
        Ok(cached.clone())
    }
}

impl HttpRegistry {
    async fn parse(&self, schema: RegisteredSchema) -> Result<Arc<ResolvedAvroSchema>> {
        ensure_avro(&schema)?;
        let mut definitions = Vec::new();
        let mut references = schema.references;
        let mut visited = BTreeSet::new();
        while let Some(reference) = references.pop() {
            if visited.insert((reference.subject.clone(), reference.version)) {
                if visited.len() > MAX_REFERENCES {
                    return Err(KafkaError::SchemaRegistry(
                        "schema has too many references".into(),
                    ));
                }
                let referenced = get_referenced_schema(&self.settings, &reference)
                    .await
                    .map_err(schema_error)?;
                ensure_avro(&referenced)?;
                references.extend(referenced.references);
                definitions.push(referenced.schema);
            }
        }
        tokio::task::spawn_blocking(move || {
            ResolvedAvroSchema::parse(
                schema.id,
                &schema.schema,
                definitions.iter().map(String::as_str),
            )
            .map(Arc::new)
        })
        .await?
    }
}

fn ensure_avro(schema: &RegisteredSchema) -> Result<()> {
    if schema.schema_type != SchemaType::Avro {
        return Err(KafkaError::SchemaRegistry(
            "registry returned a non-Avro schema".into(),
        ));
    }
    Ok(())
}

fn schema_error(error: schema_registry_converter::error::SRCError) -> KafkaError {
    KafkaError::SchemaRegistry(error.to_string())
}
