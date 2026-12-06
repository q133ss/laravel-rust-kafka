//! Generates and consumes binary records on a dedicated test topic.
use std::{
    io,
    sync::{
        Arc, Mutex,
        atomic::{AtomicU64, Ordering},
    },
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};

use bytes::Bytes;
use laravel_rust_kafka::{
    KafkaManager,
    config::KafkaConfig,
    consumer::{Offset, TopicPartition},
    error::HandlerError,
    handler::handler_fn,
    message::{
        Message,
        raw::{RawDeserializer, RawSerializer},
    },
};
use rdkafka::{
    ClientConfig,
    admin::{AdminClient, AdminOptions, NewTopic, TopicReplication},
    client::DefaultClientContext,
};

#[derive(Default)]
struct Stats {
    count: u64,
    sum_micros: u128,
    max_micros: u64,
}

fn unix_micros() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_micros()
        .try_into()
        .unwrap_or(u64::MAX)
}

fn env_u64(name: &str, fallback: u64) -> Result<u64, Box<dyn std::error::Error + Send + Sync>> {
    match std::env::var(name) {
        Ok(value) => Ok(value.parse()?),
        Err(std::env::VarError::NotPresent) => Ok(fallback),
        Err(error) => Err(error.into()),
    }
}

fn rss_kib() -> Option<u64> {
    let status = std::fs::read_to_string("/proc/self/status").ok()?;
    status
        .lines()
        .find(|line| line.starts_with("VmRSS:"))?
        .split_whitespace()
        .nth(1)?
        .parse()
        .ok()
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    let brokers =
        std::env::var("KAFKA_TEST_BROKERS").unwrap_or_else(|_| "localhost:19092".to_owned());
    let duration = env_u64("KAFKA_SOAK_SECS", 0)?;
    let limit = env_u64(
        "KAFKA_LOAD_MESSAGES",
        if duration == 0 { 10_000 } else { u64::MAX },
    )?;
    let max_rss_growth = env_u64("KAFKA_SOAK_RSS_GROWTH_KIB", 64 * 1024)?;
    let pace = env_u64(
        "KAFKA_SOAK_BATCH_PAUSE_MS",
        if duration == 0 { 0 } else { 100 },
    )?;
    let topic = format!("laravel-rust-kafka-load-{}", uuid::Uuid::new_v4());
    let admin: AdminClient<DefaultClientContext> = ClientConfig::new()
        .set("bootstrap.servers", &brokers)
        .create()?;
    let new_topic = NewTopic::new(&topic, 1, TopicReplication::Fixed(1))
        .set("retention.bytes", "134217728")
        .set("segment.bytes", "8388608");
    for result in admin
        .create_topics(
            &[new_topic],
            &AdminOptions::new().operation_timeout(Some(Duration::from_secs(30))),
        )
        .await?
    {
        result.map_err(|(topic, error)| io::Error::other(format!("{topic}: {error}")))?;
    }
    let kafka = KafkaManager::new(KafkaConfig {
        brokers,
        consumer_timeout_ms: 100,
        ..Default::default()
    });
    let count = Arc::new(AtomicU64::new(0));
    let stats = Arc::new(Mutex::new(Stats::default()));
    let consumer = kafka
        .consumer([topic.clone()])
        .assign_partitions(vec![TopicPartition::new(&topic, 0, Offset::Beginning)])
        .with_group_id(format!("load-{topic}"))
        .with_commit_batch_size(512)
        .stop_on_failure(true)
        .using_deserializer(RawDeserializer)
        .with_handler(handler_fn({
            let count = count.clone();
            let stats = stats.clone();
            move |msg, _| {
                let count = count.clone();
                let stats = stats.clone();
                async move {
                    let bytes = msg
                        .raw_payload()
                        .ok_or_else(|| HandlerError::new(io::Error::other("missing payload")))?;
                    let (sequence, timestamp) = bytes
                        .split_first_chunk::<8>()
                        .and_then(|(sequence, rest)| {
                            rest.first_chunk::<8>()
                                .map(|timestamp| (*sequence, *timestamp))
                        })
                        .ok_or_else(|| HandlerError::new(io::Error::other("invalid payload")))?;
                    let sequence = u64::from_be_bytes(sequence);
                    let expected = count.fetch_add(1, Ordering::Relaxed);
                    if sequence != expected {
                        return Err(HandlerError::new(io::Error::other(format!(
                            "expected record {expected}, got {sequence}"
                        ))));
                    }
                    let latency = unix_micros().saturating_sub(u64::from_be_bytes(timestamp));
                    let mut stats = stats
                        .lock()
                        .unwrap_or_else(std::sync::PoisonError::into_inner);
                    stats.count += 1;
                    stats.sum_micros += u128::from(latency);
                    stats.max_micros = stats.max_micros.max(latency);
                    Ok(())
                }
            }
        }))
        .build()?;
    let handle = consumer.handle();
    let mut consumed = tokio::spawn(async move { consumer.consume().await });
    let producer = kafka
        .publish(topic.clone())
        .using_serializer(RawSerializer)
        .asynchronous()
        .with_option("linger.ms", 5)
        .build()?;
    let started = Instant::now();
    let mut sampled = started;
    let mut baseline = None;
    let mut last_rss = None;
    let mut sent = 0u64;
    let publish = async {
        while sent < limit && (duration == 0 || started.elapsed() < Duration::from_secs(duration)) {
            let from = sent;
            let to = sent.saturating_add(512).min(limit);
            for sequence in from..to {
                let mut payload = Vec::with_capacity(16);
                payload.extend_from_slice(&sequence.to_be_bytes());
                payload.extend_from_slice(&unix_micros().to_be_bytes());
                producer
                    .produce(Message::new(&*topic).with_body(Bytes::from(payload)))
                    .await?;
            }
            producer.flush().await?;
            sent = to;
            if pace > 0 {
                tokio::time::sleep(Duration::from_millis(pace)).await;
            }
            if sampled.elapsed() >= Duration::from_secs(30) {
                last_rss = tokio::task::spawn_blocking(rss_kib).await?;
                if started.elapsed() >= Duration::from_secs(300) && baseline.is_none() {
                    baseline = last_rss;
                }
                println!(
                    "seconds={} published={sent} consumed={} rss_kib={last_rss:?}",
                    started.elapsed().as_secs(),
                    count.load(Ordering::Relaxed)
                );
                sampled = Instant::now();
            }
        }
        tokio::time::timeout(Duration::from_secs(90), async {
            while count.load(Ordering::Relaxed) < sent {
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        })
        .await
        .map_err(io::Error::other)?;
        Ok::<(), Box<dyn std::error::Error + Send + Sync>>(())
    };
    tokio::select! {
        result = publish => {
            handle.stop_consuming();
            consumed.await??;
            result?;
        }
        result = &mut consumed => {
            result??;
            return Err(io::Error::other("consumer stopped before publisher completed").into());
        }
    }

    let stats = stats
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    let elapsed = started.elapsed().as_secs_f64();
    let mean = stats
        .sum_micros
        .checked_div(u128::from(stats.count))
        .unwrap_or(0);
    println!(
        "published={sent} consumed={} seconds={elapsed:.3} messages_per_second={:.0} mean_latency_us={mean} max_latency_us={}",
        stats.count,
        stats.count as f64 / elapsed,
        stats.max_micros
    );
    if let (Some(baseline), Some(last)) = (baseline, last_rss)
        && last.saturating_sub(baseline) > max_rss_growth
    {
        return Err(
            io::Error::other(format!("RSS increased from {baseline} KiB to {last} KiB")).into(),
        );
    }
    Ok(())
}
