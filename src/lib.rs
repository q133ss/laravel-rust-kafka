#![doc = include_str!("../README.md")]
#![forbid(unsafe_code)]
#![warn(missing_docs)]

#[cfg(feature = "avro")]
pub mod avro;
pub mod committer;
pub mod config;
pub mod config_callbacks;
pub mod console;
pub mod consumer;
pub mod error;
pub mod events;
pub mod handler;
pub mod kafka;
pub mod logging;
pub mod manager;
pub mod message;
pub mod prelude;
pub mod producer;
pub mod provider;
pub mod support;
pub mod testing;

pub use config_callbacks::ConfigCallbacks;
pub use error::{KafkaError, Result};
pub use manager::KafkaManager;
pub use provider::KafkaServiceProvider;
