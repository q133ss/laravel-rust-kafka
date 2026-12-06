//! Apache Kafka integration for Laravel Rust.
#![forbid(unsafe_code)]
#![warn(missing_docs)]

pub mod config;
pub mod config_callbacks;
pub mod error;
pub mod events;
pub mod manager;
pub mod message;
pub mod producer;
pub mod support;

pub use config_callbacks::ConfigCallbacks;
pub use error::{KafkaError, Result};
pub use manager::KafkaManager;
