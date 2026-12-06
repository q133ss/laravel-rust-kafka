//! Apache Kafka integration for Laravel Rust.
#![forbid(unsafe_code)]
#![warn(missing_docs)]

pub mod config;
pub mod error;
pub mod message;
pub mod support;

pub use error::{KafkaError, Result};
