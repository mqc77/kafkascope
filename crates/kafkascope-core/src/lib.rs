//! Core domain logic for Kafkascope.
//!
//! The crate is deliberately UI-agnostic: the GUI and the CLI both talk to the
//! same [`backend::Backend`] implementations.

pub mod backend;
pub mod config;
pub mod decode;
pub mod demo;
pub mod health;
pub mod kafka;
pub mod model;

pub use backend::{Backend, BackendError};
pub use config::{AppConfig, ClusterProfile, SaslMechanism, SecurityProtocol};
pub use model::*;

/// Crate version, surfaced in the UI and in Kafka client ids.
pub const VERSION: &str = env!("CARGO_PKG_VERSION");
