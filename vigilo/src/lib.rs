//! Application operations and evaluator contracts for embedding Vigilo.
//!
//! Runtime implementation stays private. Hosts own process setup and presentation;
//! standalone operations expose bounded typed values without database internals.

extern crate self as vigilo;

#[cfg(test)]
#[path = "../build_support.rs"]
mod build_support;

#[cfg(test)]
#[path = "../tests/support/publisher.rs"]
mod publisher_fixture;

mod agent_client;
mod blob_storage;
mod case_reader;
mod circuit_breaker;
pub mod cli;
mod context;
mod contracts;
mod core_evaluators;
mod dataset_ingestion;
mod db;
mod deferred_runtime;
mod evaluator_abi;
mod evaluator_artifacts;
mod evaluator_companions;
mod evaluator_package;
mod evaluator_requests;
mod evaluators;
mod http_transport;
mod manifest;
mod models;
mod mq;
mod outbox;
mod response_storage;
mod run_admission;
mod run_planning;
mod runtime;

pub mod operations;
pub mod tls;

/// Configuration and native message contracts for harness integrations.
#[path = "contracts/invocation.rs"]
pub mod invocation;

/// Versioned agent response configuration and evidence contracts.
#[path = "contracts/response.rs"]
pub mod response;

/// Pure, bounded interpretation of captured response evidence.
pub mod response_mapping;

/// Operator-authorized evaluator HTTP, snapshot caching and bounded transport.
pub mod evaluator_http;

#[cfg(feature = "release-verifier")]
#[doc(hidden)]
pub use core_evaluators::publisher;
#[cfg(feature = "evaluator-oci-services")]
#[doc(hidden)]
pub use core_evaluators::rehearsal as oci_rehearsal;
