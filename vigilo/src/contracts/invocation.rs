//! Profile and native JSON contracts for harness invocation. The types describe
//! messages independently of delivery, database ownership and evaluator execution.

#[path = "invocation/payload.rs"]
pub mod payload;
#[path = "invocation/profile.rs"]
pub mod profile;
#[path = "invocation/selector.rs"]
pub mod selector;
#[path = "invocation/wire.rs"]
pub mod wire;

#[cfg(test)]
#[path = "invocation/tests.rs"]
mod tests;
