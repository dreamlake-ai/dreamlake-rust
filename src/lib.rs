//! DreamLake sandbox pipe and terminal operations.
//!
//! Eighteen wire operations, bounded local [`Processes::run`] and a log iterator
//! over one shared [`Transport`]. Inputs are
//! [`serde_json::Value`] objects with the portable camelCase field names. They
//! are checked before anything is sent; successful JSON is returned as parsed,
//! without response-schema validation by the wire operations. [`LogStream`] validates
//! its control envelope before yielding each unchanged page. See `README.md`.
#![forbid(unsafe_code)]
#![warn(missing_docs)]

mod client;
mod errors;
mod sandboxes;

pub use client::{Client, MAX_ERROR_BODY_BYTES, MAX_RESPONSE_BODY_BYTES, Transport};
pub use errors::{Error, ResponseFailure, TransportFailure};
pub use reqwest::ClientBuilder;
pub use sandboxes::{
    LogStream, LogStreamEnd, LogStreamEndReason, Processes, RunChunk, RunError, RunFailureKind,
    RunOutput, RunPhase, RunProcess, RunProgress, RunReason, RunResult, SandboxProcessReference,
    SandboxReference, Sandboxes, limits, sandbox_process_reference, sandbox_reference,
};
pub use serde_json::{Value, json};

/// Compiles the README examples.
#[cfg(doctest)]
#[doc = include_str!("../README.md")]
struct Readme;
