//! DreamLake sandbox pipe and terminal operations.
//!
//! Fifteen operations over one shared [`Transport`]. Inputs are
//! [`serde_json::Value`] objects with the portable camelCase field names. They
//! are checked before anything is sent; successful JSON is returned as parsed,
//! without any response-schema validation. See `README.md`.
#![forbid(unsafe_code)]
#![warn(missing_docs)]

mod client;
mod errors;
mod sandboxes;

pub use client::{Client, MAX_ERROR_BODY_BYTES, MAX_RESPONSE_BODY_BYTES, Transport};
pub use errors::{Error, ResponseFailure, TransportFailure};
pub use reqwest::ClientBuilder;
pub use sandboxes::{
    Processes, SandboxProcessReference, SandboxReference, Sandboxes, limits,
    sandbox_process_reference, sandbox_reference,
};
pub use serde_json::{Value, json};

/// Compiles the README examples.
#[cfg(doctest)]
#[doc = include_str!("../README.md")]
struct Readme;
