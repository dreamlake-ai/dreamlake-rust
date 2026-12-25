use std::{fmt, time::Duration};

use reqwest::{
    ClientBuilder, Method, Response, Url,
    header::{ACCEPT, AUTHORIZATION, CONTENT_TYPE, HeaderValue},
};
use serde_json::Value;

use crate::{
    errors::{Error, ResponseFailure, TransportFailure, refuse},
    sandboxes::Sandboxes,
};

/// Largest success body that is read. A host retains at most 8 MiB of output,
/// which is about 11 MiB as base64 before the JSON around it.
pub const MAX_RESPONSE_BODY_BYTES: usize = 32 * 1024 * 1024;
/// Largest error body that is read to find the server's code.
pub const MAX_ERROR_BODY_BYTES: usize = 64 * 1024;

const BEARER: &str = "Bearer ";
const NO_CODE: &str = "request_failed";

/// A shared connection pool.
///
/// Clones share one pool. A [`Client`] keeps its own clone, so dropping a
/// client leaves this transport and every other client usable.
#[derive(Clone)]
pub struct Transport {
    http: reqwest::Client,
}

impl Transport {
    /// Build a transport with the default connection settings.
    pub fn new() -> Result<Self, Error> {
        Self::from_builder(ClientBuilder::new())
    }

    /// Build a transport from connection settings such as a proxy or root certificates.
    ///
    /// Redirects, retries and verbose connection logs are always switched off
    /// last. A built `reqwest::Client` is not accepted because its policies
    /// could be neither checked nor changed.
    pub fn from_builder(builder: ClientBuilder) -> Result<Self, Error> {
        let built = builder
            .connection_verbose(false)
            .redirect(reqwest::redirect::Policy::none())
            .retry(reqwest::retry::never())
            .build();
        match built {
            Ok(http) => Ok(Self { http }),
            Err(_) => refuse("transport settings are not valid"),
        }
    }
}

impl fmt::Debug for Transport {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Transport").finish_non_exhaustive()
    }
}

/// An authenticated client for one DreamLake server.
///
/// Operations need a Tokio runtime with I/O and time enabled.
#[derive(Clone)]
pub struct Client {
    transport: Transport,
    base: String,
    authorization: HeaderValue,
}

impl fmt::Debug for Client {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Client").finish_non_exhaustive()
    }
}

impl Client {
    /// Use `transport` to reach `remote`, for example `https://api.dreamlake.ai`.
    pub fn new(transport: &Transport, remote: &str, token: &str) -> Result<Self, Error> {
        let Ok(url) = Url::parse(remote) else {
            return refuse("remote must be an http(s) origin");
        };
        if !matches!(url.scheme(), "http" | "https") {
            return refuse("remote must be an http(s) origin");
        }
        if !url.username().is_empty()
            || url.password().is_some()
            || url.query().is_some()
            || url.fragment().is_some()
        {
            return refuse("remote must not have credentials, a query or a fragment");
        }
        if token.is_empty() {
            return refuse("token must not be empty");
        }
        let Ok(mut authorization) = HeaderValue::from_str(&format!("{BEARER}{token}")) else {
            return refuse("token has characters that a header cannot carry");
        };
        authorization.set_sensitive(true);
        Ok(Self {
            transport: transport.clone(),
            base: url.as_str().trim_end_matches('/').to_owned(),
            authorization,
        })
    }

    /// Sandbox operations in one namespace. A leading `@` is optional.
    pub fn sandboxes<'a>(&'a self, namespace: &'a str) -> Sandboxes<'a> {
        Sandboxes::new(self, namespace)
    }

    /// Send exactly one request. The deadline covers sending it and reading the whole answer.
    pub(crate) async fn send(&self, call: Call) -> Result<Value, Error> {
        let mut url = format!("{}{}", self.base, call.path);
        for (index, (name, value)) in call.query.iter().enumerate() {
            url.push(if index == 0 { '?' } else { '&' });
            url.push_str(name);
            url.push('=');
            url.push_str(&encode(value));
        }
        let Ok(url) = Url::parse(&url) else {
            return refuse("request URL is not valid");
        };
        let mut request = self
            .transport
            .http
            .request(call.method, url)
            .header(AUTHORIZATION, self.authorization.clone())
            .header(ACCEPT, "application/json");
        if let Some(body) = call.body {
            request = request.header(CONTENT_TYPE, "application/json").body(body);
        }
        let exchange = async {
            let response = request.send().await.map_err(|error| failure(&error))?;
            self.answer(response).await
        };
        tokio::time::timeout(call.deadline, exchange)
            .await
            .unwrap_or(Err(Error::Timeout))
    }

    async fn answer(&self, response: Response) -> Result<Value, Error> {
        let status = response.status().as_u16();
        if matches!(status, 301 | 302 | 303 | 307 | 308) {
            return Err(Error::Transport(TransportFailure::Redirect));
        }
        if response.status().is_success() {
            let unusable = |reason| Error::Response { status, reason };
            let body = read(response, MAX_RESPONSE_BODY_BYTES)
                .await?
                .ok_or(unusable(ResponseFailure::TooLarge))?;
            let value: Value = serde_json::from_slice(&body)
                .map_err(|_| unusable(ResponseFailure::InvalidJson))?;
            return if value.is_object() {
                Ok(value)
            } else {
                Err(unusable(ResponseFailure::InvalidJson))
            };
        }
        // The status is already known, so an unreadable error body only costs the code.
        let body = match read(response, MAX_ERROR_BODY_BYTES).await {
            Err(Error::Timeout) => return Err(Error::Timeout),
            other => other.ok().flatten().unwrap_or_default(),
        };
        Err(Error::Http {
            status,
            code: self.code(&body).unwrap_or_else(|| NO_CODE.to_owned()),
        })
    }

    /// Retain only a shared, fixed sandbox code from the server's string error field.
    fn code(&self, body: &[u8]) -> Option<String> {
        let body: Value = serde_json::from_slice(body).ok()?;
        let code = body.get("error")?.as_str()?;
        matches!(
            code,
            "invalid_sandbox_request"
                | "sandbox_process_not_pipe"
                | "sandbox_stdin_operation_conflict"
                | "sandbox_stdin_operation_limit"
                | "sandbox_stdin_input_unavailable"
                | "sandbox_stdin_host_record_missing"
                | "sandbox_stdin_refused"
                | "sandbox_stdin_outcome_unknown"
                | "sandbox_stdin_target_unavailable"
                | "invalid_sandbox_resource_request"
                | "invalid_sandbox_resource_range"
                | "sandbox_resource_changed"
                | "sandbox_resource_cursor_invalid"
                | "sandbox_resource_directory_changed"
                | "sandbox_resource_directory_too_large"
                | "sandbox_resources_unsupported"
                | "sandbox_resource_unavailable"
                | "sandbox_resource_deadline"
                | "sandbox_resource_budget"
                | "namespace_not_found"
                | "process_not_found"
                | "request_id_conflict"
                | "sandbox_changed"
                | "sandbox_concurrency_limit"
                | "sandbox_delegation_unsupported"
                | "sandbox_generation_mismatch"
                | "sandbox_history_limit"
                | "sandbox_namespace_changed"
                | "sandbox_not_active"
                | "sandbox_not_found"
                | "sandbox_not_stopped"
                | "sandbox_option_unsupported"
                | "sandbox_relay_path_refused"
                | "sandbox_request_aborted"
                | "sandbox_session_unavailable"
                | "sandbox_setup_unavailable"
                | "sandbox_store_busy"
                | "sandbox_store_unavailable"
                | "sandbox_target_unavailable"
                | "sandbox_target_unsupported"
                | "sandbox_terminal_operation_conflict"
                | "sandbox_terminal_operation_limit"
                | "sandbox_terminal_input_unavailable"
                | "sandbox_terminal_host_record_missing"
                | "sandbox_terminal_refused"
                | "sandbox_terminal_outcome_unknown"
                | "sandbox_terminal_record_invalid"
                | "sandbox_terminal_target_unavailable"
                | "sandbox_process_not_terminal"
                | "sandbox_process_not_running"
                | "sandbox_process_changed"
                | "sandbox_unavailable"
                | "unauthorized"
        )
        .then(|| code.to_owned())
    }
}

/// One checked request.
pub(crate) struct Call {
    pub method: Method,
    pub path: String,
    pub query: Vec<(&'static str, String)>,
    pub body: Option<Vec<u8>>,
    pub deadline: Duration,
}

/// Read at most `limit` bytes. `None` means that the body is longer.
async fn read(mut response: Response, limit: usize) -> Result<Option<Vec<u8>>, Error> {
    let mut body = Vec::new();
    while let Some(chunk) = response.chunk().await.map_err(|error| failure(&error))? {
        if chunk.len() > limit - body.len() {
            return Ok(None);
        }
        body.extend_from_slice(&chunk);
    }
    Ok(Some(body))
}

/// Keep only a fixed reason: the original error can hold the URL.
fn failure(error: &reqwest::Error) -> Error {
    if error.is_builder() {
        Error::NotSent("request could not be built".to_owned())
    } else if error.is_timeout() {
        Error::Timeout
    } else if error.is_connect() {
        Error::Transport(TransportFailure::Connect)
    } else {
        Error::Transport(TransportFailure::Exchange)
    }
}

/// JavaScript `encodeURIComponent`.
pub(crate) fn encode(value: &str) -> String {
    const HEX: &[u8; 16] = b"0123456789ABCDEF";
    let mut out = String::with_capacity(value.len());
    for byte in value.bytes() {
        if byte.is_ascii_alphanumeric() || b"-_.!~*'()".contains(&byte) {
            out.push(char::from(byte));
        } else {
            out.push('%');
            out.push(char::from(HEX[usize::from(byte >> 4)]));
            out.push(char::from(HEX[usize::from(byte & 15)]));
        }
    }
    out
}
