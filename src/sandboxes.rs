use std::time::Duration;

use reqwest::Method;
use serde::Serialize;
use serde_json::{Map, Value, json};

use crate::{
    client::{Call, Client, encode},
    errors::{Error, refuse},
};

/// Limits that are checked before a request is sent.
pub mod limits {
    /// Most `argv` items.
    pub const ARGV_ITEMS: usize = 128;
    /// Most UTF-8 bytes in one `argv` item or `env` value.
    pub const ITEM_BYTES: usize = 8192;
    /// Most `env` entries.
    pub const ENV_ENTRIES: usize = 64;
    /// Most UTF-8 bytes in `cwd`.
    pub const CWD_BYTES: usize = 4096;
    /// Most bytes in a process input as JSON, with the default timeout filled in.
    pub const INPUT_BYTES: usize = 60_000;
    /// The server's default `timeoutSeconds`.
    pub const DEFAULT_TIMEOUT_SECONDS: u64 = 600;
    /// Largest `timeoutSeconds`.
    pub const MAX_TIMEOUT_SECONDS: u64 = 1800;
    /// Largest list `limit`.
    pub const MAX_PAGE_SIZE: u64 = 100;
    /// Most UTF-16 code units in a cursor.
    pub const MAX_CURSOR_LENGTH: usize = 256;
    /// Largest logs `waitMs`.
    pub const MAX_LOG_WAIT_MS: u64 = 10_000;
    /// The server's default wait `timeoutMs`.
    pub const DEFAULT_WAIT_MS: u64 = 30_000;
    /// Largest wait `timeoutMs`.
    pub const MAX_WAIT_MS: u64 = 30_000;
    /// Most terminal columns.
    pub const MAX_TERMINAL_COLS: u64 = 500;
    /// Most terminal rows.
    pub const MAX_TERMINAL_ROWS: u64 = 300;
    /// Most bytes in one terminal write, after base64 decoding.
    pub const MAX_TERMINAL_WRITE_BYTES: usize = 16_384;
    /// Largest `transportTimeoutMs`.
    pub const MAX_TRANSPORT_TIMEOUT_MS: u64 = 2_147_483_647;
    /// Largest integer that every client can represent exactly.
    pub const MAX_SAFE_INTEGER: u64 = 9_007_199_254_740_991;
}

const DEFAULT_TRANSPORT_TIMEOUT_MS: u64 = 30_000;
/// Added to a server-side wait: record and access checks run outside that wait.
const WAIT_TRANSPORT_OVERHEAD_MS: u64 = 30_000;

type Query = Vec<(&'static str, String)>;

/// Plain identifiers of a sandbox. A reference carries no token, target or permission.
#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct SandboxReference {
    /// Namespace.
    pub namespace: String,
    /// Sandbox ID.
    pub sandbox_id: String,
}

/// Plain identifiers of a process. A reference carries no token, target or permission.
#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct SandboxProcessReference {
    /// Namespace.
    pub namespace: String,
    /// Sandbox ID.
    pub sandbox_id: String,
    /// Process ID.
    pub process_id: String,
}

/// Check a sandbox reference: `{namespace, sandboxId}`.
pub fn sandbox_reference(input: &Value) -> Result<SandboxReference, Error> {
    let value = fields(input, "Sandbox reference", &["namespace", "sandboxId"])?;
    Ok(SandboxReference {
        namespace: reference_namespace(value)?,
        sandbox_id: reference_id(value, "sandboxId")?,
    })
}

/// Check a process reference: `{namespace, sandboxId, processId}`.
pub fn sandbox_process_reference(input: &Value) -> Result<SandboxProcessReference, Error> {
    let known = ["namespace", "sandboxId", "processId"];
    let value = fields(input, "Process reference", &known)?;
    Ok(SandboxProcessReference {
        namespace: reference_namespace(value)?,
        sandbox_id: reference_id(value, "sandboxId")?,
        process_id: reference_id(value, "processId")?,
    })
}

/// Sandbox operations in one namespace. See [`Client::sandboxes`].
///
/// Every operation sends at most one request, and only once its future is
/// polled. `options` accepts `{transportTimeoutMs}`: the total time for the
/// request, 1 to 2147483647 ms.
#[derive(Clone, Copy, Debug)]
pub struct Sandboxes<'a> {
    client: &'a Client,
    namespace: &'a str,
}

impl<'a> Sandboxes<'a> {
    pub(crate) fn new(client: &'a Client, namespace: &'a str) -> Self {
        Self { client, namespace }
    }

    /// Process operations in one sandbox. The ID is checked by each operation.
    pub fn processes(&self, sandbox_id: &'a str) -> Processes<'a> {
        Processes {
            sandboxes: *self,
            sandbox_id,
        }
    }

    /// Fixed description of what the API supports. It does not contact a host.
    pub async fn capabilities(&self, options: Option<&Value>) -> Result<Value, Error> {
        let path = format!("{}/capabilities", self.root()?);
        self.send(Method::GET, path, options).await
    }

    /// Create a sandbox: `{requestId, target: {adapter, hostId, enrollmentId}, mode, cwd, osSandbox?}`.
    ///
    /// Repeat the same `requestId` and input to recover the same sandbox.
    pub async fn create(&self, input: &Value, options: Option<&Value>) -> Result<Value, Error> {
        let (path, body) = (self.root()?, create_body(input)?);
        self.request(Method::POST, path, vec![], Some(body), options, 0)
            .await
    }

    /// Get one sandbox.
    pub async fn get(&self, sandbox_id: &str, options: Option<&Value>) -> Result<Value, Error> {
        self.send(Method::GET, self.at(sandbox_id)?, options).await
    }

    /// Obtain a file reference or read a byte range through one resource POST.
    ///
    /// `input` is `{kind: "reference", generation, path}` or
    /// `{kind: "read", reference, offset, length}`. References carry no authority
    /// and are not snapshots. A stale reference fails without automatic refresh.
    /// A lost reply may follow a completed remote read; nothing is retried.
    pub async fn read_resource(
        &self,
        sandbox_id: &str,
        input: &Value,
        options: Option<&Value>,
    ) -> Result<Value, Error> {
        let path = format!("{}/resources/read", self.at(sandbox_id)?);
        let body = resource_body(sandbox_id, input)?;
        self.request(Method::POST, path, vec![], Some(body), options, 0)
            .await
    }

    /// Observe one directory page through one resource-list POST.
    ///
    /// Input is exactly `{version:1, generation, path, cursor}`; cursor is null
    /// initially or the exact returned continuation. Validation and compact
    /// serialization occur on first poll before the transport await. Each page
    /// is reauthorized by the server; a cursor grants no access or snapshot.
    /// No pagination, retry, stale-cursor restart or remote cancellation is added.
    pub async fn list_resources(
        &self,
        sandbox_id: &str,
        input: &Value,
        options: Option<&Value>,
    ) -> Result<Value, Error> {
        let path = format!("{}/resources/list", self.at(sandbox_id)?);
        let body = resource_list_body(sandbox_id, input)?;
        self.request(Method::POST, path, vec![], Some(body), options, 0)
            .await
    }

    /// List one page: `{limit?, cursor?}`.
    pub async fn list(
        &self,
        query: Option<&Value>,
        options: Option<&Value>,
    ) -> Result<Value, Error> {
        let mut pairs = Query::new();
        if let Some(query) = query {
            let value = fields(query, "List query", &["limit", "cursor"])?;
            if let Some(limit) = value.get("limit") {
                let limit = integer(limit, "limit", 1, limits::MAX_PAGE_SIZE)?;
                pairs.push(("limit", limit.to_string()));
            }
            push_cursor(&mut pairs, value)?;
        }
        self.request(Method::GET, self.root()?, pairs, None, options, 0)
            .await
    }

    /// Refuse new starts and ask to cancel unfinished processes. Repeat to check again.
    pub async fn stop(&self, sandbox_id: &str, options: Option<&Value>) -> Result<Value, Error> {
        let path = format!("{}/stop", self.at(sandbox_id)?);
        self.send(Method::POST, path, options).await
    }

    /// Mark a stopped sandbox deleted. Removes no files and no host records.
    pub async fn delete(&self, sandbox_id: &str, options: Option<&Value>) -> Result<Value, Error> {
        self.send(Method::DELETE, self.at(sandbox_id)?, options)
            .await
    }

    fn root(&self) -> Result<String, Error> {
        let name = self.namespace.strip_prefix('@').unwrap_or(self.namespace);
        // A URL parser would remove a dot segment and so change the route.
        if blank(name) || name == "." || name == ".." {
            return refuse("namespace must be a name");
        }
        Ok(format!("/namespaces/{}/sandboxes", encode(name)))
    }

    fn at(&self, sandbox_id: &str) -> Result<String, Error> {
        record_id(sandbox_id, "sandboxId")?;
        Ok(format!("{}/{sandbox_id}", self.root()?))
    }

    async fn send(
        &self,
        method: Method,
        path: String,
        options: Option<&Value>,
    ) -> Result<Value, Error> {
        self.request(method, path, vec![], None, options, 0).await
    }

    async fn request(
        &self,
        method: Method,
        path: String,
        query: Query,
        body: Option<Vec<u8>>,
        options: Option<&Value>,
        server_wait_ms: u64,
    ) -> Result<Value, Error> {
        let call = Call {
            method,
            path,
            query,
            body,
            deadline: deadline(options, server_wait_ms)?,
        };
        self.client.send(call).await
    }
}

/// Process operations in one sandbox. See [`Sandboxes::processes`].
#[derive(Clone, Copy, Debug)]
pub struct Processes<'a> {
    sandboxes: Sandboxes<'a>,
    sandbox_id: &'a str,
}

impl Processes<'_> {
    /// Start a process: `{requestId, generation, argv, cwd?, env?, timeoutSeconds?, terminal?}`. No shell is involved.
    ///
    /// `terminal: {cols, rows}` asks for a PTY of that size. Without it the process uses pipes.
    ///
    /// Repeat the same `requestId` and input to recover the same process; a new
    /// ID can run the command twice.
    pub async fn start(&self, input: &Value, options: Option<&Value>) -> Result<Value, Error> {
        let (path, body) = (self.base()?, start_body(input)?);
        self.sandboxes
            .request(Method::POST, path, vec![], Some(body), options, 0)
            .await
    }

    /// Start once, then observe sequential logs with required closed local limits
    /// `{totalTimeoutMs:1..=300000,maxPages:1..=1000,maxOutputBytes:1..=8388608}`.
    ///
    /// Snapshots are made at first poll before the first await. An unpolled future
    /// does nothing. Dropping a polled future cancels local observation and returns
    /// no result/error or partial progress; it never cancels the remote process.
    /// No retries, implicit EOF, background producer or remote cleanup are added.
    /// Output is admitted whole-page; limits do not bound total transport allocation.
    pub async fn run(
        &self,
        input: &Value,
        limits: &Value,
        options: Option<&Value>,
    ) -> Result<RunResult, RunError> {
        use tokio::time::{Instant, sleep_until};
        let preflight = || -> Result<_, Error> {
            let path = self.base()?;
            let body = start_body(input)?;
            let limits = fields(
                limits,
                "Run limits",
                &["totalTimeoutMs", "maxPages", "maxOutputBytes"],
            )?;
            let total = integer(
                member(limits, "totalTimeoutMs"),
                "totalTimeoutMs",
                1,
                300_000,
            )?;
            let pages = integer(member(limits, "maxPages"), "maxPages", 1, 1000)?;
            let bytes = integer(
                member(limits, "maxOutputBytes"),
                "maxOutputBytes",
                1,
                8_388_608,
            )?;
            let start_timeout = deadline(options, 0)?;
            let log_timeout = deadline(options, limits::MAX_LOG_WAIT_MS)?;
            let generation = integer(
                &input["generation"],
                "generation",
                1,
                limits::MAX_SAFE_INTEGER,
            )?;
            let request_id = input["requestId"]
                .as_str()
                .ok_or_else(|| Error::NotSent("requestId must be a string".to_owned()))?
                .to_owned();
            Ok((
                path,
                body,
                total,
                pages,
                bytes,
                start_timeout,
                log_timeout,
                generation,
                request_id,
            ))
        };
        let (
            path,
            body,
            total,
            max_pages,
            max_bytes,
            start_timeout,
            log_timeout,
            generation,
            request_id,
        ) = preflight().map_err(|_| RunError::NotSent)?;
        let until = Instant::now() + Duration::from_millis(total);
        let mut progress = RunProgress {
            version: 1,
            request_id,
            generation,
            created: None,
            process: None,
            output: RunOutput {
                encoding: "base64".to_owned(),
                chunks: vec![],
                decoded_bytes: 0,
                pages_read: 0,
                cursor: None,
                truncated: false,
                complete: false,
            },
        };
        let mut phase = RunPhase::Start;
        let ack = match run_request(
            self.sandboxes.client,
            Call {
                method: Method::POST,
                path: path.clone(),
                query: vec![],
                body: Some(body),
                deadline: start_timeout,
            },
            until,
        )
        .await
        {
            Ok(value) => value,
            Err(RunRequestFailure::Deadline) => {
                return run_finish(progress, phase, RunReason::Deadline);
            }
            Err(RunRequestFailure::Request(error)) => {
                return Err(run_failure(phase, error, progress));
            }
        };
        if !ack
            .as_object()
            .is_some_and(|m| m.len() == 2 && m.contains_key("process") && m.contains_key("created"))
            || !ack["created"].is_boolean()
        {
            return Err(run_failure(
                phase,
                Error::LogStreamResponseInvalid,
                progress,
            ));
        }
        let process = match run_process(&ack["process"], self.sandbox_id, generation, None) {
            Ok(process) => process,
            Err(error) => return Err(run_failure(phase, error, progress)),
        };
        let id = process.id.clone();
        let unknown = process.state == "unknown";
        progress.created = ack["created"].as_bool();
        progress.process = Some(process);
        if unknown {
            return run_finish(progress, phase, RunReason::Unknown);
        }
        phase = RunPhase::Logs;
        let mut follow = false;
        loop {
            let now = Instant::now();
            if now >= until {
                return run_finish(progress, phase, RunReason::Deadline);
            }
            let remaining = until.saturating_duration_since(now).as_millis() as u64;
            let wait = if follow {
                remaining
                    .min(log_timeout.as_millis() as u64)
                    .saturating_sub(WAIT_TRANSPORT_OVERHEAD_MS)
                    .min(limits::MAX_LOG_WAIT_MS)
            } else {
                0
            };
            let mut query = vec![];
            if let Some(cursor) = &progress.output.cursor {
                query.push(("cursor", cursor.clone()));
            }
            query.push(("waitMs", wait.to_string()));
            let page = match run_request(
                self.sandboxes.client,
                Call {
                    method: Method::GET,
                    path: format!("{path}/{id}/logs"),
                    query,
                    body: None,
                    deadline: log_timeout,
                },
                until,
            )
            .await
            {
                Ok(value) => value,
                Err(RunRequestFailure::Deadline) => {
                    return run_finish(progress, phase, RunReason::Deadline);
                }
                Err(RunRequestFailure::Request(error)) => {
                    return Err(run_failure(phase, error, progress));
                }
            };
            if page["output"]["status"] == "available"
                && !page["output"]["chunks"]
                    .as_array()
                    .is_some_and(|v| v.len() <= 128)
            {
                return Err(run_failure(
                    phase,
                    Error::LogStreamResponseInvalid,
                    progress,
                ));
            }
            let control = match stream_page(&page, self.sandbox_id, &id, Some(generation)) {
                Ok(c) => c,
                Err(e) => return Err(run_failure(phase, e, progress)),
            };
            let process =
                match run_process(&page["process"], self.sandbox_id, generation, Some(&id)) {
                    Ok(p) => p,
                    Err(e) => return Err(run_failure(phase, e, progress)),
                };
            // All fields below were checked before changing any accepted progress.
            let mut chunks = vec![];
            let mut count = 0u64;
            if let Some(values) = page["output"]["chunks"].as_array() {
                for chunk in values {
                    let data = chunk["data"].as_str().expect("validated chunk data");
                    count += base64_length(data).expect("validated base64") as u64;
                    if !data.is_empty() {
                        chunks.push(RunChunk {
                            stream: chunk["stream"]
                                .as_str()
                                .expect("validated stream")
                                .to_owned(),
                            data: data.to_owned(),
                        });
                    }
                }
            }
            progress.output.pages_read += 1;
            let unknown = process.state == "unknown";
            progress.process = Some(process);
            if control.reason == Some(LogStreamEndReason::Gap) {
                return run_finish(progress, phase, RunReason::Gap);
            }
            if control.reason == Some(LogStreamEndReason::Unavailable) {
                return run_finish(progress, phase, RunReason::Unavailable);
            }
            progress.output.truncated |= page["output"]["truncated"]
                .as_bool()
                .expect("validated truncated");
            if count > max_bytes - progress.output.decoded_bytes {
                return run_finish(progress, phase, RunReason::OutputLimit);
            }
            progress.output.chunks.extend(chunks);
            progress.output.decoded_bytes += count;
            progress.output.cursor = control.cursor;
            follow = !control.has_more;
            if unknown {
                return run_finish(progress, phase, RunReason::Unknown);
            }
            if control.reason == Some(LogStreamEndReason::Terminal) {
                progress.output.complete = !progress.output.truncated;
                return run_finish(progress, phase, RunReason::Terminal);
            }
            if progress.output.decoded_bytes == max_bytes {
                return run_finish(progress, phase, RunReason::OutputLimit);
            }
            if progress.output.pages_read == max_pages {
                return run_finish(progress, phase, RunReason::PageLimit);
            }
            if follow {
                sleep_until((now + Duration::from_millis(100)).min(until)).await;
            }
        }
    }

    /// Get one process. The state `unknown` is not final.
    pub async fn get(&self, process_id: &str, options: Option<&Value>) -> Result<Value, Error> {
        let path = self.one(process_id)?;
        self.sandboxes.send(Method::GET, path, options).await
    }

    /// Last recorded states of every process. It does not contact the host.
    pub async fn list(&self, options: Option<&Value>) -> Result<Value, Error> {
        let path = self.base()?;
        self.sandboxes.send(Method::GET, path, options).await
    }

    /// Find a known process and the cursor of its first output. It starts nothing.
    pub async fn connect(&self, process_id: &str, options: Option<&Value>) -> Result<Value, Error> {
        let path = format!("{}/connect", self.one(process_id)?);
        self.sandboxes.send(Method::GET, path, options).await
    }

    /// Read output: `{cursor?, waitMs?}`. Decode each base64 chunk, then join bytes per stream.
    ///
    /// The output statuses `gap` and `unavailable` do not mean that it was empty.
    pub async fn logs(
        &self,
        process_id: &str,
        query: Option<&Value>,
        options: Option<&Value>,
    ) -> Result<Value, Error> {
        let path = format!("{}/logs", self.one(process_id)?);
        let (mut pairs, mut wait_ms) = (Query::new(), 0);
        if let Some(query) = query {
            let value = fields(query, "Logs query", &["cursor", "waitMs"])?;
            push_cursor(&mut pairs, value)?;
            if let Some(wait) = value.get("waitMs") {
                wait_ms = integer(wait, "waitMs", 0, limits::MAX_LOG_WAIT_MS)?;
                pairs.push(("waitMs", wait_ms.to_string()));
            }
        }
        self.sandboxes
            .request(Method::GET, path, pairs, None, options, wait_ms)
            .await
    }

    /// Construct a lazy, bounded pull iterator over existing logs GETs.
    ///
    /// `query` requires `{totalTimeoutMs: 1..=300000, maxPages: 1..=1000}`
    /// and accepts an optional cursor. Inputs are checked and copied now;
    /// the monotonic budget starts when the first `next` is polled.
    pub fn stream_logs(
        &self,
        process_id: &str,
        query: &Value,
        options: Option<&Value>,
    ) -> Result<LogStream<'_>, Error> {
        self.one(process_id)?;
        let query = fields(
            query,
            "Log stream query",
            &["totalTimeoutMs", "maxPages", "cursor"],
        )?;
        let total_ms = integer(
            member(query, "totalTimeoutMs"),
            "totalTimeoutMs",
            1,
            300_000,
        )?;
        let max_pages = integer(member(query, "maxPages"), "maxPages", 1, 1000)?;
        let mut cursor = Query::new();
        push_cursor(&mut cursor, query)?;
        let transport_ms = deadline(options, limits::MAX_LOG_WAIT_MS)?.as_millis() as u64;
        Ok(LogStream {
            processes: *self,
            process_id: process_id.to_owned(),
            total: Duration::from_millis(total_ms),
            max_pages,
            transport_ms,
            cursor: cursor.pop().map(|(_, value)| value),
            state: None,
            generation: None,
            pages: 0,
            until: None,
            next_read_at: None,
            follow: false,
            pending: false,
            failure: None,
            final_reason: None,
            end: None,
        })
    }

    /// Watch a process: `{timeoutMs?}`. Neither the wait ending nor dropping the future cancels it.
    pub async fn wait(
        &self,
        process_id: &str,
        query: Option<&Value>,
        options: Option<&Value>,
    ) -> Result<Value, Error> {
        let path = format!("{}/wait", self.one(process_id)?);
        let (mut pairs, mut wait_ms) = (Query::new(), limits::DEFAULT_WAIT_MS);
        if let Some(query) = query {
            let value = fields(query, "Wait query", &["timeoutMs"])?;
            if let Some(timeout) = value.get("timeoutMs") {
                wait_ms = integer(timeout, "timeoutMs", 0, limits::MAX_WAIT_MS)?;
                pairs.push(("timeoutMs", wait_ms.to_string()));
            }
        }
        self.sandboxes
            .request(Method::GET, path, pairs, None, options, wait_ms)
            .await
    }

    /// Ask the host to end the process. Only a final state confirms that it ended.
    pub async fn cancel(&self, process_id: &str, options: Option<&Value>) -> Result<Value, Error> {
        let path = format!("{}/cancel", self.one(process_id)?);
        self.sandboxes.send(Method::POST, path, options).await
    }

    /// Queue bytes for an ordinary pipe process: `{generation, operationId, dataBase64}`.
    ///
    /// Data is canonical padded standard base64 of 1 to 16384 bytes. Acceptance
    /// means queued, not consumed. Nothing is retried automatically; after an
    /// unknown outcome only the same operation ID and input refer to the same
    /// retained operation, and recovery is not guaranteed.
    pub async fn write_stdin(
        &self,
        process_id: &str,
        input: &Value,
        options: Option<&Value>,
    ) -> Result<Value, Error> {
        let path = format!("{}/stdin/write", self.one(process_id)?);
        let body = write_body(input)?;
        self.sandboxes
            .request(Method::POST, path, vec![], Some(body), options, 0)
            .await
    }

    /// Queue EOF after preceding bytes: `{generation, operationId}`.
    ///
    /// Await write acknowledgement when ordering matters. Writes and EOF share
    /// operation IDs; reusing one with different input conflicts. Acceptance
    /// does not prove consumption. This does not cancel the host process.
    pub async fn close_stdin(
        &self,
        process_id: &str,
        input: &Value,
        options: Option<&Value>,
    ) -> Result<Value, Error> {
        let path = format!("{}/stdin/close", self.one(process_id)?);
        let body = close_stdin_body(input)?;
        self.sandboxes
            .request(Method::POST, path, vec![], Some(body), options, 0)
            .await
    }

    /// Write bytes to a process's terminal: `{generation, operationId, dataBase64}`.
    ///
    /// `dataBase64` is padded standard base64 of 1 to 16384 bytes. After an
    /// uncertain error, an explicit replay of the same `operationId` and input
    /// may recover the retained result. Recovery is not guaranteed. This SDK
    /// never resends automatically; a new ID can write the bytes twice.
    pub async fn write_terminal(
        &self,
        process_id: &str,
        input: &Value,
        options: Option<&Value>,
    ) -> Result<Value, Error> {
        let path = format!("{}/terminal/write", self.one(process_id)?);
        let body = write_body(input)?;
        self.sandboxes
            .request(Method::POST, path, vec![], Some(body), options, 0)
            .await
    }

    /// Resize a process's terminal: `{generation, operationId, cols, rows}`.
    ///
    /// After an uncertain error, an explicit replay of the same `operationId`
    /// and input may recover a retained result. It is never retried automatically.
    pub async fn resize_terminal(
        &self,
        process_id: &str,
        input: &Value,
        options: Option<&Value>,
    ) -> Result<Value, Error> {
        let path = format!("{}/terminal/resize", self.one(process_id)?);
        let body = resize_body(input)?;
        self.sandboxes
            .request(Method::POST, path, vec![], Some(body), options, 0)
            .await
    }

    fn base(&self) -> Result<String, Error> {
        Ok(format!("{}/processes", self.sandboxes.at(self.sandbox_id)?))
    }

    fn one(&self, process_id: &str) -> Result<String, Error> {
        let base = self.base()?;
        record_id(process_id, "processId")?;
        Ok(format!("{base}/{process_id}"))
    }
}

/// Fixed reasons for ending bounded run observation, never remote cancellation.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
#[non_exhaustive]
pub enum RunReason {
    /// A terminal leader and its drained available output were observed.
    Terminal,
    /// The local total observation budget expired after a validated ACK.
    Deadline,
    /// The maximum number of SDK log dispatches was consumed.
    PageLimit,
    /// The next whole page did not fit, or retained bytes reached the budget.
    OutputLimit,
    /// The server reports unknown state; this is not terminal.
    Unknown,
    /// Output retention no longer includes the requested cursor.
    Gap,
    /// The output cannot be read.
    Unavailable,
}

/// The phase in which a run failed after local admission.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum RunPhase {
    /// Start acknowledgement has not been validated.
    Start,
    /// Start was acknowledged; output observation failed.
    Logs,
}

/// Fixed safe run failure classifications. Dropping a future yields no error.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
#[non_exhaustive]
pub enum RunFailureKind {
    /// The particular request was refused before dispatch.
    NotSent,
    /// A non-success HTTP status was received.
    Http,
    /// A local request time limit expired.
    Timeout,
    /// No complete usable transport response arrived.
    Transport,
    /// A success response did not satisfy the run control envelope.
    ResponseInvalid,
}

/// Validated process identity and termination view, without server metadata.
#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct RunProcess {
    /// Exact process ID returned by start.
    pub id: String,
    /// The selected sandbox ID.
    pub sandbox_id: String,
    /// Exact caller-supplied generation.
    pub generation: u64,
    /// Current recognized process state; unknown is not terminal.
    pub state: String,
    /// Exit code, explicitly absent until known.
    pub exit_code: Option<i64>,
    /// Terminating signal, explicitly absent until known.
    pub signal: Option<i64>,
    /// Only the leader, never its descendants.
    pub leader_termination_confirmed: bool,
    /// Always true; observation cannot prove descendant cleanup.
    pub descendants_may_remain: bool,
}

/// One unchanged canonical base64 chunk. Decode each chunk separately.
#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub struct RunChunk {
    /// stdout, stderr or pty, preserving server order.
    pub stream: String,
    /// Bytes need not be UTF-8; never concatenate encoded strings.
    pub data: String,
}

/// Whole-page retained output, not a hard bound on transport allocation.
#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct RunOutput {
    /// Always base64.
    pub encoding: String,
    /// Nonempty chunks from admitted pages, in original order.
    pub chunks: Vec<RunChunk>,
    /// Decoded retained bytes, at most maxOutputBytes.
    pub decoded_bytes: u64,
    /// Validated pages, including an overflowing, gap or unavailable page.
    pub pages_read: u64,
    /// Last admitted page cursor; never advanced on overflow.
    pub cursor: Option<String>,
    /// Sticky server-reported truncation, including an overflowing page.
    pub truncated: bool,
    /// Terminal and drained available output with no observed truncation.
    pub complete: bool,
}

/// Safe progress. An absent process means unknown start outcome, not no effect.
#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct RunProgress {
    /// Local result format version, always 1.
    pub version: u8,
    /// Original stable caller request ID.
    pub request_id: String,
    /// Original generation.
    pub generation: u64,
    /// Present only after a validated acknowledgement.
    pub created: Option<bool>,
    /// Present only after a validated acknowledgement.
    pub process: Option<RunProcess>,
    /// Previously admitted output, preserved on failure.
    pub output: RunOutput,
}

/// Local composite result, not one HTTP response. Process and created are present.
#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub struct RunResult {
    /// Validated identity and whole-page output.
    #[serde(flatten)]
    pub progress: RunProgress,
    /// Why observation stopped; does not imply remote termination.
    pub reason: RunReason,
}

/// Safe run error: no raw cause, request, response body, URL, argv or env.
#[derive(Clone, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub enum RunError {
    /// Local preflight refused before any request. No input values are retained.
    NotSent,
    /// Failure after local admission; start or later outcome may be unknown.
    Failed {
        /// Start or logs phase.
        phase: RunPhase,
        /// Fixed classification.
        kind: RunFailureKind,
        /// HTTP status only, when established by the transport.
        status: Option<u16>,
        /// Validated safe partial progress; never permission to start again.
        progress: Box<RunProgress>,
    },
}
impl std::fmt::Display for RunError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::NotSent => f.write_str("sandbox run not sent"),
            Self::Failed { phase, kind, .. } => write!(f, "sandbox run {phase:?}: {kind:?}"),
        }
    }
}
impl std::error::Error for RunError {}

fn run_failure(phase: RunPhase, error: Error, progress: RunProgress) -> RunError {
    let (kind, status) = match error {
        Error::NotSent(_) => (RunFailureKind::NotSent, None),
        Error::Http { status, .. } => (RunFailureKind::Http, Some(status)),
        Error::Timeout => (RunFailureKind::Timeout, None),
        Error::Response { .. } | Error::LogStreamResponseInvalid => {
            (RunFailureKind::ResponseInvalid, None)
        }
        _ => (RunFailureKind::Transport, None),
    };
    RunError::Failed {
        phase,
        kind,
        status,
        progress: Box::new(progress),
    }
}
fn run_finish(
    progress: RunProgress,
    phase: RunPhase,
    reason: RunReason,
) -> Result<RunResult, RunError> {
    if progress.process.is_none() {
        Err(run_failure(phase, Error::Timeout, progress))
    } else {
        Ok(RunResult { progress, reason })
    }
}

fn run_process(
    value: &Value,
    sandbox: &str,
    generation: u64,
    id: Option<&str>,
) -> Result<RunProcess, Error> {
    let invalid = || Error::LogStreamResponseInvalid;
    let map = value.as_object().ok_or_else(invalid)?;
    let current_id = value["id"].as_str().ok_or_else(invalid)?;
    record_id(current_id, "processId").map_err(|_| invalid())?;
    let current = integer(
        &value["generation"],
        "generation",
        1,
        limits::MAX_SAFE_INTEGER,
    )
    .map_err(|_| invalid())?;
    let state = value["state"].as_str().ok_or_else(invalid)?;
    if id.is_some_and(|id| id != current_id)
        || value["sandboxId"] != sandbox
        || current != generation
        || ![
            "reserved",
            "dispatching",
            "starting",
            "running",
            "unknown",
            "exited",
            "cancelled",
            "timed_out",
            "failed",
            "not_launched",
        ]
        .contains(&state)
        || !value["leaderTerminationConfirmed"].is_boolean()
        || value["descendantsMayRemain"] != true
    {
        return Err(invalid());
    }
    let nullable = |name: &str| -> Result<Option<i64>, Error> {
        let v = map.get(name).ok_or_else(invalid)?;
        if v.is_null() {
            return Ok(None);
        }
        let n = v.as_f64().ok_or_else(invalid)?;
        if n.fract() != 0.0 || n.abs() > limits::MAX_SAFE_INTEGER as f64 {
            return Err(invalid());
        }
        Ok(Some(n as i64))
    };
    Ok(RunProcess {
        id: current_id.to_owned(),
        sandbox_id: sandbox.to_owned(),
        generation,
        state: state.to_owned(),
        exit_code: nullable("exitCode")?,
        signal: nullable("signal")?,
        leader_termination_confirmed: value["leaderTerminationConfirmed"]
            .as_bool()
            .ok_or_else(invalid)?,
        descendants_may_remain: true,
    })
}

enum RunRequestFailure {
    Deadline,
    Request(Error),
}
async fn run_request(
    client: &Client,
    call: Call,
    until: tokio::time::Instant,
) -> Result<Value, RunRequestFailure> {
    use tokio::time::{Instant, timeout_at};
    let now = Instant::now();
    if now >= until {
        return Err(RunRequestFailure::Deadline);
    }
    // Choose request-versus-total before polling, preserving the accepted
    // iterator semantics during scheduler pauses. Keep the inner timeout whole.
    let bound = until.min(now + call.deadline);
    let request_limited = bound < until;
    match timeout_at(bound, client.send(call)).await {
        Ok(Err(error)) => Err(RunRequestFailure::Request(error)),
        Ok(Ok(value)) if Instant::now() < bound => Ok(value),
        _ if request_limited => Err(RunRequestFailure::Request(Error::Timeout)),
        _ => Err(RunRequestFailure::Deadline),
    }
}

/// Why a bounded log observation ended. This does not prove descendant shutdown.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
#[non_exhaustive]
pub enum LogStreamEndReason {
    /// A terminal leader state and its final output page were observed.
    Terminal,
    /// The caller's page budget was consumed.
    PageLimit,
    /// The observation budget expired, including time spent in the consumer.
    Deadline,
    /// The server reported a cursor gap; no reset is attempted.
    Gap,
    /// Output was unavailable; no reset is attempted.
    Unavailable,
}

/// A successful bounded end, available after `next` returns `Ok(None)`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub struct LogStreamEnd {
    /// Reason for ending observation, not a remote cancellation result.
    pub reason: LogStreamEndReason,
    /// Number of pages returned to the caller.
    pub pages: u64,
    /// Last checked output cursor, or the supplied initial cursor.
    pub cursor: Option<String>,
    /// Last checked process state, including the nonterminal literal `unknown`.
    pub state: Option<String>,
}

/// Borrowing, single-consumer pull observation; no producer task or prefetch.
///
/// Dropping a polled pending `next` cancels its local exchange. The surviving
/// iterator becomes sticky-interrupted and cannot repeat its old cursor.
/// Dropping an unpolled future does nothing. Neither action cancels the process.
/// The transport pool remains caller-owned; remote completion is not proven.
#[derive(Debug)]
pub struct LogStream<'a> {
    processes: Processes<'a>,
    process_id: String,
    total: Duration,
    max_pages: u64,
    transport_ms: u64,
    cursor: Option<String>,
    state: Option<String>,
    generation: Option<u64>,
    pages: u64,
    until: Option<tokio::time::Instant>,
    next_read_at: Option<tokio::time::Instant>,
    follow: bool,
    pending: bool,
    failure: Option<Error>,
    final_reason: Option<LogStreamEndReason>,
    end: Option<LogStreamEnd>,
}

impl LogStream<'_> {
    /// Return the next unchanged page, or a bounded end. Never retries.
    ///
    /// Dropping this future after polling may leave a request unobserved. A
    /// later call returns `Error::LogStreamInterrupted`, never a second GET.
    /// A transport deadline earlier than the total budget stays `Error::Timeout`.
    pub async fn next(&mut self) -> Result<Option<Value>, Error> {
        if self.pending {
            return Err(Error::LogStreamInterrupted);
        }
        if let Some(error) = &self.failure {
            return Err(error.clone());
        }
        if self.end.is_some() {
            return Ok(None);
        }
        // No await precedes this mark, and only complete settlement clears it.
        self.pending = true;
        let result = self.advance().await;
        self.pending = false;
        if let Err(error) = &result {
            self.failure = Some(error.clone());
        }
        result
    }

    /// A natural bounded end only; absent after cancellation, failure or drop.
    pub fn end(&self) -> Option<&LogStreamEnd> {
        self.end.as_ref()
    }

    fn finish(&mut self, reason: LogStreamEndReason) -> Option<Value> {
        self.end = Some(LogStreamEnd {
            reason,
            pages: self.pages,
            cursor: self.cursor.clone(),
            state: self.state.clone(),
        });
        None
    }

    async fn advance(&mut self) -> Result<Option<Value>, Error> {
        use tokio::time::{Instant, sleep_until, timeout_at};
        let until = *self
            .until
            .get_or_insert_with(|| Instant::now() + self.total);
        if let Some(reason) = self.final_reason {
            return Ok(self.finish(reason));
        }
        if Instant::now() >= until {
            return Ok(self.finish(LogStreamEndReason::Deadline));
        }
        if self.pages >= self.max_pages {
            return Ok(self.finish(LogStreamEndReason::PageLimit));
        }
        if let Some(next) = self.next_read_at {
            sleep_until(next.min(until)).await;
        }
        let now = Instant::now();
        let remaining = until
            .saturating_duration_since(now)
            .as_nanos()
            .div_ceil(1_000_000) as u64;
        if remaining == 0 {
            return Ok(self.finish(LogStreamEndReason::Deadline));
        }
        let timeout_ms = remaining.min(self.transport_ms);
        let wait_ms = if self.follow {
            timeout_ms
                .saturating_sub(WAIT_TRANSPORT_OVERHEAD_MS)
                .min(limits::MAX_LOG_WAIT_MS)
        } else {
            0
        };
        let mut query = json!({"waitMs": wait_ms});
        if let Some(cursor) = &self.cursor {
            query["cursor"] = json!(cursor);
        }
        // Keep the transport's own limit independent of our total budget. Otherwise
        // its clipped timeout is indistinguishable from an earlier HTTP-client error.
        let options = json!({"transportTimeoutMs": self.transport_ms});
        let read = self
            .processes
            .logs(&self.process_id, Some(&query), Some(&options));
        // Choose the earlier absolute bound before awaiting. If polling pauses
        // until both bounds expire, their provenance must not depend on which
        // nested timeout happens to be polled first on resumption.
        let read_until = until.min(now + Duration::from_millis(self.transport_ms));
        let request_limited = read_until < until;
        let page = match timeout_at(read_until, read).await {
            // A completed transport failure remains a failure even when delayed
            // polling observes it after our bound. In particular, an intrinsic
            // HTTP-client timeout must not become a clean iterator deadline.
            Ok(Err(error)) => return Err(error),
            Ok(Ok(page)) if Instant::now() < read_until => page,
            // Never deliver a late successful page. The outer timer owns the
            // preselected request/total limit, without a clipped inner timeout.
            _ => {
                return if request_limited {
                    Err(Error::Timeout)
                } else {
                    Ok(self.finish(LogStreamEndReason::Deadline))
                };
            }
        };
        let control = stream_page(
            &page,
            self.processes.sandbox_id,
            &self.process_id,
            self.generation,
        )?;
        self.generation = Some(control.generation);
        self.state = Some(control.state);
        self.pages += 1;
        self.final_reason = control.reason;
        if let Some(cursor) = control.cursor {
            self.cursor = Some(cursor);
            self.follow = !control.has_more;
            self.next_read_at = self.follow.then_some(now + Duration::from_millis(100));
        }
        Ok(Some(page))
    }
}

struct StreamPage {
    generation: u64,
    state: String,
    cursor: Option<String>,
    has_more: bool,
    reason: Option<LogStreamEndReason>,
}

fn stream_page(
    value: &Value,
    sandbox: &str,
    process: &str,
    generation: Option<u64>,
) -> Result<StreamPage, Error> {
    let invalid = || Error::LogStreamResponseInvalid;
    let exact = |value: &Value, keys: &[&str]| {
        value.as_object().is_some_and(|map| {
            map.len() == keys.len() && keys.iter().all(|key| map.contains_key(*key))
        })
    };
    if !exact(value, &["process", "output"]) || !value["process"].is_object() {
        return Err(invalid());
    }
    let p = &value["process"];
    let current = integer(&p["generation"], "generation", 1, limits::MAX_SAFE_INTEGER)
        .map_err(|_| invalid())?;
    let state = p["state"].as_str().ok_or_else(invalid)?;
    let terminal = ["exited", "cancelled", "timed_out", "failed", "not_launched"].contains(&state);
    if p["id"] != process
        || p["sandboxId"] != sandbox
        || generation.is_some_and(|old| old != current)
        || !(terminal
            || ["reserved", "dispatching", "starting", "running", "unknown"].contains(&state))
    {
        return Err(invalid());
    }
    let output = &value["output"];
    let status = output["status"].as_str().ok_or_else(invalid)?;
    let mut control = StreamPage {
        generation: current,
        state: state.to_owned(),
        cursor: None,
        has_more: false,
        reason: None,
    };
    if status == "available" {
        if !exact(
            output,
            &[
                "status",
                "encoding",
                "chunks",
                "nextCursor",
                "hasMore",
                "truncated",
            ],
        ) || output["encoding"] != "base64"
            || !output["truncated"].is_boolean()
        {
            return Err(invalid());
        }
        let cursor = output["nextCursor"].as_str().ok_or_else(invalid)?;
        if cursor.is_empty() || cursor.encode_utf16().count() > limits::MAX_CURSOR_LENGTH {
            return Err(invalid());
        }
        control.has_more = output["hasMore"].as_bool().ok_or_else(invalid)?;
        for chunk in output["chunks"].as_array().ok_or_else(invalid)? {
            if !exact(chunk, &["stream", "data"])
                || !["stdout", "stderr", "pty"]
                    .iter()
                    .any(|s| chunk["stream"] == *s)
                || chunk["data"].as_str().and_then(base64_length).is_none()
            {
                return Err(invalid());
            }
        }
        control.cursor = Some(cursor.to_owned());
        if terminal && !control.has_more {
            control.reason = Some(LogStreamEndReason::Terminal);
        }
    } else {
        if !["gap", "unavailable"].contains(&status)
            || !exact(output, &["status", "reason"])
            || !output["reason"].as_str().is_some_and(|s| !s.is_empty())
        {
            return Err(invalid());
        }
        control.reason = Some(if status == "gap" {
            LogStreamEndReason::Gap
        } else {
            LogStreamEndReason::Unavailable
        });
    }
    Ok(control)
}

fn create_body(input: &Value) -> Result<Vec<u8>, Error> {
    let known = ["requestId", "target", "mode", "cwd", "osSandbox"];
    let value = fields(input, "Sandbox input", &known)?;
    let known = ["adapter", "hostId", "enrollmentId"];
    let target = fields(member(value, "target"), "target", &known)?;
    if member(target, "adapter") != "nymph-host" {
        return refuse("target.adapter must be \"nymph-host\"");
    }
    if member(value, "mode") != "host-workspace" {
        return refuse("mode must be \"host-workspace\"");
    }
    let os_sandbox = value.get("osSandbox");
    if os_sandbox.is_some_and(|value| value != &Value::Bool(false)) {
        return refuse("osSandbox can only be false: no sandbox enforcement is available");
    }
    let mut body = json!({
        "requestId": request_id(value, "requestId")?,
        "target": {
            "adapter": "nymph-host",
            "hostId": object_id(target, "hostId")?,
            "enrollmentId": object_id(target, "enrollmentId")?,
        },
        "mode": "host-workspace",
        "cwd": directory(member(value, "cwd"))?,
    });
    if os_sandbox.is_some() {
        body["osSandbox"] = json!(false);
    }
    Ok(body.to_string().into_bytes())
}

fn start_body(input: &Value) -> Result<Vec<u8>, Error> {
    let known = [
        "requestId",
        "generation",
        "argv",
        "cwd",
        "env",
        "timeoutSeconds",
        "terminal",
    ];
    let value = fields(input, "Process input", &known)?;
    let generation = member(value, "generation");
    let mut body = json!({
        "requestId": request_id(value, "requestId")?,
        "generation": integer(generation, "generation", 1, limits::MAX_SAFE_INTEGER)?,
    });
    let argv = match member(value, "argv") {
        Value::Array(argv) if (1..=limits::ARGV_ITEMS).contains(&argv.len()) => argv,
        _ => {
            return refuse(format!(
                "argv must have 1 to {} strings",
                limits::ARGV_ITEMS
            ));
        }
    };
    for (index, item) in argv.iter().enumerate() {
        text(item, &format!("argv[{index}]"), limits::ITEM_BYTES)?;
    }
    if argv[0] == "" {
        return refuse("argv[0] must not be empty");
    }
    body["argv"] = json!(argv);
    if let Some(cwd) = value.get("cwd") {
        body["cwd"] = json!(directory(cwd)?);
    }
    if let Some(env) = value.get("env") {
        let Value::Object(entries) = env else {
            return refuse("env must be an object");
        };
        if entries.len() > limits::ENV_ENTRIES {
            return refuse(format!(
                "env must have at most {} entries",
                limits::ENV_ENTRIES
            ));
        }
        for (name, item) in entries {
            if !identifier(name) {
                return refuse(
                    "env names must use letters, digits and '_', and must not start with a digit",
                );
            }
            let label = if printable(name) {
                format!("env.{name}")
            } else {
                "env value".to_owned()
            };
            text(item, &label, limits::ITEM_BYTES)?;
        }
        body["env"] = env.clone();
    }
    if let Some(terminal) = value.get("terminal") {
        let size = fields(terminal, "terminal", &["cols", "rows"])?;
        body["terminal"] = json!({
            "cols": columns(size, "terminal.cols")?,
            "rows": rows(size, "terminal.rows")?,
        });
    }
    let timeout = value
        .get("timeoutSeconds")
        .map(|value| integer(value, "timeoutSeconds", 1, limits::MAX_TIMEOUT_SECONDS))
        .transpose()?;
    // The server measures the input with its default deadline filled in.
    body["timeoutSeconds"] = json!(timeout.unwrap_or(limits::DEFAULT_TIMEOUT_SECONDS));
    let measured = body.to_string();
    if measured.len() > limits::INPUT_BYTES {
        return refuse(format!(
            "Process input must be at most {} bytes",
            limits::INPUT_BYTES
        ));
    }
    if timeout.is_some() {
        return Ok(measured.into_bytes());
    }
    if let Value::Object(body) = &mut body {
        body.remove("timeoutSeconds");
    }
    Ok(body.to_string().into_bytes())
}

fn write_body(input: &Value) -> Result<Vec<u8>, Error> {
    let known = ["generation", "operationId", "dataBase64"];
    let value = fields(input, "Terminal write", &known)?;
    let generation = member(value, "generation");
    let body = json!({
        "generation": integer(generation, "generation", 1, limits::MAX_SAFE_INTEGER)?,
        "operationId": request_id(value, "operationId")?,
        "dataBase64": terminal_data(member(value, "dataBase64"))?,
    });
    Ok(body.to_string().into_bytes())
}

fn close_stdin_body(input: &Value) -> Result<Vec<u8>, Error> {
    let value = fields(input, "Pipe close", &["generation", "operationId"])?;
    let body = json!({
        "generation": integer(member(value, "generation"), "generation", 1, limits::MAX_SAFE_INTEGER)?,
        "operationId": request_id(value, "operationId")?,
    });
    Ok(body.to_string().into_bytes())
}

fn resize_body(input: &Value) -> Result<Vec<u8>, Error> {
    let known = ["generation", "operationId", "cols", "rows"];
    let value = fields(input, "Terminal resize", &known)?;
    let generation = member(value, "generation");
    let body = json!({
        "generation": integer(generation, "generation", 1, limits::MAX_SAFE_INTEGER)?,
        "operationId": request_id(value, "operationId")?,
        "cols": columns(value, "cols")?,
        "rows": rows(value, "rows")?,
    });
    Ok(body.to_string().into_bytes())
}

fn columns(size: &Map<String, Value>, label: &str) -> Result<u64, Error> {
    integer(member(size, "cols"), label, 1, limits::MAX_TERMINAL_COLS)
}

fn rows(size: &Map<String, Value>, label: &str) -> Result<u64, Error> {
    integer(member(size, "rows"), label, 1, limits::MAX_TERMINAL_ROWS)
}

fn terminal_data(value: &Value) -> Result<&str, Error> {
    match value.as_str() {
        Some(data)
            if base64_length(data)
                .is_some_and(|length| (1..=limits::MAX_TERMINAL_WRITE_BYTES).contains(&length)) =>
        {
            Ok(data)
        }
        _ => refuse(format!(
            "dataBase64 must be padded standard base64 of 1 to {} bytes",
            limits::MAX_TERMINAL_WRITE_BYTES
        )),
    }
}

/// How many bytes canonical padded standard base64 stands for, or `None` if it is not that.
fn base64_length(data: &str) -> Option<usize> {
    let digits = data
        .strip_suffix("==")
        .or_else(|| data.strip_suffix('='))
        .unwrap_or(data);
    let padding = data.len() - digits.len();
    if !data.len().is_multiple_of(4) {
        return None;
    }
    let mut last = 0;
    for byte in digits.bytes() {
        last = match byte {
            b'A'..=b'Z' => byte - b'A',
            b'a'..=b'z' => byte - b'a' + 26,
            b'0'..=b'9' => byte - b'0' + 52,
            b'+' => 62,
            b'/' => 63,
            _ => return None,
        };
    }
    // Bits of the last digit that no byte uses must be zero, or two texts would mean the same bytes.
    let unused = [0, 0b11, 0b1111][padding];
    (last & unused == 0).then_some(digits.len() * 3 / 4)
}

fn deadline(options: Option<&Value>, server_wait_ms: u64) -> Result<Duration, Error> {
    let explicit = match options {
        Some(options) => {
            fields(options, "Request options", &["transportTimeoutMs"])?.get("transportTimeoutMs")
        }
        None => None,
    };
    let ms = match explicit {
        Some(value) => integer(
            value,
            "transportTimeoutMs",
            1,
            limits::MAX_TRANSPORT_TIMEOUT_MS,
        )?,
        None if server_wait_ms > 0 => server_wait_ms + WAIT_TRANSPORT_OVERHEAD_MS,
        None => DEFAULT_TRANSPORT_TIMEOUT_MS,
    };
    Ok(Duration::from_millis(ms))
}

/// Closed resource fields use fixed errors, never arbitrary caller keys.
fn resource_fields<'v>(value: &'v Value, keys: &[&str]) -> Result<&'v Map<String, Value>, Error> {
    match value.as_object() {
        Some(map) if map.len() == keys.len() && keys.iter().all(|key| map.contains_key(*key)) => {
            Ok(map)
        }
        _ => refuse("Resource input must have exactly the fields for its kind"),
    }
}

fn resource_path(value: &Value) -> Result<&str, Error> {
    let path = text(value, "resource path", 1024)?;
    if path
        .chars()
        .any(|c| c == '\\' || c <= '\u{1f}' || ('\u{7f}'..='\u{9f}').contains(&c))
    {
        return refuse("Resource path contains a forbidden character");
    }
    if !path.is_empty()
        && path
            .split('/')
            .any(|part| part.is_empty() || part == "." || part == ".." || part.len() > 255)
    {
        return refuse("Resource path must contain relative components of at most 255 bytes");
    }
    Ok(path)
}

fn resource_revision(value: &Value) -> Result<&str, Error> {
    match value.as_str() {
        Some(value) if lower_hex(value, 64) => Ok(value),
        _ => refuse("Resource revision must be 64 lowercase hexadecimal characters"),
    }
}

fn resource_body(sandbox_id: &str, input: &Value) -> Result<Vec<u8>, Error> {
    let body = match input.get("kind").and_then(Value::as_str) {
        Some("reference") => {
            let value = resource_fields(input, &["kind", "generation", "path"])?;
            json!({
                "kind": "reference",
                "generation": integer(member(value, "generation"), "generation", 1, limits::MAX_SAFE_INTEGER)?,
                "path": resource_path(member(value, "path"))?,
            })
        }
        Some("read") => {
            let value = resource_fields(input, &["kind", "reference", "offset", "length"])?;
            let reference = resource_fields(
                member(value, "reference"),
                &[
                    "version",
                    "sandboxId",
                    "generation",
                    "path",
                    "rootId",
                    "rootRevision",
                    "fileRevision",
                    "kind",
                    "size",
                ],
            )?;
            let selected = member(reference, "sandboxId").as_str().unwrap_or_default();
            record_id(selected, "reference.sandboxId")?;
            if selected != sandbox_id {
                return refuse("Resource reference must name the selected sandbox");
            }
            let root = member(reference, "rootId").as_str().unwrap_or_default();
            if !(1..=64).contains(&root.len())
                || !root
                    .bytes()
                    .all(|b| b.is_ascii_alphanumeric() || b"_-".contains(&b))
            {
                return refuse(
                    "Resource rootId must contain 1-64 letters, digits, underscores or hyphens",
                );
            }
            let kind = member(reference, "kind").as_str().unwrap_or_default();
            if !matches!(kind, "file" | "directory") {
                return refuse("Resource reference kind must be file or directory");
            }
            json!({
                "kind": "read",
                "reference": {
                    "version": integer(member(reference, "version"), "reference.version", 1, 1)?,
                    "sandboxId": selected,
                    "generation": integer(member(reference, "generation"), "reference.generation", 1, limits::MAX_SAFE_INTEGER)?,
                    "path": resource_path(member(reference, "path"))?,
                    "rootId": root,
                    "rootRevision": resource_revision(member(reference, "rootRevision"))?,
                    "fileRevision": resource_revision(member(reference, "fileRevision"))?,
                    "kind": kind,
                    "size": integer(member(reference, "size"), "reference.size", 0, limits::MAX_SAFE_INTEGER)?,
                },
                "offset": integer(member(value, "offset"), "offset", 0, limits::MAX_SAFE_INTEGER)?,
                "length": integer(member(value, "length"), "length", 1, 131_072)?,
            })
        }
        _ => return refuse("Resource input kind must be reference or read"),
    };
    // Owned compact UTF-8 bytes are complete before the transport is awaited.
    let bytes = body.to_string().into_bytes();
    if bytes.len() > 4096 {
        return refuse("Resource request body exceeds 4096 bytes");
    }
    Ok(bytes)
}

fn resource_list_body(sandbox_id: &str, input: &Value) -> Result<Vec<u8>, Error> {
    let value = resource_fields(input, &["version", "generation", "path", "cursor"])?;
    let version = integer(member(value, "version"), "version", 1, 1)?;
    let generation = integer(
        member(value, "generation"),
        "generation",
        1,
        limits::MAX_SAFE_INTEGER,
    )?;
    let path = resource_path(member(value, "path"))?;
    let cursor = match member(value, "cursor") {
        Value::Null => Value::Null,
        cursor => {
            let c = resource_fields(
                cursor,
                &[
                    "version",
                    "sandboxId",
                    "generation",
                    "path",
                    "rootId",
                    "rootRevision",
                    "hostCursor",
                ],
            )?;
            let selected = member(c, "sandboxId").as_str().unwrap_or_default();
            record_id(selected, "cursor.sandboxId")?;
            let cursor_version = integer(member(c, "version"), "cursor.version", 1, 1)?;
            let cursor_generation = integer(
                member(c, "generation"),
                "cursor.generation",
                1,
                limits::MAX_SAFE_INTEGER,
            )?;
            let cursor_path = resource_path(member(c, "path"))?;
            if selected != sandbox_id || cursor_generation != generation || cursor_path != path {
                return refuse(
                    "Resource cursor must match the selected sandbox, generation and path",
                );
            }
            let root = member(c, "rootId").as_str().unwrap_or_default();
            if !(1..=64).contains(&root.len())
                || !root
                    .bytes()
                    .all(|b| b.is_ascii_alphanumeric() || b"_-".contains(&b))
            {
                return refuse(
                    "Resource cursor rootId must contain 1-64 ASCII letters, digits, underscores or hyphens",
                );
            }
            let host = member(c, "hostCursor").as_str().unwrap_or_default();
            let parts: Vec<_> = host.splitn(4, ':').collect();
            if parts.len() != 3
                || !(1..=4).contains(&parts[0].len())
                || !parts[0].bytes().all(|b| b.is_ascii_digit())
                || parts[1].len() != 13
                || !parts[1].bytes().all(|b| b.is_ascii_digit())
                || !lower_hex(parts[2], 64)
            {
                return refuse("Resource host cursor has invalid syntax");
            }
            json!({"version":cursor_version,"sandboxId":selected,"generation":cursor_generation,"path":cursor_path,"rootId":root,"rootRevision":resource_revision(member(c,"rootRevision"))?,"hostCursor":host})
        }
    };
    let body = json!({"version":version,"generation":generation,"path":path,"cursor":cursor})
        .to_string()
        .into_bytes();
    if body.len() > 8192 {
        return refuse("Resource list request body exceeds 8192 bytes");
    }
    Ok(body)
}

/// Require an object with no unknown key. JSON `null` is a value, not an omission.
fn fields<'v>(
    value: &'v Value,
    label: &str,
    known: &[&str],
) -> Result<&'v Map<String, Value>, Error> {
    let Value::Object(map) = value else {
        return refuse(format!("{label} must be an object"));
    };
    match map.keys().find(|key| !known.contains(&key.as_str())) {
        // Only a plain short name is repeated: other keys may be misplaced values.
        Some(key) if printable(key) => refuse(format!("{label} does not accept \"{key}\"")),
        Some(_) => refuse(format!("{label} has a field that is not accepted")),
        None => Ok(map),
    }
}

/// A missing member fails the check of its own type, like `null`.
fn member<'v>(map: &'v Map<String, Value>, key: &str) -> &'v Value {
    map.get(key).unwrap_or(&Value::Null)
}

fn identifier(name: &str) -> bool {
    name.starts_with(|c: char| c.is_ascii_alphabetic() || c == '_')
        && name.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'_')
}

fn printable(name: &str) -> bool {
    name.len() <= 64 && identifier(name)
}

fn lower_hex(value: &str, length: usize) -> bool {
    value.len() == length
        && value
            .bytes()
            .all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f'))
}

fn record_id(value: &str, label: &str) -> Result<(), Error> {
    if lower_hex(value, 64) {
        return Ok(());
    }
    refuse(format!(
        "{label} must be 64 lowercase hexadecimal characters"
    ))
}

fn object_id<'v>(target: &'v Map<String, Value>, key: &str) -> Result<&'v str, Error> {
    match target.get(key).and_then(Value::as_str) {
        Some(id) if lower_hex(id, 24) => Ok(id),
        _ => refuse(format!(
            "target.{key} must be 24 lowercase hexadecimal characters"
        )),
    }
}

/// A caller-chosen ID: `requestId` or `operationId`.
fn request_id<'v>(input: &'v Map<String, Value>, key: &str) -> Result<&'v str, Error> {
    match input.get(key).and_then(Value::as_str) {
        Some(id)
            if id.len() <= 128
                && id.starts_with(|c: char| c.is_ascii_alphanumeric())
                && id
                    .bytes()
                    .all(|b| b.is_ascii_alphanumeric() || b"._:-".contains(&b)) =>
        {
            Ok(id)
        }
        _ => refuse(format!(
            "{key} must be 1-128 letters, digits, '.', '_', ':' or '-', starting with a letter or digit"
        )),
    }
}

/// Accept integers, including whole numbers in float notation: `2.0` is `2`.
///
/// The enabled float_roundtrip parser uses IEEE-754 values consistently with
/// JavaScript. Whole values must also be within JavaScript's safe integer range.
fn integer(value: &Value, label: &str, min: u64, max: u64) -> Result<u64, Error> {
    let number = value.as_u64().or_else(|| {
        let float = value.as_f64()?;
        let whole = float.fract() == 0.0 && (0.0..=9_007_199_254_740_991.0).contains(&float);
        whole.then_some(float as u64)
    });
    match number {
        Some(number) if (min..=max).contains(&number) => Ok(number),
        _ => refuse(format!("{label} must be an integer from {min} to {max}")),
    }
}

fn text<'v>(value: &'v Value, label: &str, max_bytes: usize) -> Result<&'v str, Error> {
    let Value::String(text) = value else {
        return refuse(format!("{label} must be a string"));
    };
    if text.contains('\0') {
        return refuse(format!("{label} must not contain a NUL character"));
    }
    if text.len() > max_bytes {
        return refuse(format!("{label} must be at most {max_bytes} bytes"));
    }
    Ok(text)
}

fn directory(value: &Value) -> Result<&str, Error> {
    let cwd = text(value, "cwd", limits::CWD_BYTES)?;
    if !cwd.starts_with('/') {
        return refuse("cwd must be an absolute path");
    }
    Ok(cwd)
}

fn push_cursor(pairs: &mut Query, query: &Map<String, Value>) -> Result<(), Error> {
    let Some(cursor) = query.get("cursor") else {
        return Ok(());
    };
    match cursor.as_str() {
        Some(cursor)
            if !cursor.is_empty() && cursor.encode_utf16().count() <= limits::MAX_CURSOR_LENGTH =>
        {
            pairs.push(("cursor", cursor.to_owned()));
            Ok(())
        }
        _ => refuse(format!(
            "cursor must be a non-empty string of at most {} UTF-16 code units",
            limits::MAX_CURSOR_LENGTH
        )),
    }
}

/// Whether JavaScript `trim` would leave nothing.
fn blank(value: &str) -> bool {
    value
        .chars()
        .all(|c| c == '\u{feff}' || (c.is_whitespace() && c != '\u{85}'))
}

fn reference_namespace(value: &Map<String, Value>) -> Result<String, Error> {
    match value.get("namespace").and_then(Value::as_str) {
        Some(namespace) if !blank(namespace) => Ok(namespace.to_owned()),
        _ => refuse("Reference namespace must be a non-empty string"),
    }
}

fn reference_id(value: &Map<String, Value>, key: &str) -> Result<String, Error> {
    let id = value.get(key).and_then(Value::as_str).unwrap_or_default();
    record_id(id, key)?;
    Ok(id.to_owned())
}
