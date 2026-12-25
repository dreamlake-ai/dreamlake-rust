# DreamLake sandbox SDK for Rust

Nineteen DreamLake sandbox wire operations in this source tree: create and manage
sandboxes, start processes on pipes or a terminal (PTY), read their output, write
to or resize a terminal, observe file references or byte ranges, and queue pipe
input or EOF, and [list one directory page](#directory-pages).
The pinned Git revision below includes all nineteen operations.
The local [bounded `run`](#bounded-run) convenience is also included and adds no
wire operation.

**Public Git source is available.** This crate is not published on crates.io;
`publish = false` remains set. Install the reviewed exact Git revision below.
That revision also includes bounded log iteration. The rest of the DreamLake API is not covered. This
SDK has been tested only against local mock servers.

## Install

```toml
[dependencies]
dreamlake-sdk = { git = "https://github.com/dreamlake-ai/dreamlake-rust", rev = "5e3176e614923cdb0fcd89d8b92be6b9dabf212d" }
tokio = { version = "1.55", features = ["macros", "rt-multi-thread"] }
```

Run `cargo check` in your application to verify the dependency. Commit its
`Cargo.lock` to retain the resolved dependencies. For local development, replace
the Git dependency with `dreamlake-sdk = { path = "/absolute/path/to/dreamlake-rust" }`.

A fresh public Git consumer at the pinned revision passed ten LIST test
functions, including the 208-case corpus: 61 POSTs and 147 local refusals. All
23 source files and the locked dependency checksums matched. Native future-drop,
deadline, continuation and file-reference controls are included in those ten
functions; these counts overlap and are not added. This qualifies the exact Git
revision, not a crates.io package or live-host behavior.

Earlier public Git revision `057ad52b986fce38f7a30160c96796a17ce9e836`
passed thirteen stdin and run test functions with Rust 1.99.0: the
84-case input corpus, the 64-case run corpus, and 27 native run scenarios. These
counts overlap and are not added. All 21 source files and 162 registry checksum
entries matched the locked installation. The three run cancellation cases use
native future drop, which returns no error, value or partial snapshot.

Earlier public Git revision `fb0bd3fdc18680361c7bda39b615d20c5cb00440` passed nine
resource test functions, including its 155-case corpus and native cancellation,
deadline, lost-reply and malformed-response controls. That resource qualification
and the earlier log-iteration qualification were not repeated for this release.
All of these checks use generated local servers; live-host acceptance is separate.
Older Rust versions have not been tried. Building the TLS library needs a C compiler.

## Use

```rust,no_run
use dreamlake_sdk::{Client, Transport, json};

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let transport = Transport::new()?;
    let token = std::env::var("DREAMLAKE_TOKEN")?;
    let client = Client::new(&transport, "https://api.dreamlake.ai", &token)?;
    let sandboxes = client.sandboxes("my-namespace");

    let created = sandboxes
        .create(
            &json!({
                "requestId": "build-42",
                "target": {
                    "adapter": "nymph-host",
                    "hostId": "c6e1c6e1c6e1c6e1c6e1c6e1",
                    "enrollmentId": "d2b9d2b9d2b9d2b9d2b9d2b9",
                },
                "mode": "host-workspace",
                "cwd": "/work",
            }),
            None,
        )
        .await?;
    let sandbox_id = created["sandbox"]["id"].as_str().ok_or("no sandbox ID")?;

    let processes = sandboxes.processes(sandbox_id);
    let started = processes
        .start(
            &json!({
                "requestId": "build-42-test-1",
                "generation": created["sandbox"]["generation"],
                "argv": ["npm", "test"],
            }),
            None,
        )
        .await?;
    let process_id = started["process"]["id"].as_str().ok_or("no process ID")?;

    let ended = processes.wait(process_id, Some(&json!({"timeoutMs": 30000})), None).await?;
    println!("timed out: {}, exit code: {}", ended["timedOut"], ended["process"]["exitCode"]);
    Ok(())
}
```

`host-workspace` adds no isolation: the process runs on the host with that
host's files and network.

### Pipe input and EOF

For an existing ordinary process started without `terminal`, `write_stdin` and
`close_stdin` each send one POST. Both methods are in the pinned public Git
dependency above and require the corresponding server routes.

```rust,no_run
use dreamlake_sdk::{Error, Processes, Value, json};

async fn send_line(processes: Processes<'_>, id: &str, generation: u64) -> Result<Value, Error> {
    processes.write_stdin(id, &json!({
        "generation": generation, "operationId": "input-1", "dataBase64": "aGVsbG8K"
    }), None).await?;
    processes.close_stdin(id, &json!({
        "generation": generation, "operationId": "eof-1"
    }), None).await
}
```

Input objects are closed. Generation is a safe positive integer; operation IDs
are 1–128 ASCII letters, digits, `.`, `_`, `:` or `-`, starting with a letter or
digit. Write data is canonical padded standard base64 for 1–16384 bytes. Empty
data is not EOF, and terminal byte `0x04` is not a portable end-of-input operation.

`accepted` means queued, not consumed. Await write acknowledgement before close
when ordering matters; EOF drains preceding queued bytes. Writes and EOF share
operation IDs. A changed input under the same ID conflicts. There is no automatic
retry or ID generation: after an unknown result, a new-ID resend can apply input
twice. Explicit identical replay refers to the retained operation only while the
original daemon retains it; recovery is not guaranteed.

An unpolled future sends nothing. Dropping an in-flight future ends local waiting
and yields no result; a deadline returns `Error::Timeout`. Neither proves remote
termination or permits resend. Borrowed input is validated and serialized before
the request await; safe Rust prevents its concurrent mutation. Returned JSON is
not success-schema validated. Generated loopback tests cover all 84 shared input
cases and native controls. The fresh public Git consumer passed the same corpus;
deployed host behavior remains separate.

### File references and byte ranges

The `read_resource` method sends one POST through the existing
sandbox family. It requires no host lookup, consent preflight or process start.
References are opaque revision tuples, not access grants or file snapshots.
Current owner, namespace, sandbox and file authority remain server checks.

```rust,no_run
use dreamlake_sdk::{Error, Sandboxes, Value, json};

async fn read_prefix(sandboxes: Sandboxes<'_>, id: &str, generation: u64) -> Result<Value, Error> {
    let found = sandboxes.read_resource(id, &json!({
        "kind": "reference", "generation": generation, "path": "output.bin"
    }), None).await?;
    sandboxes.read_resource(id, &json!({
        "kind": "read", "reference": found["reference"], "offset": 0, "length": 4
    }), None).await
}
```

Both input branches and the nine-field reference are closed: extra, missing and
null fields refuse before HTTP. Paths are relative to sandbox cwd (`""` denotes
cwd), at most 1024 UTF-8 bytes and 255 bytes per component. Absolute paths,
empty/dot components, backslashes, and C0/DEL/C1 controls are refused; the client
does not normalize or URL-decode them. Safe-integer bounds apply; a requested
range is 1–131072 bytes. The selected sandbox must match the reference.

The borrowing future sends nothing until polled. It validates and serializes
owned compact UTF-8 bytes (at most 4096) before awaiting transport; safe Rust
prevents concurrent mutation of its borrowed input. The returned parsed JSON
object retains the existing native response behavior: no new success-schema
validator or base64 decoder. `bytesBase64` stays unchanged. A short tail and
zero bytes at exact EOF are valid; the server refuses reads beyond EOF or of
directories.

A stale reference returns `Error::Http` with code `sandbox_resource_changed` and
no range bytes. There is no automatic refresh, retry, recovery handle, or public
request ID. After timeout, cancellation or a lost reply, remote completion is
unknown. An explicit new observation rechecks authority and revision; it is not
idempotent recovery. The existing 403 dialect remains `request_failed`.

`cargo test --locked --test resources` executes the unchanged shared 155-case
corpus through public API and generated loopback HTTP, plus Rust-native lifetime
controls. The same tests also passed against the earlier public Git dependency
`fb0bd3fdc18680361c7bda39b615d20c5cb00440`. These generated-server checks do not establish live-host acceptance
or a crates.io release.

### Terminals

Give `start` a `terminal` size to run the process on a PTY. Terminal input is
base64, so that any bytes can be sent:

```rust,no_run
use dreamlake_sdk::{Error, Processes, json};

async fn list_files(processes: Processes<'_>) -> Result<(), Error> {
    let started = processes
        .start(
            &json!({
                "requestId": "shell-1",
                "generation": 1,
                "argv": ["bash", "-l"],
                "env": {"TERM": "xterm-256color"},
                "terminal": {"cols": 80, "rows": 24},
            }),
            None,
        )
        .await?;
    let process_id = started["process"]["id"].as_str().unwrap_or_default();

    // "bHMK" is "ls\n".
    let input = json!({"generation": 1, "operationId": "line-1", "dataBase64": "bHMK"});
    processes.write_terminal(process_id, &input, None).await?;

    let size = json!({"generation": 1, "operationId": "size-1", "cols": 120, "rows": 40});
    processes.resize_terminal(process_id, &size, None).await?;

    let logs = processes.logs(process_id, None, None).await?;
    println!("{}", logs["output"]["chunks"]); // Base64 chunks of the stream "pty".
    Ok(())
}
```

- `cols` is 1 to 500 and `rows` is 1 to 300.
- One write is 1 to 16384 bytes, as padded standard base64 in its only canonical
  form. There is no end-of-file field. `BA==` sends the byte `0x04` (Ctrl-D);
  its effect depends on the terminal mode and program, so it is not an EOF guarantee.
- Writes and resizes share one set of operation IDs. Use a new `operationId` for
  each new operation. An explicit replay of the exact same ID and input may
  recover a retained result after uncertainty; recovery is not guaranteed.
- `accepted` in the answer does not mean that the program read the input.

### Bounded log observation

The pinned public Git revision includes `Processes::stream_logs`, a local
convenience over `logs` that adds no wire operation. It is available through
the Git dependency above; there is no crates.io release or live-host qualification.

```rust,no_run
use dreamlake_sdk::{Error, Processes, json};

async fn observe(processes: Processes<'_>, process_id: &str) -> Result<(), Error> {
    let mut logs = processes.stream_logs(
        process_id,
        &json!({"totalTimeoutMs": 60000, "maxPages": 20}),
        None,
    )?;
    while let Some(page) = logs.next().await? {
        println!("{}", page["output"]); // Preserve each base64 chunk and its stream.
    }
    println!("observation end: {:?}", logs.end());
    Ok(())
}
```

The constructor validates and copies `{totalTimeoutMs, maxPages, cursor?}` and
`{transportTimeoutMs?}` without HTTP. Total time must be 1–300000 ms and pages
1–1000; an optional opaque cursor is nonempty and at most 256 UTF-16 code units.
The monotonic budget starts when the first `next` is polled, includes consumer
pauses, and bounds admission and each held read. First reads and buffered output
drains use `waitMs: 0`. Subsequent drained nonterminal pages allow up to 10 seconds
of server wait, leaving the existing 30-second transport allowance when the
remaining budget permits. Immediate drained answers are paced to at least 100 ms
between read starts. No request is prefetched, retried or accumulated.

Pages retain their original parsed JSON, including PTY binary chunks. The
iterator checks process/sandbox identity, stable positive safe-integer generation,
state and the closed output/chunk envelope; unrelated process metadata remains
forward-compatible. Mutating a returned page cannot change its retained cursor.
`unknown` and empty output are not EOF. All five terminal states drain `hasMore`
before returning `Ok(None)`. Gap and unavailable pages are returned once and end
without resetting the cursor. `end()` then records `terminal`, `page_limit`,
`deadline`, `gap` or `unavailable`, plus page count, last cursor and last state.
A page/deadline limit does not mean that the remote process ended, and a terminal
leader does not prove descendant shutdown.

`next(&mut self)` has one exclusive borrower. To interrupt a held read, drop its
polled future. A surviving iterator then refuses all later advances with the
fixed `Error::LogStreamInterrupted`, so it cannot silently resend its old cursor.
Dropping an unpolled future has no effect; dropping the iterator between pages
stops observation. Cancellation and other errors leave `end()` absent. An explicit
transport timeout earlier than the total deadline remains `Error::Timeout`;
invalid controls yield the fixed `Error::LogStreamResponseInvalid`. An observed
error is sticky and issues no further GET. No unsafe code, SDK background task,
remote cancel, connect or start is used. Dropping a future closes the local
exchange; it does not prove remote completion or shutdown of pooled HTTP internals.
Runtime scheduling or noncooperative transport internals are not a hard wall-time
guarantee. The existing 32 MiB success-body bound and caller-owned pool remain.

The exact 34-case `tests/fixtures/sandbox-log-stream-v1.json` corpus has SHA-256
`6793372c4954e025b4505c3ac153a0f0c51e39631e8c2cfc2d4a24cdda26b394` and runs through
actual localhost HTTP in `cargo test --locked --test log_stream`. Set
`LOG_STREAM_EVIDENCE` to an absolute task-local path for its actual transcript.
One existing error dialect is explicit: the corpus's HTTP403
`sandbox_access_denied` is outside this SDK's unchanged fixed allowlist, so Rust
returns `request_failed`. It remains an HTTP error, and is not rewritten to claim
byte-identical TypeScript transcript equality. The remaining pages, cursor/wait
requests and bounded ends are compared unchanged. This is the Rust log-stream
slice, not completion of the original cross-language API matrix.

## Try it without an account

This example starts a mock server on localhost. The mock's only program,
`check VALUE`, passes for `42`. Run these from this directory.

1. Fail. The test fails and shows `exit 1, output "wanted 42\n"`:

   ```sh
   SANDBOX_EXAMPLE_VALUE=41 cargo test --locked --test conformance example_fail_fix_repeat -- --nocapture
   ```

2. Fix the value. The test passes and shows `exit 0, output "ok\n"`:

   ```sh
   SANDBOX_EXAMPLE_VALUE=42 cargo test --locked --test conformance example_fail_fix_repeat -- --nocapture
   ```

3. Repeat. Without the variable, the test does both steps, then sends the last
   request ID again and gets the same process instead of a second run:

   ```sh
   cargo test --locked --test conformance example_fail_fix_repeat -- --nocapture
   ```

The same three steps on a mock terminal, which reads the line `check VALUE`:

```sh
# Fail: terminal shows "wanted 42\r\n"
SANDBOX_EXAMPLE_VALUE=41 cargo test --locked --test pty_conformance example_terminal_fail_fix_repeat -- --nocapture
# Fix: terminal shows "ok\r\n"
SANDBOX_EXAMPLE_VALUE=42 cargo test --locked --test pty_conformance example_terminal_fail_fix_repeat -- --nocapture
# Repeat: the last operation ID is sent again, and the line is not typed twice
cargo test --locked --test pty_conformance example_terminal_fail_fix_repeat -- --nocapture
```

## Operations

| Sandboxes: `client.sandboxes(namespace)` | Processes: `.processes(sandbox_id)` |
| --- | --- |
| `capabilities(options)` | `start(input, options)` |
| `create(input, options)` | `get(process_id, options)` |
| `get(sandbox_id, options)` | `list(options)` |
| `list(query, options)` | `connect(process_id, options)` |
| `stop(sandbox_id, options)` | `logs(process_id, query, options)` |
| `delete(sandbox_id, options)` | `wait(process_id, query, options)` |
| `read_resource(sandbox_id, input, options)` | `cancel(process_id, options)` |
| `list_resources(sandbox_id, input, options)` | |
| | `write_terminal(process_id, input, options)` |
| | `resize_terminal(process_id, input, options)` |
| | `write_stdin(process_id, input, options)` |
| | `close_stdin(process_id, input, options)` |

Inputs, queries and options are JSON objects with the same camelCase names as the
TypeScript SDK. The only option is `transportTimeoutMs`. `sandbox_reference` and
`sandbox_process_reference` check stored IDs without sending anything.

## Behavior

- **Input is checked first.** Unknown fields, bad IDs, out-of-range integers and
  text over its limit give `Error::NotSent`. JSON `null` is not an omission. Whole
  numbers in float notation (`2.0`) use the same safe-integer ceiling,
  9007199254740991, with correctly rounded IEEE-754 JSON parsing.
- **Wire-operation response fields are not validated.** A success must be a JSON object;
  you get its fields as `serde_json` parsed them. Check the fields that you use.
- **One call sends at most one request.** Redirects are refused and nothing is
  sent again after the server could have seen it. If a reused connection turns out
  to be closed before the request was started on it, the HTTP library moves that
  unsent request to a new connection.
- **Only `Error::NotSent` proves that a change was not applied.** After any other
  error from `create` or `start`, send the same `requestId` and input again to
  recover the same sandbox or process. A new ID can run the command twice. For
  `write_terminal` and `resize_terminal`, an explicit replay of the exact same
  `operationId` and input may recover a retained result. The SDK never resends
  automatically; a new ID can type the same bytes twice.
- **One deadline covers the whole request**, including the body. The default is
  30 seconds. A `wait`, or a `logs` call with `waitMs`, gets its server-side wait
  plus 30 seconds.
- **Dropping a future cancels only the local request.** The process keeps running;
  use `cancel` to end it. `cancel` is confirmed only by a final state.
- **Bodies are bounded**: 32 MiB for a success and 64 KiB for an error.
- **Errors hold no private data**: no token, URL, request or response body. A
  server code is retained only from the string `error` field and the shared
  fixed sandbox-code allowlist; every other code becomes `request_failed`.
  Error messages can name a field or environment variable, so do not put secrets
  in names.

Clients share the connections of the `Transport` they are given, and dropping a
client does not close it. For a proxy or custom certificates, pass a
`dreamlake_sdk::ClientBuilder` to `Transport::from_builder`. Redirects and retries
are always switched off last, so a built `reqwest::Client` is not accepted.
System proxy settings apply unless you call `no_proxy()`.

## Check

```sh
sha256sum tests/fixtures/sandbox-pipe-v1.json tests/fixtures/sandbox-pty-v1.json
cargo fmt --check
cargo test --locked
cargo clippy --locked --all-targets -- -D warnings
```

`tests/fixtures/sandbox-pipe-v1.json` is an exact copy of the corpus shared with
the other DreamLake SDKs. Its SHA-256 is
`61ca0ba9b8161c93c8480d2f93c21f87e416cf0da55dd21106accef0af6e53aa`. All 99 cases
are replayed over localhost HTTP. The corpus also compares error bodies in
TypeScript; this SDK does not keep them, so only their status and code are
compared. Set `SANDBOX_EVIDENCE` to an absolute path to save the transcript.

`tests/fixtures/sandbox-pty-v1.json` is an exact copy of the separate terminal
corpus. Its SHA-256 is
`f87b3c6a660206324f75b63436b0af2f11bde7636b21a6d7bad8837b68537d0c`. All 111 cases
(119 calls) are replayed over localhost HTTP. Its answers are simulated, so this
shows what the client sends and returns, not what a server or host does. The
corpus records the TypeScript client. Six response dialect differences are
listed and checked in `tests/pty_conformance.rs`:

- Three malformed successes (empty, HTML, cut-off JSON) are `Error::Response`.
  TypeScript returns nothing or the text.
- Three error answers use `request_failed`: two put the code in an `error`
  object instead of the supported string field, and one is an HTML 502.
  These are error-dialect differences, not stronger response validation.
- Source-confirmed terminal codes in the string `error` field, including
  `sandbox_terminal_operation_conflict`, retain their fixed code and HTTP status.
  Unrecognized text is hidden behind `request_failed`.

MIT license.

<a id="bounded-run-source-only"></a>

## Bounded run

`Processes::run` sends one literal-argv start, then sequential logs reads with
required closed local limits. It is included in the pinned public Git revision
above; live host/provider qualification remains separate.

```rust,no_run
use dreamlake_sdk::{Client, Transport, RunReason, RunError, json};

# async fn example() -> Result<(), Box<dyn std::error::Error>> {
let transport = Transport::new()?;
let client = Client::new(&transport, "https://api.dreamlake.ai", "explicit-token")?;
let result = client.sandboxes("my-namespace").processes(&"a".repeat(64))
    .run(&json!({
        "requestId": "build-observe-42", "generation": 1,
        "argv": ["cargo", "test", "--locked"]
    }), &json!({
        "totalTimeoutMs": 60000, "maxPages": 100, "maxOutputBytes": 1048576
    }), None).await;
match result {
    Ok(result) => {
        if result.reason == RunReason::Terminal {
            // Complete only if drained with no truncation on any page.
            println!("complete: {}", result.progress.output.complete);
        }
        // Decode each base64 chunk separately, preserving stream/order and bytes.
    }
    Err(RunError::NotSent) => { /* preflight refused, no request sent */ }
    Err(RunError::Failed { phase, kind, progress, .. }) => {
        // Fixed safe diagnostics and partial progress, never permission to retry.
        println!("{phase:?} {kind:?}; pages: {}", progress.output.pages_read);
    }
    Err(_) => { /* future non-exhaustive error variant */ }
}
# Ok(()) }
```

All three limits are required: total milliseconds 1–300000, log pages 1–1000,
and retained decoded bytes 1–8388608. Finite whole numeric values such as `1.0`
and `1e0` are accepted; booleans, fractions, missing/null/extra fields refuse.
Existing input validators and transport options are unchanged. Values are
validated and serialized at first poll before the first await. Unpolled futures
send nothing. Rust borrowing prevents mutation of those `Value`s while the
future borrows them; this API offers no interior-mutation escape.

Reasons are `terminal`, `deadline`, `page_limit`, `output_limit`, `unknown`,
`gap` and `unavailable`. Nonzero exit is a normal terminal result. Unknown is
not terminal. Process and created are present on a successful result. Whole
pages only are admitted: an overflowing fetched page increments pages-read but
keeps prior chunks and cursor. Truncation is sticky even on that page. At most
128 chunks per page are accepted. Output remains canonical base64 chunks, not
UTF-8 text or concatenated encoded data. `complete` requires a terminal,
drained available page and no truncation anywhere in the observation.

The monotonic total includes start, reads and quiet-page pacing; it does not
replace the remote `timeoutSeconds`. An earlier request timeout stays an error
after delayed polling. A completed intrinsic transport error also stays an
error; its original cause is not reconstructed from elapsed time. Late successes
are discarded using the preselected earlier request/total bound. A local total
expiry before validated ACK is an error with unknown identity, after ACK it can
return `deadline`. These are observation bounds, not a hard wall or a total
allocation bound; the unchanged Rust transport still materializes a response
within its existing 32 MiB body ceiling before run validation.

Dropping a polled future cancels the local exchange and yields no value, error
or partial-progress snapshot. It does not send remote cancellation or EOF and
does not prove remote completion. There is no producer task, SDK retry, automatic
lookup, stdin close, wait, cancel or delete. Reqwest retries remain disabled by
the existing transport; the local 64-case trace observed 84 physical requests,
including exactly 47 start POSTs. Other language native GET behavior is not
assumed here. Caller-owned shared transport remains usable after a dropped run.

`RunError` has no underlying error source and retains no raw URL, headers, body,
argv or env. A missing process in safe progress means no validated ACK, not no
effect. Keep the exact request ID and original input for an explicit same-input
recovery action; a fresh ID can execute twice. With known identity, observation
or cancellation is an explicit caller choice. Leader termination never proves
that descendants are gone. Source changes do not publish a crate or change the
reviewed public Git revision; `publish = false` remains unchanged.


## Directory pages

`Sandboxes::list_resources(&self, sandbox_id: &str, input: &Value,
options: Option<&Value>) -> Result<Value, Error>` observes one directory page
through the existing resource-list POST contract. It is included in the
qualified public Git pin above and requires the corresponding server route.
The installed generated-server checks do not establish selected-host/provider
qualification. The crate remains unpublished on crates.io (`publish = false`).

```rust,no_run
use dreamlake_sdk::{Client, Error, Value, json};
async fn pages(client: &Client, id: &str) -> Result<Value, Error> {
    let sandboxes = client.sandboxes("fortyfive");
    let mut input = json!({"version":1,"generation":1,"path":"output","cursor":null});
    let first = sandboxes.list_resources(id, &input, None).await?;
    // Wire responses retain native object-only validation; check the cursor's presence.
    if let Some(cursor) = first.get("nextCursor").filter(|v| !v.is_null()) {
        input["cursor"] = cursor.clone();
        return sandboxes.list_resources(id, &input, None).await;
    }
    Ok(first)
}
```

All four input fields are required: `version`, `generation`, `path`, `cursor`.
Version is 1; generation is a finite integral JSON number in 1..2^53−1 (whole
spellings `1.0` and `1e0` are accepted). Cursor must be explicit null or a closed
object with `version`, `sandboxId`, `generation`, `path`, `rootId`, `rootRevision`
and `hostCursor`. Unknown keys and wrong/missing/null fields refuse before HTTP.
The cursor must match the selected sandbox/generation/path. Its root ID is 1–64
ASCII letters/digits/underscore/hyphen; revisions and sandbox ID are 64 lowercase
hex. The host token follows ASCII `[0-9]{1,4}:[0-9]{13}:[a-f0-9]{64}` and is opaque;
no local expiry or authorization is inferred from it.

Existing resource path rules remain: relative UTF-8 at most 1024 bytes and 255
per component; empty means cwd. Absolute/dot/empty components, backslashes and
C0/DEL/C1 controls refuse. There is no path normalization or percent decoding.
Validation and owned compact UTF-8 serialization happen when the async future
is first polled, before the transport await. The borrow prevents concurrent
input mutation; dropping an unpolled future sends nothing. List-only encoded
body limit 8192 counts JSON escaping, without HTML escaping; valid canonical
continuations fit, including a 4444-byte escaped path example. Read keeps 4096.

A normal page contains at most 200 entries in UTF-8 byte order and a nullable
next cursor. Size/modification metadata stays nullable; unsupported entries
remain visible and grant no symlink traversal. Directory metadata and cursors
are not grants, file references or content snapshots. Names-based continuation
does not catch every content/metadata change. Obtain a fresh `read_resource`
reference before reading file bytes; never derive a file revision from a list.
Each page is independently authorized by the server.

One invocation makes one SDK POST. No implicit next page, retry, cursor reset,
request-ID recovery, consent fallback, host choice or process mutation is added.
A stale continuation can be refused as cursor-invalid or directory-changed;
a later explicit null-cursor request is a fresh observation. The three fixed
codes `sandbox_resource_cursor_invalid`, `sandbox_resource_directory_changed`
and `sandbox_resource_directory_too_large` are retained. Other error/403
mappings, safe redaction, request/client timeouts and response bounds are
unchanged. Success remains a parsed JSON object without a new schema validator,
ordering/filtering or normalization of returned data.

Native future drop cancels local observation and returns no value/error/partial
result. A timeout or lost reply may follow remote read work; neither proves
remote cancellation or gives a hard-wall cleanup guarantee. Shared client pools
remain caller-owned. Tests join all generated client tasks, sockets and fixture
threads, including deliberate early abandonment.

`tests/fixtures/sandbox-resource-list-v1.json` is the unchanged 208-case corpus
(SHA-256 `68c09ff9f88b83ecce29bf05ccbc1559b75230980cc44dff7818be3df1d492ed`).
The fresh public Git consumer passed all 208 through generated loopback HTTP,
including six numeric lexical cases and the explicit Rust 403/error dialect,
within ten test functions. The same functions cover native future-drop, deadlines,
response loss/redaction, explicit 200+1 pagination, fresh restart, file-reference
and distinct byte-range controls. Earlier corpora and closed public Git
qualifications are retained without replay.
