# DreamLake sandbox SDK for Rust

Fifteen DreamLake sandbox operations: create and manage sandboxes, start
processes in them on pipes or a terminal (PTY), read their output, and write to
or resize a terminal.

**Public Git source is available.** This crate is not published on crates.io;
`publish = false` remains set. Install the reviewed exact Git revision below.
**That revision has the thirteen pipe operations only.** Terminal support is in
this source and is not released; to use it, depend on a local path. There is no
stdin for pipe processes, and the rest of the DreamLake API is not covered. This
SDK has been tested only against local mock servers.

## Install

```toml
[dependencies]
dreamlake-sdk = { git = "https://github.com/dreamlake-ai/dreamlake-rust", rev = "ec777c150e8fb6f6cff2b0aa04f9ed2e20911f3c" }
tokio = { version = "1.55", features = ["macros", "rt-multi-thread"] }
```

Run `cargo check` in your application to verify the dependency. Commit its
`Cargo.lock` to retain the resolved dependencies. For local development, replace
the Git dependency with `dreamlake-sdk = { path = "/absolute/path/to/dreamlake-rust" }`.

The initial public source passed normal CI with Rust 1.99.0. Older versions have
not been tried. Building the TLS library needs a C compiler.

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

### Terminals (unreleased)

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
| | `cancel(process_id, options)` |
| | `write_terminal(process_id, input, options)` (unreleased) |
| | `resize_terminal(process_id, input, options)` (unreleased) |

Inputs, queries and options are JSON objects with the same camelCase names as the
TypeScript SDK. The only option is `transportTimeoutMs`. `sandbox_reference` and
`sandbox_process_reference` check stored IDs without sending anything.

## Behavior

- **Input is checked first.** Unknown fields, bad IDs, out-of-range integers and
  text over its limit give `Error::NotSent`. JSON `null` is not an omission. Whole
  numbers in float notation (`2.0`) use the same safe-integer ceiling,
  9007199254740991, with correctly rounded IEEE-754 JSON parsing.
- **Response fields are not validated.** A success must be a JSON object;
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
