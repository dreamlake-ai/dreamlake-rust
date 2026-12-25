//! Generated public-client loopback checks, not a live daemon/consumption proof.
//! All 84 immutable shared cases run. Abort observations mean dropping the local
//! future, not an Error return or remote cancellation. Fixture tasks are joined.

use std::{
    collections::BTreeMap,
    sync::{Arc, Mutex},
    time::Duration,
};

use dreamlake_sdk::{Client, ClientBuilder, Error, Transport, Value, json};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::{TcpListener, TcpStream},
    sync::{Notify, oneshot},
    task::JoinHandle,
};

const CORPUS: &str = include_str!("fixtures/sandbox-pipe-input-v1.json");
const TOKEN: &str = "fixture-pipe-secret";
const NEW_CODES: [&str; 8] = [
    "sandbox_process_not_pipe",
    "sandbox_stdin_operation_conflict",
    "sandbox_stdin_operation_limit",
    "sandbox_stdin_input_unavailable",
    "sandbox_stdin_host_record_missing",
    "sandbox_stdin_refused",
    "sandbox_stdin_outcome_unknown",
    "sandbox_stdin_target_unavailable",
];

#[derive(Clone, Debug)]
struct Seen {
    method: String,
    path: String,
    headers: BTreeMap<String, String>,
    body: Vec<u8>,
}

struct Mock {
    url: String,
    seen: Arc<Mutex<Vec<Seen>>>,
    arrived: Arc<Notify>,
    stop: oneshot::Sender<()>,
    task: JoinHandle<()>,
}

impl Mock {
    async fn new(answer: Value) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}", listener.local_addr().unwrap());
        let seen = Arc::new(Mutex::new(Vec::new()));
        let arrived = Arc::new(Notify::new());
        let (stop, mut stopped) = oneshot::channel();
        let (records, observed) = (seen.clone(), arrived.clone());
        // A single owned task handles these bounded sequential fixture calls.
        // Shutdown can interrupt either accept or a held body, without a detached child.
        let task = tokio::spawn(async move {
            loop {
                let connection = tokio::select! {
                    _ = &mut stopped => break,
                    value = listener.accept() => value.unwrap(),
                };
                let mut stream = connection.0;
                let exchange = async {
                    let request = receive(&mut stream).await;
                    records.lock().unwrap().push(request);
                    match answer["mode"].as_str() {
                        Some("lost") => {
                            observed.notify_one();
                        }
                        Some("hold") => {
                            stream
                                .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 1000\r\n\r\n{")
                                .await
                                .unwrap();
                            observed.notify_one();
                            let mut tail = [0; 32];
                            while matches!(stream.read(&mut tail).await, Ok(n) if n > 0) {}
                        }
                        Some("json" | "text") => {
                            let body = if answer["mode"] == "json" {
                                answer["body"].to_string()
                            } else {
                                answer["body"].as_str().unwrap().to_owned()
                            };
                            let response = format!(
                                "HTTP/1.1 {} OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                                answer["status"].as_u64().unwrap(),
                                body.len(),
                                body
                            );
                            stream.write_all(response.as_bytes()).await.unwrap();
                            observed.notify_one();
                        }
                        _ => panic!("invalid input reached HTTP"),
                    }
                };
                tokio::select! {
                    _ = &mut stopped => break,
                    result = tokio::time::timeout(Duration::from_secs(5), exchange) => result.expect("fixture exchange timed out"),
                }
            }
        });
        Self {
            url,
            seen,
            arrived,
            stop,
            task,
        }
    }

    fn client(&self) -> Client {
        let transport = Transport::from_builder(ClientBuilder::new().no_proxy()).unwrap();
        Client::new(&transport, &self.url, TOKEN).unwrap()
    }

    async fn close(self) -> Vec<Seen> {
        let _ = self.stop.send(());
        let mut task = self.task;
        match tokio::time::timeout(Duration::from_secs(3), &mut task).await {
            Ok(joined) => joined.unwrap(),
            Err(_) => {
                task.abort();
                let _ = task.await;
                panic!("fixture shutdown exceeded its bound; aborted task joined");
            }
        }
        self.seen.lock().unwrap().clone()
    }
}

async fn receive(stream: &mut TcpStream) -> Seen {
    let mut bytes = Vec::new();
    let end = loop {
        if let Some(i) = bytes.windows(4).position(|s| s == b"\r\n\r\n") {
            break i + 4;
        }
        assert!(bytes.len() < 8192);
        assert!(stream.read_buf(&mut bytes).await.unwrap() > 0);
    };
    let head = std::str::from_utf8(&bytes[..end]).unwrap();
    let mut lines = head.trim_end().split("\r\n");
    let mut first = lines.next().unwrap().split(' ');
    let (method, path) = (
        first.next().unwrap().to_owned(),
        first.next().unwrap().to_owned(),
    );
    let headers: BTreeMap<String, String> = lines
        .map(|s| s.split_once(':').unwrap())
        .map(|(k, v)| (k.to_ascii_lowercase(), v.trim().to_owned()))
        .collect();
    let length = headers["content-length"].parse::<usize>().unwrap();
    assert!(length <= 24_000);
    while bytes.len() < end + length {
        assert!(stream.read_buf(&mut bytes).await.unwrap() > 0);
    }
    Seen {
        method,
        path,
        headers,
        body: bytes[end..].to_vec(),
    }
}

async fn invoke(client: &Client, case: &Value) -> Result<Value, Error> {
    let sandbox_id = case["sandboxId"].as_str().unwrap();
    let process_id = case["processId"].as_str().unwrap();
    let sandboxes = client.sandboxes("fixture");
    let processes = sandboxes.processes(sandbox_id);
    match case["method"].as_str().unwrap() {
        "writeStdin" => {
            processes
                .write_stdin(process_id, &case["input"], Some(&case["options"]))
                .await
        }
        "closeStdin" => {
            processes
                .close_stdin(process_id, &case["input"], Some(&case["options"]))
                .await
        }
        other => panic!("unknown corpus method {other}"),
    }
}

fn outcome(result: Result<Value, Error>) -> Value {
    match result {
        Ok(value) => json!({"kind":"return", "json":value}),
        Err(Error::NotSent(_)) => json!({"kind":"not_sent"}),
        Err(Error::Http { status, code }) => json!({"kind":"http", "status":status, "code":code}),
        Err(Error::Timeout) => json!({"kind":"timeout"}),
        Err(Error::Transport(_)) => json!({"kind":"transport"}),
        Err(other) => json!({"kind":"unexpected", "error":format!("{other:?}")}),
    }
}

fn assert_request(seen: &Seen, expected: &Value) {
    assert_eq!(seen.method, expected["method"]);
    assert_eq!(seen.path, expected["path"]);
    // JSON numeric spelling is not wire identity: the backend/TS canonicalize
    // whole 1.0 and 1e0 to 1. Preserve the corpus bytes, normalize this expectation.
    let mut body = expected["body"].clone();
    if let Some(number) = body["generation"].as_f64() {
        assert!(number.fract() == 0.0 && (1.0..=9_007_199_254_740_991.0).contains(&number));
        body["generation"] = json!(number as u64);
    }
    assert_eq!(serde_json::from_slice::<Value>(&seen.body).unwrap(), body);
    assert_eq!(seen.headers["authorization"], format!("Bearer {TOKEN}"));
    assert_eq!(seen.headers["content-type"], "application/json");
    assert!(!seen.headers.contains_key("idempotency-key"));
    assert!(!String::from_utf8_lossy(&seen.body).contains(TOKEN));
}

#[tokio::test]
async fn portable_84_public_http_cases() {
    let corpus: Value = serde_json::from_str(CORPUS).unwrap();
    let cases = corpus["cases"].as_array().unwrap();
    assert_eq!(cases.len(), 84);
    for case in cases {
        let mock = Mock::new(case["server"].clone()).await;
        let client = mock.client();
        let mut request = Box::pin(invoke(&client, case));
        let result = match case["cancel"].as_str().unwrap() {
            "before" => {
                drop(request);
                json!({"kind":"aborted"})
            }
            "after_body" => {
                let result = tokio::select! {
                    result = &mut request => outcome(result),
                    _ = mock.arrived.notified() => json!({"kind":"aborted"}),
                };
                drop(request);
                result
            }
            "never" => outcome(request.await),
            other => panic!("unknown cancel policy {other}"),
        };
        let seen = mock.close().await;
        assert_eq!(result, case["expect"]["outcome"], "{}", case["name"]);
        assert_eq!(
            seen.len(),
            case["expect"]["requests"].as_u64().unwrap() as usize,
            "{}",
            case["name"]
        );
        if let Some(request) = seen.first() {
            assert_request(request, &case["expect"]["request"]);
        }
        // Full canonical dataBase64 equality above proves the bytes, including
        // every byte of the maximum-sized input. Corpus SHA/digests are pinned
        // by the shared-source receipt, without adding a hashing dependency.
        println!("pipe-input case PASS {}", case["name"]);
    }
}

#[tokio::test]
async fn eight_fixed_codes_preserved_and_untrusted_errors_redacted() {
    let corpus: Value = serde_json::from_str(CORPUS).unwrap();
    for code in NEW_CODES.into_iter().chain(["unknown-secret"]) {
        let mock =
            Mock::new(json!({"mode":"json","status":409,"body":{"error":code,"hint":TOKEN}})).await;
        let result = invoke(&mock.client(), &corpus["cases"][0]).await;
        let seen = mock.close().await;
        let Error::Http {
            status,
            code: actual,
        } = result.unwrap_err()
        else {
            panic!("expected HTTP error")
        };
        assert_eq!(status, 409);
        assert_eq!(
            actual,
            if NEW_CODES.contains(&code) {
                code
            } else {
                "request_failed"
            }
        );
        assert_eq!(seen.len(), 1);
    }
}

#[tokio::test]
async fn unpolled_futures_send_nothing_and_keep_transport_usable() {
    let corpus: Value = serde_json::from_str(CORPUS).unwrap();
    let case = &corpus["cases"][0];
    let mock = Mock::new(case["server"].clone()).await;
    let client = mock.client();
    drop(invoke(&client, case));
    let result = invoke(&client, case).await;
    let seen = mock.close().await;
    assert!(result.is_ok());
    assert_eq!(seen.len(), 1);
}

#[tokio::test]
async fn explicit_same_identity_replay_retains_full_body_after_caller_mutation() {
    let corpus: Value = serde_json::from_str(CORPUS).unwrap();
    let mut case = corpus["cases"][0].clone();
    let original = case.clone();
    let mock = Mock::new(case["server"].clone()).await;
    let client = mock.client();
    let first = invoke(&client, &case).await;
    case["input"]["dataBase64"] = json!("AQ==");
    let second = invoke(&client, &original).await;
    let seen = mock.close().await;
    assert!(first.is_ok() && second.is_ok());
    assert_eq!(seen.len(), 2);
    assert_eq!(seen[0].body, seen[1].body);
    assert_request(&seen[0], &original["expect"]["request"]);
}

#[tokio::test]
async fn success_object_is_not_a_schema_and_bad_json_is_a_response_error() {
    let corpus: Value = serde_json::from_str(CORPUS).unwrap();
    for body in ["{}", "{"] {
        let mock = Mock::new(json!({"mode":"text","status":200,"body":body})).await;
        let result = invoke(&mock.client(), &corpus["cases"][0]).await;
        let seen = mock.close().await;
        if body == "{}" {
            assert_eq!(result.unwrap(), json!({}));
        } else {
            assert!(matches!(result, Err(Error::Response { status: 200, .. })));
        }
        assert_eq!(seen.len(), 1);
    }
}

#[tokio::test]
async fn acknowledged_write_then_eof_preserves_local_request_order() {
    let corpus: Value = serde_json::from_str(CORPUS).unwrap();
    let write = &corpus["cases"][0];
    let mock = Mock::new(write["server"].clone()).await;
    let client = mock.client();
    let sandboxes = client.sandboxes("fixture");
    let processes = sandboxes.processes(write["sandboxId"].as_str().unwrap());
    let id = write["processId"].as_str().unwrap();
    let first = processes.write_stdin(id, &write["input"], None).await;
    let eof = json!({"generation":write["input"]["generation"],"operationId":"eof-after-ack"});
    let second = processes.close_stdin(id, &eof, None).await;
    let seen = mock.close().await;
    assert!(first.is_ok() && second.is_ok());
    assert_eq!(seen.len(), 2);
    assert_request(&seen[0], &write["expect"]["request"]);
    assert_eq!(seen[1].method, "POST");
    assert_eq!(
        seen[1].path,
        seen[0].path.replace("/stdin/write", "/stdin/close")
    );
    assert_eq!(serde_json::from_slice::<Value>(&seen[1].body).unwrap(), eof);
    // This proves client ordering after a local acknowledgement, not host consumption.
}
