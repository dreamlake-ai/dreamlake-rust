//! Replays the shared sandbox pipe corpus over real localhost HTTP and checks
//! the transport rules. No credentials, provider or remote server is used.

use std::{
    collections::{BTreeMap, VecDeque},
    error::Error as _,
    future::Future,
    pin::pin,
    sync::{Arc, Mutex},
    time::{Duration, Instant},
};

use dreamlake_sdk::{
    Client, ClientBuilder, Error, MAX_ERROR_BODY_BYTES, MAX_RESPONSE_BODY_BYTES, ResponseFailure,
    Transport, TransportFailure, Value, json, sandbox_process_reference, sandbox_reference,
};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::{TcpListener, TcpStream},
    sync::Notify,
};

const CORPUS: &str = include_str!("fixtures/sandbox-pipe-v1.json");
const TOKEN: &str = "fixture-token";
const SANDBOX: &str = "5a1c5a1c5a1c5a1c5a1c5a1c5a1c5a1c5a1c5a1c5a1c5a1c5a1c5a1c5a1c5a1c";
const PROCESS: &str = "b3d4b3d4b3d4b3d4b3d4b3d4b3d4b3d4b3d4b3d4b3d4b3d4b3d4b3d4b3d4b3d4";
const LONG: Duration = Duration::from_secs(5);

// ---- Localhost server ----

#[derive(Clone, Debug)]
struct Seen {
    connection: usize,
    method: String,
    target: String,
    headers: BTreeMap<String, String>,
    body: Vec<u8>,
}

enum Answer {
    Json(u16, Value),
    /// Exact bytes, then close.
    Raw(Vec<u8>),
    /// These bytes, then the filler again and again until the client goes away.
    Endless(String, Vec<u8>, Duration),
    /// Answer without announcing that the connection closes, then close it.
    JsonThenClose(Value),
    /// Close without an answer.
    Lost,
    /// Never answer.
    Hang,
}

struct Mock {
    url: String,
    seen: Arc<Mutex<Vec<Seen>>>,
    observed: Arc<Notify>,
    /// Signalled when the client closes a connection whose answer was unfinished.
    abandoned: Arc<Notify>,
}

impl Mock {
    async fn new(handler: impl Fn(&Seen) -> Answer + Send + Sync + 'static) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let mock = Self {
            url: format!("http://{}", listener.local_addr().unwrap()),
            seen: Arc::default(),
            observed: Arc::default(),
            abandoned: Arc::default(),
        };
        let (seen, observed, abandoned) = (
            mock.seen.clone(),
            mock.observed.clone(),
            mock.abandoned.clone(),
        );
        let handler = Arc::new(handler);
        tokio::spawn(async move {
            for connection in 0.. {
                let Ok((mut socket, _)) = listener.accept().await else {
                    return;
                };
                let (seen, observed, abandoned, handler) = (
                    seen.clone(),
                    observed.clone(),
                    abandoned.clone(),
                    handler.clone(),
                );
                tokio::spawn(async move {
                    while let Some(request) = receive(&mut socket, connection).await {
                        let answer = handler(&request);
                        seen.lock().unwrap().push(request);
                        observed.notify_one();
                        if !respond(&mut socket, answer, &abandoned).await {
                            return;
                        }
                    }
                });
            }
        });
        mock
    }

    /// Give these answers in order; any further request gets a 500.
    async fn script(answers: Vec<Answer>) -> Self {
        let answers = Mutex::new(VecDeque::from(answers));
        Self::new(move |_| {
            let next = answers.lock().unwrap().pop_front();
            next.unwrap_or(Answer::Json(500, json!({"error": "unexpected_request"})))
        })
        .await
    }

    fn client(&self, transport: &Transport) -> Client {
        Client::new(transport, &self.url, TOKEN).unwrap()
    }

    fn seen(&self) -> Vec<Seen> {
        self.seen.lock().unwrap().clone()
    }

    fn count(&self) -> usize {
        self.seen.lock().unwrap().len()
    }
}

async fn receive(socket: &mut TcpStream, connection: usize) -> Option<Seen> {
    let mut data = Vec::new();
    let mut fill = async |data: &mut Vec<u8>| matches!(socket.read_buf(data).await, Ok(n) if n > 0);
    let end = loop {
        if let Some(at) = data.windows(4).position(|w| w == b"\r\n\r\n") {
            break at + 4;
        }
        if !fill(&mut data).await {
            return None;
        }
    };
    let head = String::from_utf8(data[..end].to_vec()).unwrap();
    let mut lines = head.trim_end().split("\r\n");
    let mut first = lines.next().unwrap().split(' ');
    let (method, target) = (first.next().unwrap().into(), first.next().unwrap().into());
    let headers: BTreeMap<String, String> = lines
        .map(|line| line.split_once(':').unwrap())
        .map(|(name, value)| (name.to_ascii_lowercase(), value.trim().to_owned()))
        .collect();
    let length: usize = headers
        .get("content-length")
        .map_or(0, |v| v.parse().unwrap());
    while data.len() < end + length {
        if !fill(&mut data).await {
            return None;
        }
    }
    Some(Seen {
        connection,
        method,
        target,
        headers,
        body: data[end..].to_vec(),
    })
}

/// Returns whether the connection stays open.
async fn respond(socket: &mut TcpStream, answer: Answer, abandoned: &Notify) -> bool {
    let encode = |status: u16, body: &Value| {
        let body = body.to_string();
        let length = body.len();
        format!(
            "HTTP/1.1 {status} X\r\ncontent-type: application/json\r\ncontent-length: {length}\r\n\r\n{body}"
        )
    };
    match answer {
        Answer::Json(status, body) => {
            let answer = encode(status, &body);
            return socket.write_all(answer.as_bytes()).await.is_ok();
        }
        Answer::JsonThenClose(body) => {
            let _ = socket.write_all(encode(200, &body).as_bytes()).await;
        }
        Answer::Raw(bytes) => {
            let _ = socket.write_all(&bytes).await;
        }
        Answer::Endless(head, filler, pause) => {
            let _ = socket.write_all(head.as_bytes()).await;
            while socket.write_all(&filler).await.is_ok() {
                if !pause.is_zero() {
                    tokio::time::sleep(pause).await;
                }
            }
            abandoned.notify_one();
        }
        Answer::Lost => {}
        Answer::Hang => {
            let mut rest = [0; 64];
            while matches!(socket.read(&mut rest).await, Ok(n) if n > 0) {}
            abandoned.notify_one();
        }
    }
    false
}

fn transport() -> Transport {
    Transport::from_builder(ClientBuilder::new().no_proxy()).unwrap()
}

async fn within<T>(future: impl Future<Output = T>) -> T {
    tokio::time::timeout(LONG, future)
        .await
        .expect("took too long")
}

// ---- Corpus replay ----

macro_rules! ensure {
    ($condition:expr, $($message:tt)+) => {
        if !$condition {
            return Err(format!($($message)+));
        }
    };
}

fn closed(value: &Value, known: &[&str], at: &str) -> Result<(), String> {
    let map = value.as_object().ok_or(format!("{at}: object required"))?;
    for key in map.keys() {
        ensure!(known.contains(&key.as_str()), "{at}: unknown key {key}");
    }
    Ok(())
}

fn expand(value: &Value) -> Result<Value, String> {
    let map = match value {
        Value::Array(items) => return items.iter().map(expand).collect(),
        Value::Object(map) => map,
        other => return Ok(other.clone()),
    };
    let vector = map
        .iter()
        .next()
        .filter(|(key, _)| map.len() == 1 && key.starts_with('$'));
    let Some((name, vector)) = vector else {
        return map
            .iter()
            .map(|(key, item)| Ok((key.clone(), expand(item)?)))
            .collect();
    };
    let count = vector["count"]
        .as_u64()
        .filter(|n| *n <= 8193)
        .ok_or("vector count")? as usize;
    let prefix = vector.get("prefix").map_or("", |v| v.as_str().unwrap());
    Ok(match name.as_str() {
        "$repeat" => {
            closed(vector, &["text", "count", "prefix"], name)?;
            let text = vector["text"].as_str().ok_or("repeat text")?;
            json!(format!("{prefix}{}", text.repeat(count)))
        }
        "$items" => {
            closed(vector, &["value", "count"], name)?;
            json!(vec![vector["value"].clone(); count])
        }
        "$entries" => {
            closed(vector, &["prefix", "value", "count"], name)?;
            let value = &vector["value"];
            (0..count)
                .map(|i| (format!("{prefix}{i}"), value.clone()))
                .collect()
        }
        _ => return Err(format!("unknown vector {name}")),
    })
}

fn percent_decode(text: &str) -> String {
    let mut bytes = text.bytes();
    let mut out = Vec::new();
    while let Some(byte) = bytes.next() {
        out.push(match byte {
            b'+' => b' ',
            b'%' => {
                let hex = [bytes.next().unwrap(), bytes.next().unwrap()];
                u8::from_str_radix(std::str::from_utf8(&hex).unwrap(), 16).unwrap()
            }
            other => other,
        });
    }
    String::from_utf8(out).unwrap()
}

/// The request in the corpus's own terms.
fn observe(seen: &Seen) -> Result<Value, String> {
    let (path, search) = seen.target.split_once('?').unwrap_or((&seen.target, ""));
    let mut query = BTreeMap::new();
    for pair in search.split('&').filter(|pair| !pair.is_empty()) {
        let (key, value) = pair.split_once('=').ok_or("query pair")?;
        let repeated = query.insert(percent_decode(key), percent_decode(value));
        ensure!(repeated.is_none(), "repeated query key");
    }
    let header = |name: &str| seen.headers.get(name).map(String::as_str);
    ensure!(
        header("authorization") == Some("Bearer fixture-token"),
        "authorization"
    );
    ensure!(header("accept") == Some("application/json"), "accept");
    let json_type = (!seen.body.is_empty()).then_some("application/json");
    ensure!(header("content-type") == json_type, "content-type");
    let body = match json_type {
        Some(_) => serde_json::from_slice(&seen.body).map_err(|e| e.to_string())?,
        None => Value::Null,
    };
    Ok(json!({"method": seen.method, "path": path, "query": query, "body": body}))
}

/// The only operations that corpus data can select.
async fn invoke(client: &Client, call: &Value) -> Result<Value, Error> {
    let text = |key: &str| call[key].as_str().unwrap_or_default();
    let optional = |key: &str| call.get(key).map(|value| expand(value).unwrap());
    let (input, query, options) = (optional("input"), optional("query"), optional("options"));
    let (input, query, options) = (input.unwrap_or_default(), query.as_ref(), options.as_ref());
    let sandboxes = client.sandboxes(text("namespace"));
    let (sandbox, process) = (text("sandboxId"), text("processId"));
    let processes = sandboxes.processes(sandbox);
    match text("operation") {
        "sandboxReference" => sandbox_reference(&input).map(|r| serde_json::to_value(r).unwrap()),
        "processReference" => {
            sandbox_process_reference(&input).map(|r| serde_json::to_value(r).unwrap())
        }
        "capabilities" => sandboxes.capabilities(options).await,
        "create" => sandboxes.create(&input, options).await,
        "get" => sandboxes.get(sandbox, options).await,
        "list" => sandboxes.list(query, options).await,
        "stop" => sandboxes.stop(sandbox, options).await,
        "delete" => sandboxes.delete(sandbox, options).await,
        "processes.start" => processes.start(&input, options).await,
        "processes.get" => processes.get(process, options).await,
        "processes.list" => processes.list(options).await,
        "processes.connect" => processes.connect(process, options).await,
        "processes.logs" => processes.logs(process, query, options).await,
        "processes.wait" => processes.wait(process, query, options).await,
        "processes.cancel" => processes.cancel(process, options).await,
        other => panic!("unknown operation {other}"),
    }
}

fn classify(error: &Error) -> Value {
    match error {
        Error::NotSent(_) => json!({"kind": "not_sent"}),
        Error::Http { status, code } => json!({"kind": "http", "status": status, "code": code}),
        Error::Transport(_) => json!({"kind": "transport"}),
        Error::Timeout => json!({"kind": "timeout"}),
        other => json!({"kind": "other", "detail": other.to_string()}),
    }
}

fn base64(text: &str) -> Vec<u8> {
    const ALPHABET: &[u8] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
    let (mut out, mut bits, mut held) = (Vec::new(), 0u32, 0);
    for byte in text.trim_end_matches('=').bytes() {
        bits = (bits << 6) | ALPHABET.iter().position(|b| *b == byte).unwrap() as u32;
        held += 6;
        if held >= 8 {
            held -= 8;
            out.push((bits >> held) as u8);
        }
    }
    out
}

fn stream_hex(result: &Value, stream: &str) -> String {
    let chunks = result["output"]["chunks"].as_array().unwrap();
    chunks
        .iter()
        .filter(|chunk| chunk["stream"] == stream)
        .flat_map(|chunk| base64(chunk["data"].as_str().unwrap()))
        .map(|byte| format!("{byte:02x}"))
        .collect()
}

/// Replay one case and return its normalized evidence, or the first difference.
async fn replay(transport: &Transport, sentinel: &str, case: &Value) -> Result<Value, String> {
    closed(case, &["name", "calls"], "case")?;
    let name = case["name"].as_str().ok_or("case name")?;
    let calls = case["calls"].as_array().ok_or("case calls")?;
    let mut answers = Vec::new();
    for http in calls.iter().filter_map(|call| call.get("http")) {
        closed(http, &["status", "json", "outcome"], name)?;
        answers.push(match http.get("outcome").and_then(Value::as_str) {
            Some("lost") => Answer::Lost,
            Some("hang") => Answer::Hang,
            Some(other) => return Err(format!("{name}: unknown outcome {other}")),
            None => Answer::Json(
                http["status"].as_u64().unwrap() as u16,
                http["json"].clone(),
            ),
        });
    }
    let mock = Mock::script(answers).await;
    let client = mock.client(transport);
    let mut steps = Vec::new();

    for (index, call) in calls.iter().enumerate() {
        let at = format!("{name}[{index}]");
        let known = [
            "operation",
            "namespace",
            "sandboxId",
            "processId",
            "input",
            "query",
            "options",
            "abort",
            "http",
            "expect",
        ];
        closed(call, &known, &at)?;
        let expect = &call["expect"];
        closed(expect, &["request", "facts", "decoded", "error"], &at)?;
        let (facts, wanted) = (expect.get("facts"), expect.get("error"));
        ensure!(
            facts.is_some() != wanted.is_some(),
            "{at}: facts or an error"
        );
        let answered = call.get("http").is_some();
        ensure!(
            answered == expect.get("request").is_some(),
            "{at}: answer needs a request"
        );

        let before = mock.count();
        let hangs = call["http"]["outcome"] == "hang";
        // `None` means that the caller dropped the pending future.
        let outcome = match call.get("abort").and_then(Value::as_str) {
            Some("after_dispatch") => {
                let mut pending = pin!(invoke(&client, call));
                within(async {
                    tokio::select! {
                        biased;
                        early = &mut pending => Some(early),
                        () = async {
                            while mock.count() == before {
                                mock.observed.notified().await;
                            }
                        } => None,
                    }
                })
                .await
            }
            Some(other) => return Err(format!("{at}: unknown abort {other}")),
            None => Some(within(invoke(&client, call)).await),
        };
        if hangs {
            // The server must see the local cancellation as a closed connection.
            within(mock.abandoned.notified()).await;
        }
        tokio::time::sleep(Duration::from_millis(10)).await; // A stray request would show here.

        let requests = mock.seen()[before..]
            .iter()
            .map(observe)
            .collect::<Result<Vec<_>, _>>()?;
        let expected = expect.get("request").map(expand).transpose()?;
        let expected: Vec<Value> = expected.into_iter().collect();
        ensure!(requests == expected, "{at}: requests differ: {requests:?}");

        let outcome = match (outcome, wanted) {
            (Some(Ok(result)), None) => {
                let source = if answered {
                    &call["http"]["json"]
                } else {
                    &call["input"]
                };
                ensure!(&result == source, "{at}: result was changed");
                for (path, value) in facts.and_then(Value::as_object).ok_or("facts")? {
                    let found = result.pointer(path);
                    ensure!(found == Some(value), "{at}: fact {path} is {found:?}");
                }
                if let Some(decoded) = expect.get("decoded") {
                    let streams = json!({
                        "stdoutHex": stream_hex(&result, "stdout"),
                        "stderrHex": stream_hex(&result, "stderr"),
                    });
                    ensure!(&streams == decoded, "{at}: streams are {streams}");
                }
                json!({"result": result})
            }
            (Some(Ok(_)), Some(_)) => return Err(format!("{at}: expected an error")),
            (Some(Err(error)), None) => return Err(format!("{at}: unexpected error {error}")),
            (None, None) => return Err(format!("{at}: dropped, but a result was expected")),
            (failed, Some(wanted)) => {
                closed(wanted, &["kind", "field", "status", "code"], &at)?;
                let mut wanted = wanted.clone();
                let field = wanted.as_object_mut().unwrap().remove("field");
                let found = match &failed {
                    Some(Err(error)) => classify(error),
                    _ => json!({"kind": "aborted"}),
                };
                ensure!(found == wanted, "{at}: error is {found}");
                if let Some(Err(error)) = failed {
                    let shown = format!("{error} {error:?}");
                    ensure!(!shown.contains(sentinel), "{at}: message repeats a secret");
                    if error.is_not_sent() {
                        let field = field.as_ref().and_then(Value::as_str).ok_or("field")?;
                        ensure!(error.to_string().contains(field), "{at}: must name {field}");
                    }
                }
                found
            }
        };
        steps.push(json!({
            "operation": call["operation"], "requests": requests, "outcome": outcome,
        }));
    }
    Ok(json!({"case": name, "steps": steps}))
}

fn corpus() -> Value {
    serde_json::from_str(CORPUS).unwrap()
}

fn case(corpus: &Value, name: &str) -> Value {
    let cases = corpus["cases"].as_array().unwrap();
    cases
        .iter()
        .find(|case| case["name"] == name)
        .unwrap()
        .clone()
}

fn sentinel(corpus: &Value) -> &str {
    corpus["client"]["secretSentinel"].as_str().unwrap()
}

/// Set `SANDBOX_EVIDENCE` to a file path to keep the normalized transcript as JSON lines.
#[tokio::test]
async fn corpus_replays_completely() {
    let corpus = corpus();
    assert_eq!(corpus["schemaVersion"], 1);
    assert_eq!(corpus["contract"], "sandbox-pipe-v1");
    assert_eq!(corpus["client"]["token"], TOKEN);
    let cases = corpus["cases"].as_array().unwrap();
    let transport = transport();
    let (mut evidence, mut requests, mut answered) = (String::new(), 0, Vec::new());
    for case in cases {
        let item = replay(&transport, sentinel(&corpus), case).await;
        let item = item.unwrap_or_else(|difference| panic!("{difference}"));
        for step in item["steps"].as_array().unwrap() {
            requests += step["requests"].as_array().unwrap().len();
            if step["outcome"].get("result").is_some() && step["requests"][0].is_object() {
                answered.push((step["operation"].clone(), step["requests"][0].clone()));
            }
        }
        evidence.push_str(&format!("{item}\n"));
    }
    assert_eq!(cases.len(), 99);
    // Every published route must have been answered at its own method and path.
    let routes = corpus["routes"].as_array().unwrap();
    assert_eq!(routes.len(), 13);
    for route in routes {
        let path: Vec<_> = route["path"].as_str().unwrap().split('/').collect();
        let mut calls = answered
            .iter()
            .filter(|(name, _)| *name == route["operation"])
            .peekable();
        assert!(calls.peek().is_some(), "no answered call for {route}");
        for (_, request) in calls {
            assert_eq!(request["method"], route["method"]);
            let sent: Vec<_> = request["path"].as_str().unwrap().split('/').collect();
            assert_eq!(sent.len(), path.len(), "{route}");
            for (sent, part) in sent.iter().zip(&path) {
                assert!(part.starts_with(':') || sent == part, "{route}");
            }
        }
    }
    println!("cases={} requests={requests}", cases.len());
    if let Ok(path) = std::env::var("SANDBOX_EVIDENCE") {
        std::fs::write(path, evidence).unwrap();
    }
}

/// A replay that accepts a wrong expectation proves nothing, so each kind must be detected.
#[tokio::test]
async fn replay_detects_wrong_expectations() {
    let corpus = corpus();
    let transport = transport();
    let checks = [
        (
            "process-start",
            "/calls/0/expect/request/method",
            json!("PUT"),
            "requests differ",
        ),
        (
            "process-start",
            "/calls/0/expect/request/path",
            json!("/wrong"),
            "requests differ",
        ),
        (
            "process-start",
            "/calls/0/expect/request/body/argv/1",
            json!("x"),
            "requests differ",
        ),
        (
            "wait-explicit-zero-timed-out-without-cancel",
            "/calls/0/expect/request/query",
            json!({}),
            "requests differ",
        ),
        (
            "process-start",
            "/calls/0/expect/facts/~1created",
            json!(false),
            "fact /created",
        ),
        (
            "logs-split-character-per-stream",
            "/calls/0/expect/decoded/stderrHex",
            json!("fe"),
            "streams",
        ),
        (
            "delete-not-stopped",
            "/calls/0/expect/error/status",
            json!(410),
            "error is",
        ),
        (
            "delete-not-stopped",
            "/calls/0/expect/error/code",
            json!("other"),
            "error is",
        ),
        (
            "cancel-lost-reply-is-not-retried",
            "/calls/0/expect/error/kind",
            json!("timeout"),
            "error is",
        ),
        (
            "start-aborted-by-caller-sends-no-cancel",
            "/calls/0/expect/error/kind",
            json!("transport"),
            "error is",
        ),
        (
            "refuse-start-pty",
            "/calls/0/expect/error/field",
            json!("stdin"),
            "must name",
        ),
        (
            "refuse-list-limit-101",
            "/calls/0/query/limit",
            json!(100),
            "requests differ",
        ),
        (
            "sandbox-delete",
            "/calls/0/sandboxId",
            json!(PROCESS),
            "requests differ",
        ),
    ];
    for (name, path, wrong, difference) in checks {
        let mut case = case(&corpus, name);
        assert!(replay(&transport, sentinel(&corpus), &case).await.is_ok());
        let target = case
            .pointer_mut(path)
            .unwrap_or_else(|| panic!("{name} has no {path}"));
        assert_ne!(*target, wrong);
        *target = wrong;
        let found = replay(&transport, sentinel(&corpus), &case)
            .await
            .unwrap_err();
        assert!(found.contains(difference), "{name} {path}: {found}");
    }
}

// ---- Transport rules ----

fn start_input() -> Value {
    json!({"requestId": "start-1", "generation": 1, "argv": ["npm", "test"]})
}

fn raw(status: u16, headers: &str, body: &str) -> Answer {
    let length = body.len();
    Answer::Raw(
        format!("HTTP/1.1 {status} X\r\n{headers}content-length: {length}\r\nconnection: close\r\n\r\n{body}")
            .into_bytes(),
    )
}

#[tokio::test]
async fn redirects_are_refused_even_if_the_builder_allows_them() {
    let elsewhere = Mock::script(vec![]).await;
    let builder = ClientBuilder::new().no_proxy();
    let builder = builder.redirect(reqwest::redirect::Policy::limited(10));
    let transport = Transport::from_builder(builder).unwrap();
    for status in [301, 302, 303, 307, 308] {
        let location = format!("location: {}/stolen\r\n", elsewhere.url);
        let mock = Mock::script(vec![raw(status, &location, "")]).await;
        let client = mock.client(&transport);
        let error = client
            .sandboxes("lab")
            .processes(SANDBOX)
            .start(&start_input(), None)
            .await;
        assert_eq!(error, Err(Error::Transport(TransportFailure::Redirect)));
        assert_eq!(mock.count(), 1);
    }
    assert_eq!(elsewhere.count(), 0);
}

#[tokio::test]
async fn mutations_are_sent_once_when_a_reused_connection_fails() {
    let transport = transport();
    let mock = Mock::script(vec![Answer::Json(200, json!({})), Answer::Lost]).await;
    let client = mock.client(&transport);
    let sandboxes = client.sandboxes("lab");
    sandboxes.get(SANDBOX, None).await.unwrap();
    let error = sandboxes
        .processes(SANDBOX)
        .start(&start_input(), None)
        .await;
    assert_eq!(error, Err(Error::Transport(TransportFailure::Exchange)));
    tokio::time::sleep(Duration::from_millis(50)).await;
    let seen = mock.seen();
    assert_eq!(seen.len(), 2);
    assert_eq!(
        seen[0].connection, seen[1].connection,
        "the connection must be reused"
    );

    // The server closes an idle connection just as the next request is written.
    let mock = Mock::new(|_| Answer::JsonThenClose(json!({}))).await;
    let client = mock.client(&transport);
    let processes = client.sandboxes("lab").processes(SANDBOX);
    for _ in 0..200 {
        let before = mock.count();
        let result = processes.start(&start_input(), None).await;
        let sent = mock.count() - before;
        assert!(
            sent == 1 || (sent == 0 && result.is_err()),
            "{sent} {result:?}"
        );
    }
}

#[tokio::test]
async fn unusable_success_bodies_are_errors() {
    let transport = transport();
    for body in ["", "{", "<html>", "{} {}"] {
        let mock = Mock::script(vec![raw(201, "", body)]).await;
        let client = mock.client(&transport);
        let error = client
            .sandboxes("lab")
            .processes(SANDBOX)
            .start(&start_input(), None)
            .await;
        let reason = ResponseFailure::InvalidJson;
        assert_eq!(
            error,
            Err(Error::Response {
                status: 201,
                reason
            }),
            "{body}"
        );
        assert_eq!(mock.count(), 1);
    }
    // A body that ends early is a lost answer, not a short one.
    let cut = b"HTTP/1.1 200 X\r\ncontent-length: 9\r\n\r\n{}".to_vec();
    let mock = Mock::script(vec![Answer::Raw(cut)]).await;
    let error = mock
        .client(&transport)
        .sandboxes("lab")
        .capabilities(None)
        .await;
    assert_eq!(error, Err(Error::Transport(TransportFailure::Exchange)));
}

#[tokio::test]
async fn bodies_are_bounded_for_every_status() {
    let transport = transport();
    let endless = |status| {
        let head = format!("HTTP/1.1 {status} X\r\ncontent-type: application/json\r\n\r\n");
        Answer::Endless(head, vec![b' '; 1 << 20], Duration::ZERO)
    };
    let mock = Mock::script(vec![endless(200), endless(503)]).await;
    let client = mock.client(&transport);
    let sandboxes = client.sandboxes("lab");
    let error = sandboxes.capabilities(None).await;
    let reason = ResponseFailure::TooLarge;
    assert_eq!(
        error,
        Err(Error::Response {
            status: 200,
            reason
        })
    );
    within(mock.abandoned.notified()).await;
    let error = sandboxes.capabilities(None).await;
    let code = "request_failed".to_owned();
    assert_eq!(error, Err(Error::Http { status: 503, code }));
    within(mock.abandoned.notified()).await;

    // The limits themselves are accepted, and one more byte is not.
    let padded = |text: &str, length: usize| format!("{text}{}", " ".repeat(length - text.len()));
    let busy = r#"{"error":"sandbox_store_busy"}"#;
    let mock = Mock::script(vec![
        raw(200, "", &padded("{}", MAX_RESPONSE_BODY_BYTES)),
        raw(200, "", &padded("{}", MAX_RESPONSE_BODY_BYTES + 1)),
        raw(503, "", &padded(busy, MAX_ERROR_BODY_BYTES)),
        raw(503, "", &padded(busy, MAX_ERROR_BODY_BYTES + 1)),
    ])
    .await;
    let client = mock.client(&transport);
    let sandboxes = client.sandboxes("lab");
    let mut shown = Vec::new();
    for _ in 0..4 {
        let result = sandboxes.capabilities(None).await;
        shown.push(result.map_or_else(|error| error.to_string(), |value| value.to_string()));
    }
    let large = "(200) response body is too large";
    assert_eq!(
        shown,
        [
            "{}",
            large,
            "(503) sandbox_store_busy",
            "(503) request_failed"
        ]
    );
}

#[tokio::test]
async fn one_deadline_covers_the_headers_and_the_whole_body() {
    let transport = transport();
    let options = json!({"transportTimeoutMs": 200});
    for status in [200, 503] {
        let head = format!("HTTP/1.1 {status} X\r\n\r\n");
        let slow = Answer::Endless(head, vec![b' '], Duration::from_millis(20));
        let mock = Mock::script(vec![slow]).await;
        let client = mock.client(&transport);
        let begun = Instant::now();
        let error = client.sandboxes("lab").stop(SANDBOX, Some(&options)).await;
        assert_eq!(error, Err(Error::Timeout));
        let elapsed = begun.elapsed();
        assert!(elapsed >= Duration::from_millis(200) && elapsed < Duration::from_secs(3));
        within(mock.abandoned.notified()).await;
        assert_eq!(mock.count(), 1);
    }
}

#[tokio::test]
async fn dropping_a_future_only_cancels_locally() {
    let transport = transport();
    let mock = Mock::script(vec![Answer::Hang, Answer::Json(200, json!({"ok": true}))]).await;
    let client = mock.client(&transport);
    let processes = client.sandboxes("lab").processes(SANDBOX);
    let input = start_input();
    drop(processes.start(&input, None));
    tokio::time::sleep(Duration::from_millis(20)).await;
    assert_eq!(mock.count(), 0, "an unpolled future sends nothing");

    tokio::select! {
        result = processes.start(&input, None) => panic!("{result:?}"),
        () = mock.observed.notified() => {}
    }
    within(mock.abandoned.notified()).await;
    tokio::time::sleep(Duration::from_millis(20)).await;
    assert_eq!(mock.count(), 1, "no cancel or retry follows");
    assert_eq!(processes.get(PROCESS, None).await, Ok(json!({"ok": true})));
}

#[tokio::test]
async fn clients_share_a_borrowed_transport() {
    let transport = transport();
    let mock = Mock::new(|_| Answer::Json(200, json!({}))).await;
    let first = mock.client(&transport);
    first.sandboxes("lab").capabilities(None).await.unwrap();
    drop(first);
    let second = mock.client(&transport);
    second.sandboxes("@lab").capabilities(None).await.unwrap();
    drop(transport);
    second.sandboxes("lab").capabilities(None).await.unwrap();
    let seen = mock.seen();
    assert_eq!(seen.len(), 3);
    assert!(
        seen.iter().all(|request| request.connection == 0),
        "one connection is reused"
    );
    assert!(seen.iter().all(|request| request.target == seen[0].target));
}

#[tokio::test]
async fn errors_and_debug_output_hold_no_private_data() {
    let transport = transport();
    let secret = "private-token-value";
    let hostile = [
        json!({"error": secret}),
        json!({"error": {"code": format!("x_{secret}"), "message": secret}}),
        json!({"error": "A sentence with private-body-text"}),
        json!({"code": "x".repeat(129)}),
        json!("private-body-text"),
    ];
    let mock = Mock::new(move |request| {
        let index: usize = request.target.rsplit('=').next().unwrap().parse().unwrap();
        Answer::Json(400, hostile[index - 1].clone())
    })
    .await;
    let client = Client::new(&transport, &mock.url, secret).unwrap();
    for limit in 1..=5 {
        let error = client
            .sandboxes("lab")
            .list(Some(&json!({"limit": limit})), None)
            .await;
        let code = "request_failed".to_owned();
        assert_eq!(error, Err(Error::Http { status: 400, code }));
    }

    // Nothing listens on a port that was just released.
    let free = std::net::TcpListener::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap();
    let remote = format!("http://{free}/private-path");
    let client = Client::new(&transport, &remote, secret).unwrap();
    let error = client
        .sandboxes("private-name")
        .capabilities(None)
        .await
        .unwrap_err();
    assert_eq!(error, Error::Transport(TransportFailure::Connect));
    assert!(error.source().is_none());
    let shown = format!("{error} {error:?} {client:?} {transport:?}");
    assert!(
        !shown.contains("private") && !shown.contains("127.0.0.1"),
        "{shown}"
    );

    for remote in [
        "ftp://private",
        "private",
        "http://private:x@h",
        "http://h?private",
        "http://h#private",
    ] {
        let error = Client::new(&transport, remote, secret).unwrap_err();
        assert!(
            error.is_not_sent() && !error.to_string().contains("private"),
            "{error}"
        );
    }
    for token in ["", "private\nvalue"] {
        let error = Client::new(&transport, "http://h", token).unwrap_err();
        assert!(
            error.is_not_sent() && !error.to_string().contains("private"),
            "{error}"
        );
    }
}

// ---- Portable input rules ----

fn parsed(text: &str) -> Value {
    serde_json::from_str(text).unwrap()
}

#[tokio::test]
async fn numbers_and_lengths_are_portable() {
    let mock = Mock::new(|_| Answer::Json(200, json!({}))).await;
    let transport = transport();
    let client = mock.client(&transport);
    let sandboxes = client.sandboxes("lab");
    let processes = sandboxes.processes(SANDBOX);
    let start = |generation: &str| {
        let mut input = start_input();
        input["generation"] = parsed(generation);
        input
    };

    for bad in [
        "9007199254740992",
        "9007199254740992.0",
        "9007199254740993",
        "18446744073709551615",
        "18446744073709551616",
        "18446744073709551617",
        "340282366920938463463374607431768211457",
        "1e300",
        "-1",
        "-1.0",
        "0",
        "-0",
        "1.5",
        "true",
        "null",
        "\"1\"",
        "[1]",
    ] {
        let error = processes.start(&start(bad), None).await.unwrap_err();
        assert!(
            error.is_not_sent() && error.to_string().contains("generation"),
            "{bad}"
        );
    }
    assert_eq!(mock.count(), 0);
    for (good, sent) in [
        ("9007199254740991", 9_007_199_254_740_991_u64),
        ("9007199254740991.0", 9_007_199_254_740_991_u64),
        ("4294967296.0", 4_294_967_296_u64),
        ("4294967295.0", 4_294_967_295),
        ("1.0", 1),
        ("2e0", 2),
    ] {
        processes.start(&start(good), None).await.unwrap();
        let body = String::from_utf8(mock.seen().last().unwrap().body.clone()).unwrap();
        assert!(body.contains(&format!("\"generation\":{sent},")), "{body}");
    }
    processes
        .wait(PROCESS, Some(&parsed(r#"{"timeoutMs":-0.0}"#)), None)
        .await
        .unwrap();
    assert!(
        mock.seen()
            .last()
            .unwrap()
            .target
            .ends_with("/wait?timeoutMs=0")
    );

    // A cursor is measured in UTF-16 code units: this character is two.
    let cursor = |count| json!({"cursor": "🌊".repeat(count)});
    sandboxes.list(Some(&cursor(128)), None).await.unwrap();
    let before = mock.count();
    assert!(
        sandboxes
            .list(Some(&cursor(129)), None)
            .await
            .unwrap_err()
            .is_not_sent()
    );

    // Explicit null is a value, never an omission.
    let null = Value::Null;
    let mut inputs = Vec::new();
    for key in ["cwd", "env", "timeoutSeconds"] {
        let mut input = start_input();
        input[key] = Value::Null;
        inputs.push(input);
    }
    for input in &inputs {
        assert!(
            processes
                .start(input, None)
                .await
                .unwrap_err()
                .is_not_sent()
        );
    }
    assert!(
        sandboxes
            .list(Some(&null), None)
            .await
            .unwrap_err()
            .is_not_sent()
    );
    assert!(
        sandboxes
            .capabilities(Some(&null))
            .await
            .unwrap_err()
            .is_not_sent()
    );
    for namespace in ["", " ", "\u{feff}", ".", "..", "@..", "@"] {
        assert!(
            client
                .sandboxes(namespace)
                .capabilities(None)
                .await
                .unwrap_err()
                .is_not_sent()
        );
    }
    assert_eq!(mock.count(), before);
}

#[tokio::test]
async fn misplaced_values_are_not_repeated() {
    let transport = transport();
    let client = Client::new(&transport, "http://127.0.0.1:9", TOKEN).unwrap();
    let processes = client.sandboxes("lab").processes(SANDBOX);
    for key in [
        "sk-private-1",
        "private value",
        &format!("private{}", "x".repeat(60)),
    ] {
        let mut unknown = start_input();
        unknown[key] = json!(1);
        let mut env = start_input();
        env["env"] = json!({key: "\0"});
        for input in [unknown, env] {
            let error = processes.start(&input, None).await.unwrap_err();
            assert!(
                error.is_not_sent() && !error.to_string().contains("private"),
                "{error}"
            );
        }
    }
}

#[test]
fn operation_futures_are_send() {
    fn check<T: Send>(value: T) -> T {
        value
    }
    let client = Client::new(&transport(), "http://127.0.0.1:9", TOKEN).unwrap();
    let input = start_input();
    let processes = client.sandboxes("lab").processes(SANDBOX);
    drop(check(processes.start(&input, None)));
    drop(check(processes.wait(PROCESS, None, None)));
}

// ---- README example ----

/// A stand-in server whose only program, `check VALUE`, exits 0 for 42 and 1 otherwise.
async fn example_server() -> Mock {
    let started: Mutex<BTreeMap<String, (String, i64)>> = Mutex::default();
    Mock::new(move |request| {
        let mut started = started.lock().unwrap();
        let path = request.target.split('?').next().unwrap();
        if request.method == "POST" && path.ends_with("/sandboxes") {
            return Answer::Json(
                201,
                json!({"sandbox": {"id": SANDBOX, "generation": 1}, "created": true}),
            );
        }
        if request.method == "POST" && path.ends_with("/processes") {
            let input: Value = serde_json::from_slice(&request.body).unwrap();
            let request_id = input["requestId"].as_str().unwrap().to_owned();
            let next = format!("{:064x}", started.len() + 1);
            let created = !started.contains_key(&request_id);
            let exit = i64::from(input["argv"][1] != "42");
            let id = &started.entry(request_id).or_insert((next, exit)).0;
            return Answer::Json(
                201,
                json!({"process": {"id": id, "state": "running"}, "created": created}),
            );
        }
        let (id, exit) = started.values().find(|(id, _)| path.contains(id)).unwrap();
        let process = json!({"id": id, "state": "exited", "exitCode": exit});
        if path.ends_with("/logs") {
            let data = if *exit == 0 {
                "b2sK"
            } else {
                "d2FudGVkIDQyCg=="
            };
            let chunks = json!([{"stream": "stdout", "data": data}]);
            let output = json!({"status": "available", "chunks": chunks, "hasMore": false});
            return Answer::Json(200, json!({"process": process, "output": output}));
        }
        Answer::Json(200, json!({"process": process, "timedOut": false}))
    })
    .await
}

async fn check(
    client: &Client,
    request_id: &str,
    value: &str,
) -> Result<(i64, bool, String), Error> {
    let sandboxes = client.sandboxes("lab");
    let target = json!({"adapter": "nymph-host", "hostId": "c6e1c6e1c6e1c6e1c6e1c6e1", "enrollmentId": "d2b9d2b9d2b9d2b9d2b9d2b9"});
    let input =
        json!({"requestId": "example", "target": target, "mode": "host-workspace", "cwd": "/work"});
    let created = sandboxes.create(&input, None).await?;
    let processes = sandboxes.processes(created["sandbox"]["id"].as_str().unwrap());
    let input = json!({"requestId": request_id, "generation": 1, "argv": ["check", value]});
    let started = processes.start(&input, None).await?;
    let id = started["process"]["id"].as_str().unwrap();
    let ended = processes.wait(id, None, None).await?;
    let logs = processes.logs(id, None, None).await?;
    let output = base64(logs["output"]["chunks"][0]["data"].as_str().unwrap());
    let exit = ended["process"]["exitCode"].as_i64().unwrap();
    println!(
        "check {value}: exit {exit}, output {:?}",
        String::from_utf8_lossy(&output)
    );
    Ok((
        exit,
        started["created"] == true,
        String::from_utf8(output).unwrap(),
    ))
}

/// `SANDBOX_EXAMPLE_VALUE=41` makes this fail; `42` makes it pass.
#[tokio::test]
async fn example_fail_fix_repeat() {
    let mock = example_server().await;
    let transport = transport();
    let client = mock.client(&transport);
    if let Ok(value) = std::env::var("SANDBOX_EXAMPLE_VALUE") {
        let (exit, _, output) = check(&client, "run-1", &value).await.unwrap();
        assert_eq!(exit, 0, "the check failed: {output}");
        return;
    }
    let failed = check(&client, "run-1", "41").await.unwrap();
    assert_eq!(failed, (1, true, "wanted 42\n".to_owned()));
    let fixed = check(&client, "run-2", "42").await.unwrap();
    assert_eq!(fixed, (0, true, "ok\n".to_owned()));
    // The same request ID finds the same process again instead of a second run.
    let repeated = check(&client, "run-2", "42").await.unwrap();
    assert_eq!(repeated, (0, false, "ok\n".to_owned()));
}

#[tokio::test]
async fn supervisor_closed_error_codes() {
    for (body, expected) in [
        (json!({"error":"sandbox_not_found"}), "sandbox_not_found"),
        (json!({"error":"private_response_value"}), "request_failed"),
        (
            json!({"error":{"code":"sandbox_not_found"}}),
            "request_failed",
        ),
        (json!({"code":"sandbox_not_found"}), "request_failed"),
        (json!({"error":"Sandbox_not_found"}), "request_failed"),
    ] {
        let mock = Mock::script(vec![Answer::Json(409, body)]).await;
        let transport = transport();
        let error = mock
            .client(&transport)
            .sandboxes("lab")
            .get(SANDBOX, None)
            .await
            .unwrap_err();
        assert_eq!(
            error,
            Error::Http {
                status: 409,
                code: expected.to_owned()
            }
        );
        assert!(error.source().is_none());
        assert!(!format!("{error:?}").contains("private_response_value"));
        assert_eq!(mock.count(), 1);
    }
}

#[tokio::test]
async fn supervisor_success_requires_object() {
    for body in [
        json!([]),
        Value::Null,
        json!(true),
        json!(42),
        json!("text"),
    ] {
        let mock = Mock::script(vec![Answer::Json(200, body)]).await;
        let transport = transport();
        let error = mock
            .client(&transport)
            .sandboxes("lab")
            .get(SANDBOX, None)
            .await
            .unwrap_err();
        assert_eq!(
            error,
            Error::Response {
                status: 200,
                reason: ResponseFailure::InvalidJson
            }
        );
        assert_eq!(mock.count(), 1);
    }
    let body = json!({"futureField": [1,2]});
    let mock = Mock::script(vec![Answer::Json(200, body.clone())]).await;
    assert_eq!(
        mock.client(&transport())
            .sandboxes("lab")
            .get(SANDBOX, None)
            .await
            .unwrap(),
        body
    );
}

#[tokio::test]
async fn supervisor_safe_integer_float_parity() {
    let mock = Mock::new(|_| Answer::Json(200, json!({}))).await;
    let transport = transport();
    let client = mock.client(&transport);
    for (text, expected) in [
        ("9007199254740991.0", 9_007_199_254_740_991_u64),
        ("4294967296.0", 4_294_967_296),
    ] {
        let mut input = start_input();
        input["generation"] = parsed(text);
        client
            .sandboxes("lab")
            .processes(SANDBOX)
            .start(&input, None)
            .await
            .unwrap();
        let sent: Value = serde_json::from_slice(&mock.seen().last().unwrap().body).unwrap();
        assert_eq!(sent["generation"].as_u64(), Some(expected));
    }
    let mut input = start_input();
    input["generation"] = parsed("9007199254740992.0");
    assert!(
        client
            .sandboxes("lab")
            .processes(SANDBOX)
            .start(&input, None)
            .await
            .unwrap_err()
            .is_not_sent()
    );
    assert_eq!(mock.count(), 2);
}

// Actual HTTP/2 wire peer: regression for downstream feature unification.
async fn h2_frame(socket: &mut TcpStream, kind: u8, flags: u8, stream: u32, payload: &[u8]) {
    let n = payload.len();
    let mut header = vec![(n >> 16) as u8, (n >> 8) as u8, n as u8, kind, flags];
    header.extend_from_slice(&stream.to_be_bytes());
    socket.write_all(&header).await.unwrap();
    socket.write_all(payload).await.unwrap();
}

#[tokio::test]
async fn http2_refusal_never_resends_mutations() {
    for goaway in [false, true] {
        for warm in [false, true] {
            for operation in ["create", "stop", "delete", "start", "cancel"] {
                let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
                let origin = format!("http://{}", listener.local_addr().unwrap());
                let observed = Arc::new(std::sync::atomic::AtomicUsize::new(0));
                let count = observed.clone();
                let (stop_peer, mut stopped) = tokio::sync::oneshot::channel::<()>();
                let peer = tokio::spawn(async move {
                    let mut connections = tokio::task::JoinSet::new();
                    loop {
                        let accepted = tokio::select! { _ = &mut stopped => break, value = listener.accept() => value };
                        let Ok((mut socket, _)) = accepted else {
                            break;
                        };
                        let count = count.clone();
                        connections.spawn(async move {
                            let mut preface = [0u8; 24];
                            socket.read_exact(&mut preface).await.unwrap();
                            assert_eq!(&preface, b"PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n");
                            h2_frame(&mut socket, 4, 0, 0, &[]).await;
                            loop {
                                let mut head = [0u8; 9];
                                if socket.read_exact(&mut head).await.is_err() {
                                    break;
                                }
                                let len = (usize::from(head[0]) << 16)
                                    | (usize::from(head[1]) << 8)
                                    | usize::from(head[2]);
                                assert!(len <= 65536);
                                let mut payload = vec![0; len];
                                if socket.read_exact(&mut payload).await.is_err() {
                                    break;
                                }
                                let stream = u32::from_be_bytes(head[5..9].try_into().unwrap())
                                    & 0x7fff_ffff;
                                if head[3] == 4 && head[4] & 1 == 0 {
                                    h2_frame(&mut socket, 4, 1, 0, &[]).await;
                                }
                                if head[3] == 1 {
                                    let n = count.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                                    if warm && n == 0 || n > usize::from(warm) {
                                        h2_frame(&mut socket, 1, 4, stream, &[0x88]).await;
                                        h2_frame(&mut socket, 0, 1, stream, b"{}").await;
                                    } else if goaway {
                                        // last processed stream zero; request HEADERS have nevertheless arrived.
                                        h2_frame(&mut socket, 7, 0, 0, &[0; 8]).await;
                                        break;
                                    } else {
                                        h2_frame(&mut socket, 3, 0, stream, &7u32.to_be_bytes())
                                            .await;
                                    }
                                }
                            }
                        });
                    }
                    connections.abort_all();
                    while connections.join_next().await.is_some() {}
                });
                let pool = Transport::from_builder(
                    ClientBuilder::new().no_proxy().http2_prior_knowledge(),
                )
                .unwrap();
                let client = Client::new(&pool, &origin, TOKEN).unwrap();
                let api = client.sandboxes("lab");
                if warm {
                    api.capabilities(None).await.unwrap();
                }
                let options = json!({"transportTimeoutMs":1500});
                let result=match operation {
                    "create"=>api.create(&json!({"requestId":"h2-create","target":{"adapter":"nymph-host","hostId":"c6e1c6e1c6e1c6e1c6e1c6e1","enrollmentId":"d2b9d2b9d2b9d2b9d2b9d2b9"},"mode":"host-workspace","cwd":"/work"}),Some(&options)).await,
                    "stop"=>api.stop(SANDBOX,Some(&options)).await,
                    "delete"=>api.delete(SANDBOX,Some(&options)).await,
                    "start"=>api.processes(SANDBOX).start(&start_input(),Some(&options)).await,
                    "cancel"=>api.processes(SANDBOX).cancel(PROCESS,Some(&options)).await,
                    _=>unreachable!()
                };
                let _ = stop_peer.send(());
                peer.await.unwrap();
                let seen = observed.load(std::sync::atomic::Ordering::SeqCst);
                assert_eq!(
                    seen,
                    1 + usize::from(warm),
                    "{operation}, goaway={goaway}, warm={warm}, result={result:?}"
                );
                assert!(result.is_err(), "refused {operation} cannot succeed");
                assert!(
                    !result.unwrap_err().is_not_sent(),
                    "peer already saw {operation}"
                );
            }
        }
    }
}
