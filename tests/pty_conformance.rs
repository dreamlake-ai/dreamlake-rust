//! Replays the shared sandbox terminal corpus over real localhost HTTP. The
//! answers are simulated: this shows what the client sends and returns, not what
//! a server validates or a host runs. No credentials or remote server is used.

use std::{
    collections::{BTreeMap, VecDeque},
    future::Future,
    sync::{Arc, Mutex},
    time::Duration,
};

use dreamlake_sdk::{
    Client, ClientBuilder, Error, ResponseFailure, Transport, TransportFailure, Value, json,
};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::{TcpListener, TcpStream},
    sync::Notify,
};

const CORPUS: &str = include_str!("fixtures/sandbox-pty-v1.json");
const TOKEN: &str = "fixture-token";
const SANDBOX: &str = "5a1c5a1c5a1c5a1c5a1c5a1c5a1c5a1c5a1c5a1c5a1c5a1c5a1c5a1c5a1c5a1c";
const PROCESS: &str = "b3d4b3d4b3d4b3d4b3d4b3d4b3d4b3d4b3d4b3d4b3d4b3d4b3d4b3d4b3d4b3d4";
const ALPHABET: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";

/// Explicit response dialect differences from the TypeScript client that the
/// corpus records: `(case, call, what Rust gives instead)`. Every other
/// expectation must hold exactly, and an entry that is not needed is a failure.
const DIALECT_DIFFERENCES: [(&str, usize, DialectDifference); 6] = [
    // A success must be one JSON object; TypeScript returns nothing or the text.
    (
        "malformed-write-empty-success-returns-nothing",
        0,
        DialectDifference::NotAnObject,
    ),
    (
        "malformed-write-html-success-returns-text",
        0,
        DialectDifference::NotAnObject,
    ),
    (
        "malformed-write-truncated-json-returns-text",
        0,
        DialectDifference::NotAnObject,
    ),
    // Codes are read only from a string `error`, and hints are not exposed.
    (
        "write-server-retryable-hint-is-not-followed",
        0,
        DialectDifference::GenericCode,
    ),
    (
        "resize-server-retryable-hint-is-not-followed",
        0,
        DialectDifference::GenericCode,
    ),
    // The generic code is `request_failed` here and `api_error` in TypeScript.
    (
        "malformed-write-html-502-has-the-generic-code",
        0,
        DialectDifference::GenericCode,
    ),
];

#[derive(Clone, Copy)]
enum DialectDifference {
    NotAnObject,
    GenericCode,
}

// ---- Localhost server ----

#[derive(Clone, Debug)]
struct Seen {
    method: String,
    target: String,
    headers: BTreeMap<String, String>,
    body: Vec<u8>,
}

enum Answer {
    Json(u16, Value),
    /// Exact body text, then close.
    Text(u16, String),
    /// Announce a longer body than is sent, then close.
    LostBody,
    /// Close without an answer.
    Lost,
    /// Never answer.
    Hang,
}

struct Mock {
    url: String,
    seen: Arc<Mutex<Vec<Seen>>>,
    observed: Arc<Notify>,
    /// Signalled when the client closes a connection that was never answered.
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
        let (seen, observed) = (mock.seen.clone(), mock.observed.clone());
        let (abandoned, handler) = (mock.abandoned.clone(), Arc::new(handler));
        tokio::spawn(async move {
            while let Ok((mut socket, _)) = listener.accept().await {
                let (seen, observed) = (seen.clone(), observed.clone());
                let (abandoned, handler) = (abandoned.clone(), handler.clone());
                tokio::spawn(async move {
                    while let Some(request) = receive(&mut socket).await {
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

async fn receive(socket: &mut TcpStream) -> Option<Seen> {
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
        method,
        target,
        headers,
        body: data[end..].to_vec(),
    })
}

/// Returns whether the connection stays open.
async fn respond(socket: &mut TcpStream, answer: Answer, abandoned: &Notify) -> bool {
    let (status, body, extra, open) = match answer {
        Answer::Json(status, body) => (status, body.to_string(), 0, true),
        Answer::Text(status, body) => (status, body, 0, false),
        Answer::LostBody => (200, "{\"process\":".to_owned(), 9, false),
        Answer::Lost => return false,
        Answer::Hang => {
            let mut rest = [0; 64];
            while matches!(socket.read(&mut rest).await, Ok(n) if n > 0) {}
            abandoned.notify_one();
            return false;
        }
    };
    let length = body.len() + extra;
    let answer = format!("HTTP/1.1 {status} X\r\ncontent-length: {length}\r\n\r\n{body}");
    socket.write_all(answer.as_bytes()).await.is_ok() && open
}

fn transport() -> Transport {
    Transport::from_builder(ClientBuilder::new().no_proxy()).unwrap()
}

async fn within<T>(future: impl Future<Output = T>) -> T {
    tokio::time::timeout(Duration::from_secs(5), future)
        .await
        .expect("took too long")
}

// ---- Bytes ----

fn hex(text: &str) -> Vec<u8> {
    let digits = text.as_bytes().chunks(2);
    digits
        .map(|pair| u8::from_str_radix(std::str::from_utf8(pair).unwrap(), 16).unwrap())
        .collect()
}

fn encode(bytes: &[u8]) -> String {
    let mut out = String::new();
    for chunk in bytes.chunks(3) {
        let at = |index: usize| u32::from(chunk.get(index).copied().unwrap_or(0));
        let bits = at(0) << 16 | at(1) << 8 | at(2);
        for digit in 0..4 {
            out.push(if digit <= chunk.len() {
                char::from(ALPHABET[(bits >> (18 - 6 * digit)) as usize & 63])
            } else {
                '='
            });
        }
    }
    out
}

/// Lenient about unused bits, so that `encode(decode(x)) == x` tests canonical text.
fn decode(text: &str) -> Vec<u8> {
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

/// `{hex, count}`: these bytes, repeated.
fn repeated(vector: &Value) -> Vec<u8> {
    let count = vector["count"].as_u64().unwrap();
    hex(vector["hex"].as_str().unwrap()).repeat(count as usize)
}

/// Replace each `{"$base64": {hex, count}}`.
fn expand(value: &Value) -> Value {
    match value {
        Value::Array(items) => items.iter().map(expand).collect(),
        Value::Object(map) => match map.get("$base64") {
            Some(vector) if map.len() == 1 => json!(encode(&repeated(vector))),
            _ => map
                .iter()
                .map(|(key, item)| (key.clone(), expand(item)))
                .collect(),
        },
        other => other.clone(),
    }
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

/// The request in the corpus's own terms. The corpus uses no escaped query text.
fn observe(seen: &Seen) -> Result<Value, String> {
    let (path, search) = seen.target.split_once('?').unwrap_or((&seen.target, ""));
    ensure!(!search.contains(['%', '+']), "escaped query");
    let mut query = BTreeMap::new();
    for pair in search.split('&').filter(|pair| !pair.is_empty()) {
        let (key, value) = pair.split_once('=').ok_or("query pair")?;
        ensure!(query.insert(key, value).is_none(), "repeated query key");
    }
    let header = |name: &str| seen.headers.get(name).map(String::as_str);
    let token = "Bearer fixture-token";
    ensure!(header("authorization") == Some(token), "authorization");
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
    let (input, query) = (expand(&call["input"]), call.get("query"));
    let process = text("processId");
    let processes = client
        .sandboxes(text("namespace"))
        .processes(text("sandboxId"));
    match text("operation") {
        "processes.start" => processes.start(&input, None).await,
        "processes.get" => processes.get(process, None).await,
        "processes.logs" => processes.logs(process, query, None).await,
        "processes.cancel" => processes.cancel(process, None).await,
        "processes.writeTerminal" => processes.write_terminal(process, &input, None).await,
        "processes.resizeTerminal" => processes.resize_terminal(process, &input, None).await,
        other => panic!("unknown operation {other}"),
    }
}

fn answer(http: &Value, at: &str) -> Result<Answer, String> {
    closed(http, &["status", "json", "text", "outcome"], at)?;
    Ok(match http["outcome"].as_str() {
        Some("lost") => Answer::Lost,
        Some("lost_body") => Answer::LostBody,
        Some(other) => return Err(format!("{at}: unknown outcome {other}")),
        None => {
            let status = http["status"].as_u64().ok_or("status")? as u16;
            match http["text"].as_str() {
                Some(text) => Answer::Text(status, text.to_owned()),
                None => Answer::Json(status, http["json"].clone()),
            }
        }
    })
}

/// What the corpus expects, checked against what the client gave.
fn compare(call: &Value, outcome: &Result<Value, Error>, at: &str) -> Result<(), String> {
    let expect = &call["expect"];
    let sentinel = "fixture-secret-7c1e";
    if let Err(error) = outcome {
        let shown = format!("{error} {error:?}");
        ensure!(!shown.contains(sentinel), "{at}: message repeats a secret");
    }
    if let Some(wanted) = expect.get("error") {
        let known = ["kind", "field", "status", "code", "retryable", "requestId"];
        closed(wanted, &known, at)?;
        let Err(error) = outcome else {
            return Err(format!("{at}: expected an error"));
        };
        return match error {
            Error::NotSent(message) => {
                ensure!(wanted["kind"] == "not_sent", "{at}: error is {error:?}");
                let field = wanted["field"].as_str().ok_or("field")?;
                ensure!(message.contains(field), "{at}: must name {field}");
                Ok(())
            }
            Error::Http { status, code } => {
                let found = json!({"kind": "http", "status": status, "code": code});
                ensure!(&found == wanted, "{at}: error is {found}");
                Ok(())
            }
            Error::Transport(TransportFailure::Exchange) => {
                let found = json!({"kind": "transport"});
                ensure!(&found == wanted, "{at}: error is {found}");
                Ok(())
            }
            other => Err(format!("{at}: error is {other:?}")),
        };
    }
    let result = match outcome {
        Ok(result) => result,
        Err(error) => return Err(format!("{at}: unexpected error {error}")),
    };
    ensure!(
        expect.get("returns").is_none(),
        "{at}: returned a JSON object"
    );
    ensure!(
        result == &call["http"]["json"],
        "{at}: result was changed: {result}"
    );
    for (path, value) in expect["facts"].as_object().into_iter().flatten() {
        let found = result.pointer(path);
        ensure!(found == Some(value), "{at}: fact {path} is {found:?}");
    }
    for path in expect["absent"].as_array().into_iter().flatten() {
        let path = path.as_str().ok_or("absent")?;
        ensure!(result.pointer(path).is_none(), "{at}: {path} is present");
    }
    if let Some(decoded) = expect.get("decoded") {
        closed(decoded, &["ptyHex"], at)?;
        let chunks = result["output"]["chunks"].as_array().ok_or("chunks")?;
        let bytes: Vec<u8> = chunks
            .iter()
            .filter(|chunk| chunk["stream"] == "pty")
            .flat_map(|chunk| decode(chunk["data"].as_str().unwrap()))
            .collect();
        let wanted = hex(decoded["ptyHex"].as_str().ok_or("ptyHex")?);
        ensure!(bytes == wanted, "{at}: stream is {bytes:?}");
    }
    Ok(())
}

/// Replay one case. Returns how many requests were sent, or the first difference.
async fn replay(transport: &Transport, case: &Value) -> Result<usize, String> {
    closed(case, &["name", "note", "calls"], "case")?;
    let name = case["name"].as_str().ok_or("case name")?;
    let calls = case["calls"].as_array().ok_or("case calls")?;
    let answers = calls
        .iter()
        .filter_map(|call| call.get("http"))
        .map(|http| answer(http, name))
        .collect::<Result<Vec<_>, _>>()?;
    let mock = Mock::script(answers).await;
    let client = mock.client(transport);
    let mut bodies: Vec<Vec<u8>> = Vec::new();

    for (index, call) in calls.iter().enumerate() {
        let at = format!("{name}[{index}]");
        let known = [
            "operation",
            "namespace",
            "sandboxId",
            "processId",
            "input",
            "query",
            "http",
            "expect",
        ];
        closed(call, &known, &at)?;
        let expect = &call["expect"];
        // `bodyUtf8` is the TypeScript key order; bodies are compared as JSON.
        let known = [
            "request",
            "bodyUtf8",
            "sentBytes",
            "sameBodyAsCall",
            "facts",
            "absent",
            "decoded",
            "returns",
            "error",
        ];
        closed(expect, &known, &at)?;
        ensure!(
            call.get("http").is_some() == expect.get("request").is_some(),
            "{at}: answer needs a request"
        );

        let before = mock.count();
        let outcome = within(invoke(&client, call)).await;
        tokio::time::sleep(Duration::from_millis(10)).await; // A stray request would show here.
        let seen = mock.seen().split_off(before);
        let requests = seen.iter().map(observe).collect::<Result<Vec<_>, _>>()?;
        let expected: Vec<Value> = expect.get("request").map(expand).into_iter().collect();
        ensure!(requests == expected, "{at}: requests differ: {requests:?}");
        bodies.push(seen.first().map_or(vec![], |seen| seen.body.clone()));
        if let Some(sent) = expect.get("sentBytes") {
            let data = requests[0]["body"]["dataBase64"].as_str().ok_or("data")?;
            ensure!(decode(data) == repeated(sent), "{at}: sent bytes differ");
        }
        if let Some(same) = expect.get("sameBodyAsCall") {
            let same = same.as_u64().ok_or("sameBodyAsCall")? as usize;
            ensure!(bodies[same] == bodies[index], "{at}: bodies differ");
        }

        let compared = compare(call, &outcome, &at);
        let difference = DIALECT_DIFFERENCES
            .iter()
            .find(|(case, call, _)| (*case, *call) == (name, index));
        let Some((_, _, difference)) = difference else {
            compared?;
            continue;
        };
        ensure!(
            compared.is_err(),
            "{at}: dialect difference no longer applies"
        );
        let status = call["http"]["status"].as_u64().ok_or("status")? as u16;
        let wanted = match difference {
            DialectDifference::NotAnObject => Error::Response {
                status,
                reason: ResponseFailure::InvalidJson,
            },
            DialectDifference::GenericCode => {
                ensure!(expect["error"]["status"] == status, "{at}: status");
                Error::Http {
                    status,
                    code: "request_failed".to_owned(),
                }
            }
        };
        ensure!(outcome == Err(wanted), "{at}: outcome is {outcome:?}");
    }
    Ok(mock.count())
}

fn corpus() -> Value {
    serde_json::from_str(CORPUS).unwrap()
}

#[tokio::test]
async fn corpus_replays_with_only_the_listed_dialect_differences() {
    let corpus = corpus();
    assert_eq!(corpus["schemaVersion"], 1);
    assert_eq!(corpus["contract"], "sandbox-pty-v1");
    assert_eq!(corpus["client"]["token"], TOKEN);
    let cases = corpus["cases"].as_array().unwrap();
    let transport = transport();
    let (mut calls, mut expected, mut requests, mut differences) = (0, 0, 0, vec![]);
    for case in cases {
        let steps = case["calls"].as_array().unwrap();
        calls += steps.len();
        expected += steps
            .iter()
            .filter(|call| call["expect"].get("request").is_some())
            .count();
        match replay(&transport, case).await {
            Ok(sent) => requests += sent,
            Err(difference) => differences.push(difference),
        }
    }
    assert!(differences.is_empty(), "{differences:#?}");
    assert_eq!((cases.len(), calls), (111, 119));
    assert_eq!(requests, expected);
    for (name, index, _) in DIALECT_DIFFERENCES {
        let case = cases.iter().find(|case| case["name"] == name).unwrap();
        assert!(case["calls"].get(index).is_some(), "{name}[{index}]");
    }
    println!(
        "cases={} calls={calls} requests={requests} dialect_differences={}",
        cases.len(),
        DIALECT_DIFFERENCES.len()
    );
}

/// A replay that accepts a wrong expectation proves nothing, so each kind must be detected.
#[tokio::test]
async fn replay_detects_wrong_expectations() {
    let corpus = corpus();
    let transport = transport();
    let write = "write-nul-1-byte";
    let lost = "write-lost-reply-is-uncertain-and-sent-once";
    for (name, path, wrong, difference) in [
        (write, "/expect/request/method", json!("PUT"), "requests"),
        (write, "/expect/request/path", json!("/wrong"), "requests"),
        (
            write,
            "/expect/request/body/dataBase64",
            json!("AQ=="),
            "requests",
        ),
        (write, "/expect/sentBytes/hex", json!("01"), "sent bytes"),
        (
            write,
            "/expect/facts/~1operation~1id",
            json!("other"),
            "fact",
        ),
        (
            "resize-1x1",
            "/expect/request/body/cols",
            json!(2),
            "requests",
        ),
        (
            "refuse-resize-cols-0",
            "/expect/error/field",
            json!("rows"),
            "must name",
        ),
        ("refuse-resize-cols-0", "/input/cols", json!(1), "requests"),
        (
            "get-process-terminal-missing",
            "/expect/absent/0",
            json!("/process"),
            "is present",
        ),
        (
            "logs-pty-bytes-split-across-chunks",
            "/expect/decoded/ptyHex",
            json!("00"),
            "stream",
        ),
        (
            "write-unavailable-is-not-retried",
            "/expect/error/code",
            json!("other"),
            "error is",
        ),
        (lost, "/expect/error/kind", json!("http"), "error is"),
        (
            "malformed-write-html-success-returns-text",
            "/http/text",
            json!("{}"),
            "outcome is",
        ),
    ] {
        let cases = corpus["cases"].as_array().unwrap();
        let mut case = cases
            .iter()
            .find(|case| case["name"] == name)
            .unwrap()
            .clone();
        assert!(replay(&transport, &case).await.is_ok());
        let target = case["calls"][0].pointer_mut(path).unwrap();
        assert_ne!(*target, wrong);
        *target = wrong;
        let found = replay(&transport, &case).await.unwrap_err();
        assert!(found.contains(difference), "{name} {path}: {found}");
    }
}

// ---- Input rules beyond the corpus ----

fn write_input() -> Value {
    json!({"generation": 1, "operationId": "write-1", "dataBase64": "bHMK"})
}

fn resize_input() -> Value {
    json!({"generation": 1, "operationId": "resize-1", "cols": 80, "rows": 24})
}

fn start_input() -> Value {
    json!({
        "requestId": "start-1", "generation": 1, "argv": ["bash"],
        "terminal": {"cols": 80, "rows": 24},
    })
}

async fn mutate(client: &Client, operation: &str, options: Option<&Value>) -> Result<Value, Error> {
    let processes = client.sandboxes("lab").processes(SANDBOX);
    match operation {
        "write" => {
            processes
                .write_terminal(PROCESS, &write_input(), options)
                .await
        }
        "resize" => {
            processes
                .resize_terminal(PROCESS, &resize_input(), options)
                .await
        }
        "start" => processes.start(&start_input(), options).await,
        other => panic!("unknown operation {other}"),
    }
}

#[tokio::test]
async fn sizes_and_generations_are_whole_numbers_in_range() {
    let mock = Mock::new(|_| Answer::Json(200, json!({}))).await;
    let transport = transport();
    let client = mock.client(&transport);
    let processes = client.sandboxes("lab").processes(SANDBOX);
    let parsed = |text: &str| serde_json::from_str::<Value>(text).unwrap();

    let bad = ["null", "true", "\"1\"", "[1]", "{}", "-1", "0", "1.5"];
    for (key, above) in [
        ("cols", "501"),
        ("rows", "301"),
        ("generation", "9007199254740992.0"),
    ] {
        for text in bad.into_iter().chain([above, "1e300"]) {
            let mut resize = resize_input();
            resize[key] = parsed(text);
            let mut errors = vec![processes.resize_terminal(PROCESS, &resize, None).await];
            if key == "generation" {
                let mut write = write_input();
                write[key] = parsed(text);
                errors.push(processes.write_terminal(PROCESS, &write, None).await);
            } else {
                let mut start = start_input();
                start["terminal"][key] = parsed(text);
                errors.push(processes.start(&start, None).await);
            }
            for error in errors {
                let error = error.unwrap_err();
                assert!(
                    error.is_not_sent() && error.to_string().contains(key),
                    "{error}"
                );
            }
        }
    }
    // IDs in the path, whole inputs and options are checked before dispatch too.
    for id in ["", "..", &PROCESS[1..], &PROCESS.to_uppercase()] {
        let error = processes.write_terminal(id, &write_input(), None).await;
        assert!(error.unwrap_err().is_not_sent());
        let error = processes.resize_terminal(id, &resize_input(), None).await;
        assert!(error.unwrap_err().is_not_sent());
    }
    for input in [Value::Null, json!([]), json!("x"), json!({})] {
        let error = processes.write_terminal(PROCESS, &input, None).await;
        assert!(error.unwrap_err().is_not_sent());
        let error = processes.resize_terminal(PROCESS, &input, None).await;
        assert!(error.unwrap_err().is_not_sent());
    }
    for options in [
        Value::Null,
        json!({"retry": 1}),
        json!({"transportTimeoutMs": 0}),
    ] {
        for operation in ["write", "resize", "start"] {
            let error = mutate(&client, operation, Some(&options)).await;
            assert!(error.unwrap_err().is_not_sent());
        }
    }
    assert_eq!(mock.count(), 0);

    // Whole numbers in float notation are sent as integers.
    let mut input = resize_input();
    input["cols"] = parsed("500.0");
    input["rows"] = parsed("3e2");
    processes
        .resize_terminal(PROCESS, &input, None)
        .await
        .unwrap();
    let sent = String::from_utf8(mock.seen()[0].body.clone()).unwrap();
    assert!(sent.contains("\"cols\":500,") && sent.contains("\"rows\":300"));
}

/// Every possible last digit, checked against decoding and encoding again.
#[tokio::test]
async fn only_canonical_base64_is_sent() {
    let mock = Mock::new(|_| Answer::Json(200, json!({}))).await;
    let transport = transport();
    let client = mock.client(&transport);
    let processes = client.sandboxes("lab").processes(SANDBOX);
    let mut sent = 0;
    for (head, padding, canonical) in [("bHM", "", 64), ("bH", "=", 16), ("b", "==", 4)] {
        let before = sent;
        for digit in ALPHABET {
            let data = format!("{head}{}{padding}", char::from(*digit));
            let mut input = write_input();
            input["dataBase64"] = json!(data);
            let result = processes.write_terminal(PROCESS, &input, None).await;
            if encode(&decode(&data)) == data {
                result.unwrap();
                sent += 1;
            } else {
                assert!(result.unwrap_err().is_not_sent(), "{data}");
            }
            assert_eq!(mock.count(), sent, "{data}");
        }
        assert_eq!(sent - before, canonical);
    }
    // The last one is well-shaped, but its last digit has unused bits set.
    for data in [
        "b===",
        "=",
        "==",
        "bHM\u{e9}",
        "🌊",
        "bHMK\0AAA",
        "bHMKbH==",
    ] {
        let mut input = write_input();
        input["dataBase64"] = json!(data);
        let error = processes.write_terminal(PROCESS, &input, None).await;
        assert!(error.unwrap_err().is_not_sent(), "{data:?}");
    }
    assert_eq!(mock.count(), sent);
}

// ---- Answers and lost requests ----

#[tokio::test]
async fn terminal_successes_must_be_json_objects() {
    let transport = transport();
    for operation in ["write", "resize"] {
        for body in ["", "<html>", "{\"process\":", "[]", "null", "1", "\"x\""] {
            let mock = Mock::script(vec![Answer::Text(200, body.to_owned())]).await;
            let error = mutate(&mock.client(&transport), operation, None).await;
            let wanted = Error::Response {
                status: 200,
                reason: ResponseFailure::InvalidJson,
            };
            assert_eq!(error, Err(wanted), "{operation} {body:?}");
            assert_eq!(mock.count(), 1);
        }
    }
}

#[tokio::test]
async fn a_timeout_or_dropped_future_sends_nothing_more() {
    let transport = transport();
    let options = json!({"transportTimeoutMs": 200});
    for operation in ["write", "resize", "start"] {
        let mock = Mock::script(vec![Answer::Hang, Answer::Hang]).await;
        let client = mock.client(&transport);
        let error = within(mutate(&client, operation, Some(&options))).await;
        assert_eq!(error, Err(Error::Timeout));
        within(mock.abandoned.notified()).await;
        assert_eq!(mock.count(), 1);
        within(mock.observed.notified()).await; // Use up the first signal.

        drop(mutate(&client, operation, None));
        assert_eq!(mock.count(), 1, "an unpolled future sends nothing");
        within(async {
            tokio::select! {
                result = mutate(&client, operation, None) => panic!("{result:?}"),
                () = mock.observed.notified() => {}
            }
        })
        .await;
        within(mock.abandoned.notified()).await;
        tokio::time::sleep(Duration::from_millis(20)).await;
        assert_eq!(mock.count(), 2, "no cancel or retry follows");
    }
}

async fn h2_frame(socket: &mut TcpStream, kind: u8, flags: u8, stream: u32, payload: &[u8]) {
    let length = (payload.len() as u32).to_be_bytes();
    let mut frame = vec![length[1], length[2], length[3], kind, flags];
    frame.extend_from_slice(&stream.to_be_bytes());
    frame.extend_from_slice(payload);
    let _ = socket.write_all(&frame).await;
}

/// Refuse the first request in a way that HTTP libraries consider safe to resend.
async fn h2_refuse_first(mut socket: TcpStream, goaway: bool, count: Arc<Mutex<usize>>) {
    let mut preface = [0; 24];
    if socket.read_exact(&mut preface).await.is_err() {
        return;
    }
    assert_eq!(&preface, b"PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n");
    h2_frame(&mut socket, 4, 0, 0, &[]).await;
    let mut head = [0; 9];
    while socket.read_exact(&mut head).await.is_ok() {
        let length = u32::from_be_bytes([0, head[0], head[1], head[2]]);
        let mut payload = vec![0; length as usize];
        if socket.read_exact(&mut payload).await.is_err() {
            return;
        }
        let stream = u32::from_be_bytes(head[5..].try_into().unwrap()) & 0x7fff_ffff;
        if head[3] == 4 && head[4] & 1 == 0 {
            h2_frame(&mut socket, 4, 1, 0, &[]).await;
        }
        if head[3] == 1 {
            let number = {
                let mut count = count.lock().unwrap();
                *count += 1;
                *count
            };
            if number > 1 {
                // A resend would succeed, and so be noticed twice.
                h2_frame(&mut socket, 1, 4, stream, &[0x88]).await;
                h2_frame(&mut socket, 0, 1, stream, b"{}").await;
            } else if goaway {
                h2_frame(&mut socket, 7, 0, 0, &[0; 8]).await;
                return;
            } else {
                h2_frame(&mut socket, 3, 0, stream, &7u32.to_be_bytes()).await;
            }
        }
    }
}

#[tokio::test]
async fn http2_refusal_never_resends_terminal_operations() {
    for goaway in [false, true] {
        for operation in ["write", "resize"] {
            let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let origin = format!("http://{}", listener.local_addr().unwrap());
            let count = Arc::new(Mutex::new(0));
            let shared = count.clone();
            let peer = tokio::spawn(async move {
                while let Ok((socket, _)) = listener.accept().await {
                    tokio::spawn(h2_refuse_first(socket, goaway, shared.clone()));
                }
            });
            let builder = ClientBuilder::new().no_proxy().http2_prior_knowledge();
            let pool = Transport::from_builder(builder).unwrap();
            let client = Client::new(&pool, &origin, TOKEN).unwrap();
            let options = json!({"transportTimeoutMs": 1500});
            let error = mutate(&client, operation, Some(&options)).await;
            let error = error.expect_err("a refused operation cannot succeed");
            assert!(!error.is_not_sent(), "the peer already saw {operation}");
            tokio::time::sleep(Duration::from_millis(50)).await;
            assert_eq!(*count.lock().unwrap(), 1, "{operation}, goaway={goaway}");
            peer.abort();
        }
    }
}

// Owning backend service/contract/nymph fixed PTY codes; arbitrary text stays hidden.
#[tokio::test]
async fn terminal_fixed_errors_preserve_code_status_and_one_attempt() {
    let codes = [
        (409, "sandbox_terminal_operation_conflict"),
        (409, "sandbox_terminal_operation_limit"),
        (409, "sandbox_terminal_input_unavailable"),
        (409, "sandbox_terminal_host_record_missing"),
        (409, "sandbox_terminal_refused"),
        (503, "sandbox_terminal_outcome_unknown"),
        (503, "sandbox_terminal_record_invalid"),
        (503, "sandbox_terminal_target_unavailable"),
        (409, "sandbox_process_not_terminal"),
        (409, "sandbox_process_not_running"),
        (409, "sandbox_process_changed"),
    ];
    let pool = transport();
    for operation in ["write", "resize"] {
        for (status, code) in codes {
            let mock = Mock::script(vec![Answer::Json(status, json!({"error": code}))]).await;
            assert_eq!(
                mutate(&mock.client(&pool), operation, None).await,
                Err(Error::Http {
                    status,
                    code: code.to_owned()
                })
            );
            assert_eq!(mock.count(), 1);
        }
        for code in [
            "sandbox_terminal_fixture-secret-7c1e",
            "sandbox_terminal_operation_conflict EXTRA",
            "fixture-secret-7c1e",
        ] {
            let mock = Mock::script(vec![Answer::Json(503, json!({"error": code}))]).await;
            assert_eq!(
                mutate(&mock.client(&pool), operation, None).await,
                Err(Error::Http {
                    status: 503,
                    code: "request_failed".to_owned()
                })
            );
            assert_eq!(mock.count(), 1);
        }
    }
}

// ---- README example ----

#[derive(Default)]
struct Screen {
    applied: BTreeMap<String, Value>,
    output: Vec<u8>,
}

/// A stand-in server whose only terminal program reads lines `check VALUE` and
/// answers `ok` for 42. It applies each operation ID once.
async fn example_server() -> Mock {
    let screen: Mutex<Screen> = Mutex::default();
    Mock::new(move |request| {
        let mut screen = screen.lock().unwrap();
        let path = request.target.split('?').next().unwrap();
        let process = json!({"id": PROCESS, "generation": 1, "state": "running"});
        if path.ends_with("/processes") {
            return Answer::Json(201, json!({"process": process, "created": true}));
        }
        if path.ends_with("/logs") {
            let chunks = json!([{"stream": "pty", "data": encode(&screen.output)}]);
            let output = json!({"status": "available", "chunks": chunks, "hasMore": false});
            return Answer::Json(200, json!({"process": process, "output": output}));
        }
        let input: Value = serde_json::from_slice(&request.body).unwrap();
        let id = input["operationId"].as_str().unwrap().to_owned();
        let known = screen.applied.insert(id.clone(), input.clone());
        if let Some(known) = known {
            assert_eq!(known, input, "one ID, one input");
        } else if path.ends_with("/terminal/write") {
            let line = decode(input["dataBase64"].as_str().unwrap());
            let answer: &[u8] = match line.as_slice() {
                b"check 42\n" => b"ok\r\n",
                _ => b"wanted 42\r\n",
            };
            screen.output.extend_from_slice(answer);
        }
        let operation = json!({"id": id, "status": "accepted"});
        Answer::Json(200, json!({"process": process, "operation": operation}))
    })
    .await
}

/// Type `check VALUE` and return everything that the terminal has shown.
async fn check(client: &Client, operation_id: &str, value: &str) -> Result<String, Error> {
    let processes = client.sandboxes("lab").processes(SANDBOX);
    let started = processes.start(&start_input(), None).await?;
    let id = started["process"]["id"].as_str().unwrap();
    let data = encode(format!("check {value}\n").as_bytes());
    let input = json!({"generation": 1, "operationId": operation_id, "dataBase64": data});
    processes.write_terminal(id, &input, None).await?;
    let logs = processes.logs(id, None, None).await?;
    let output = decode(logs["output"]["chunks"][0]["data"].as_str().unwrap());
    let output = String::from_utf8(output).unwrap();
    println!("check {value}: terminal shows {output:?}");
    Ok(output)
}

/// `SANDBOX_EXAMPLE_VALUE=41` makes this fail; `42` makes it pass.
#[tokio::test]
async fn example_terminal_fail_fix_repeat() {
    let mock = example_server().await;
    let transport = transport();
    let client = mock.client(&transport);
    if let Ok(value) = std::env::var("SANDBOX_EXAMPLE_VALUE") {
        let output = check(&client, "line-1", &value).await.unwrap();
        assert_eq!(output, "ok\r\n", "the check failed");
        return;
    }
    let failed = check(&client, "line-1", "41").await.unwrap();
    assert_eq!(failed, "wanted 42\r\n");
    let fixed = check(&client, "line-2", "42").await.unwrap();
    assert_eq!(fixed, "wanted 42\r\nok\r\n");
    // The same operation ID and input is not typed a second time.
    let repeated = check(&client, "line-2", "42").await.unwrap();
    assert_eq!(repeated, fixed);
}
