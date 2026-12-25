//! Public API tests use bounded loopback fixtures; Drop always shuts down and joins.
use dreamlake_sdk::{
    Client, ClientBuilder, Error, ResponseFailure, Transport, TransportFailure, Value, json,
};
use std::{
    error::Error as _,
    io::{Read, Write},
    net::{Shutdown, TcpListener, TcpStream},
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, Ordering},
    },
    thread::{self, JoinHandle},
    time::Duration,
};
use tokio::{sync::Notify, time::timeout};
const CORPUS: &str = include_str!("fixtures/sandbox-resource-list-v1.json");
const BOUND: Duration = Duration::from_secs(4);
#[derive(Clone)]
enum Reply {
    Body(u16, Vec<u8>),
    Lost,
    Partial,
    HeldHeaders,
    HeldBody,
}
struct Mock {
    url: String,
    seen: Arc<Mutex<Vec<Value>>>,
    stop: Arc<AtomicBool>,
    active: Arc<Mutex<Option<TcpStream>>>,
    observed: Arc<Notify>,
    closed: Arc<Notify>,
    task: Option<JoinHandle<Result<(), String>>>,
}
impl Mock {
    fn new(replies: Vec<Reply>) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        listener.set_nonblocking(true).unwrap();
        let url = format!("http://{}", listener.local_addr().unwrap());
        let seen = Arc::new(Mutex::new(vec![]));
        let stop = Arc::new(AtomicBool::new(false));
        let active = Arc::new(Mutex::new(None));
        let observed = Arc::new(Notify::new());
        let closed = Arc::new(Notify::new());
        let (s, q, a, o, c) = (
            seen.clone(),
            stop.clone(),
            active.clone(),
            observed.clone(),
            closed.clone(),
        );
        let task = thread::spawn(move || {
            let started = std::time::Instant::now();
            let mut index = 0;
            while !q.load(Ordering::SeqCst) {
                if started.elapsed() > Duration::from_secs(10) {
                    return Err("fixture lifetime exceeded".into());
                }
                match listener.accept() {
                    Ok((socket, _)) => {
                        socket
                            .set_read_timeout(Some(Duration::from_millis(20)))
                            .map_err(|_| "read timeout")?;
                        socket
                            .set_write_timeout(Some(Duration::from_secs(2)))
                            .map_err(|_| "write timeout")?;
                        *a.lock().unwrap() = Some(socket.try_clone().map_err(|_| "clone")?);
                        let reply = replies
                            .get(index)
                            .cloned()
                            .ok_or("unexpected extra request")?;
                        index += 1;
                        let result = serve(socket, reply, &s, &q, &o, &c);
                        *a.lock().unwrap() = None;
                        if !q.load(Ordering::SeqCst) {
                            result?;
                        }
                    }
                    Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => {
                        thread::sleep(Duration::from_millis(1))
                    }
                    Err(_) => return Err("accept".into()),
                }
            }
            Ok(())
        });
        Self {
            url,
            seen,
            stop,
            active,
            observed,
            closed,
            task: Some(task),
        }
    }
    fn client(&self) -> Client {
        let transport = Transport::from_builder(ClientBuilder::new().no_proxy()).unwrap();
        Client::new(&transport, &self.url, "generated-token").unwrap()
    }
    fn requests(&self) -> Vec<Value> {
        self.seen.lock().unwrap().clone()
    }
    fn shutdown_join(&mut self) -> Result<(), String> {
        self.stop.store(true, Ordering::SeqCst);
        if let Some(socket) = self.active.lock().unwrap().as_ref() {
            let _ = socket.shutdown(Shutdown::Both);
        }
        self.task.take().map_or(Ok(()), |t| {
            t.join().map_err(|_| "fixture thread panic".to_string())?
        })
    }
    fn close(mut self) {
        self.shutdown_join().unwrap();
    }
}
impl Drop for Mock {
    fn drop(&mut self) {
        let r = self.shutdown_join();
        if !thread::panicking() {
            r.unwrap();
        }
    }
}
fn read_chunk(
    socket: &mut TcpStream,
    buf: &mut [u8],
    stop: &AtomicBool,
    started: std::time::Instant,
) -> Result<usize, String> {
    loop {
        if stop.load(Ordering::SeqCst) {
            return Ok(0);
        }
        if started.elapsed() > BOUND {
            return Err("fixture exchange deadline".into());
        }
        match socket.read(buf) {
            Ok(n) => return Ok(n),
            Err(e)
                if matches!(
                    e.kind(),
                    std::io::ErrorKind::WouldBlock | std::io::ErrorKind::TimedOut
                ) => {}
            Err(_) => return Ok(0),
        }
    }
}
fn serve(
    mut socket: TcpStream,
    reply: Reply,
    seen: &Mutex<Vec<Value>>,
    stop: &AtomicBool,
    observed: &Notify,
    closed: &Notify,
) -> Result<(), String> {
    let started = std::time::Instant::now();
    let mut bytes = vec![];
    let mut buf = [0; 2048];
    let end = loop {
        let n = read_chunk(&mut socket, &mut buf, stop, started)?;
        if n == 0 {
            return Ok(());
        }
        bytes.extend_from_slice(&buf[..n]);
        if bytes.len() > 16384 {
            return Err("header bound".into());
        }
        if let Some(at) = bytes.windows(4).position(|x| x == b"\r\n\r\n") {
            break at + 4;
        }
    };
    let header = std::str::from_utf8(&bytes[..end])
        .map_err(|_| "header utf8")?
        .to_owned();
    let length: usize = header
        .lines()
        .find_map(|l| {
            let (k, v) = l.split_once(':')?;
            k.eq_ignore_ascii_case("content-length")
                .then(|| v.trim().parse::<usize>().ok())
                .flatten()
        })
        .ok_or("length")?;
    if length > 8192 {
        return Err("body bound".into());
    }
    while bytes.len() < end + length {
        let n = read_chunk(&mut socket, &mut buf, stop, started)?;
        if n == 0 {
            return Ok(());
        }
        bytes.extend_from_slice(&buf[..n]);
    }
    if bytes.len() != end + length {
        return Err("unexpected pipelined bytes".into());
    }
    let first: Vec<_> = header
        .lines()
        .next()
        .ok_or("first line")?
        .split_whitespace()
        .collect();
    if first.len() != 3 {
        return Err("request line".into());
    }
    if !header
        .lines()
        .any(|l| l.eq_ignore_ascii_case("authorization: Bearer generated-token"))
    {
        return Err("authorization".into());
    }
    let body: Value = serde_json::from_slice(&bytes[end..]).map_err(|_| "JSON")?;
    seen.lock()
        .unwrap()
        .push(json!({"method":first[0],"path":first[1],"body":body,"bodyUtf8Bytes":length}));
    match reply {
        Reply::Body(status, body) => {
            observed.notify_one();
            let redirect = if status == 302 {
                "Location: /never\r\n"
            } else {
                ""
            };
            let h = format!(
                "HTTP/1.1 {status} Fixture\r\nContent-Type: application/json\r\nContent-Length: {}\r\n{redirect}Connection: close\r\n\r\n",
                body.len()
            );
            socket
                .write_all(h.as_bytes())
                .and_then(|()| socket.write_all(&body))
                .map_err(|_| "body write".to_string())?;
        }
        Reply::Lost => {
            observed.notify_one();
        }
        Reply::Partial => {
            socket.write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 999\r\nConnection: close\r\n\r\n{\"directory\":").map_err(|_|"partial write")?;
            observed.notify_one();
        }
        held => {
            if matches!(held, Reply::HeldBody) {
                socket.write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 999\r\nConnection: close\r\n\r\n{\"directory\":").map_err(|_|"held write")?;
            }
            observed.notify_one();
            while read_chunk(&mut socket, &mut buf, stop, started)? > 0 {}
            closed.notify_one();
        }
    }
    Ok(())
}
async fn join_client(
    mut task: tokio::task::JoinHandle<Result<Value, Error>>,
) -> Result<Result<Value, Error>, tokio::task::JoinError> {
    match timeout(BOUND, &mut task).await {
        Ok(result) => result,
        Err(_) => {
            task.abort();
            let _joined = task.await;
            panic!("client deadline exceeded; cancellation joined");
        }
    }
}
fn corpus() -> Value {
    serde_json::from_str(CORPUS).unwrap()
}
fn case(c: &Value, name: &str) -> Value {
    c["cases"]
        .as_array()
        .unwrap()
        .iter()
        .find(|x| x["name"] == name)
        .unwrap()
        .clone()
}
fn reply(v: Value) -> Reply {
    Reply::Body(200, v.to_string().into_bytes())
}
fn initial() -> Value {
    json!({"version":1,"generation":1,"path":"","cursor":null})
}
#[tokio::test]
async fn public_list_method_refuses_before_http() {
    let m = Mock::new(vec![]);
    let error = m
        .client()
        .sandboxes("fixture")
        .list_resources("bad", &initial(), None)
        .await
        .unwrap_err();
    assert!(error.is_not_sent());
    assert!(m.requests().is_empty());
    m.close();
}
#[tokio::test]
async fn portable_208_cases_through_public_http() {
    let c = corpus();
    let cases = c["cases"].as_array().unwrap();
    assert_eq!(cases.len(), 208);
    let mut posts = 0;
    let mut lexical = 0;
    for test in cases {
        let name = test["name"].as_str().unwrap();
        let expected = &test["expect"];
        let m = Mock::new(vec![Reply::Body(
            test["reply"]["status"].as_u64().unwrap_or(200) as u16,
            test["reply"]["json"].to_string().into_bytes(),
        )]);
        let input = if let Some(raw) = test["inputJson"].as_str() {
            lexical += 1;
            serde_json::from_str(raw).unwrap()
        } else {
            test["input"].clone()
        };
        let result = m
            .client()
            .sandboxes(c["namespace"].as_str().unwrap())
            .list_resources(test["sandboxId"].as_str().unwrap(), &input, None)
            .await;
        let seen = m.requests();
        m.close(); // every fixture joins before expectation assertions
        match expected["outcome"].as_str().unwrap() {
            "success" => assert_eq!(result.unwrap(), expected["result"], "{name}"),
            "not_sent" => assert!(result.unwrap_err().is_not_sent(), "{name}"),
            "http_error" => {
                let e = result.unwrap_err();
                assert!(e.source().is_none());
                assert_eq!(
                    e,
                    Error::Http {
                        status: expected["error"]["status"].as_u64().unwrap() as u16,
                        code: expected["error"]["codeByLanguage"]["rust"]
                            .as_str()
                            .unwrap()
                            .into()
                    },
                    "{name}"
                );
            }
            _ => panic!("unexpected outcome"),
        }
        assert_eq!(
            seen.len() as u64,
            expected["requestCount"].as_u64().unwrap(),
            "{name}"
        );
        if let Some(s) = seen.first() {
            assert_eq!(s["method"], expected["request"]["method"], "{name}");
            assert_eq!(s["path"], expected["request"]["path"], "{name}");
            assert_eq!(s["body"], expected["request"]["body"], "{name}");
            assert_eq!(
                s["bodyUtf8Bytes"], expected["compactBodyUtf8Bytes"],
                "{name}"
            );
            posts += 1;
        }
        println!(
            "TRACE {}",
            json!({"case":name,"requests":seen,"outcome":expected["outcome"]})
        );
    }
    assert_eq!(posts, 61);
    assert_eq!(lexical, 6);
    println!(
        "208 cases:147 zero HTTP,61 POSTs; six numeric lexical cases accepted; all fixtures joined"
    );
}
#[tokio::test]
async fn explicit_pages_stale_refusal_and_fresh_restart() {
    let c = corpus();
    for pair in [
        ["two-page-first", "two-page-second"],
        ["list1-quote-first", "list1-quote-continuation"],
    ] {
        let a = case(&c, pair[0]);
        let b = case(&c, pair[1]);
        let m = Mock::new(vec![
            reply(a["reply"]["json"].clone()),
            reply(b["reply"]["json"].clone()),
            Reply::Body(
                409,
                br#"{"error":"sandbox_resource_directory_changed"}"#.to_vec(),
            ),
            reply(a["reply"]["json"].clone()),
        ]);
        let client = m.client();
        let family = client.sandboxes(c["namespace"].as_str().unwrap());
        let id = c["sandboxId"].as_str().unwrap();
        let mut input = a["input"].clone();
        let first = family.list_resources(id, &input, None).await.unwrap();
        assert_eq!(m.requests().len(), 1);
        assert_eq!(first["entries"].as_array().unwrap().len(), 200);
        input["cursor"] = first["nextCursor"].clone();
        let second = family.list_resources(id, &input, None).await.unwrap();
        assert_eq!(m.requests().len(), 2);
        assert_eq!(second["entries"].as_array().unwrap().len(), 1);
        assert!(second["nextCursor"].is_null());
        let err = family.list_resources(id, &input, None).await.unwrap_err();
        assert_eq!(
            err,
            Error::Http {
                status: 409,
                code: "sandbox_resource_directory_changed".into()
            }
        );
        assert_eq!(m.requests().len(), 3);
        input["cursor"] = Value::Null;
        family.list_resources(id, &input, None).await.unwrap();
        let seen = m.requests();
        m.close();
        assert_eq!(seen.len(), 4);
        assert_eq!(seen[1]["body"], b["expect"]["request"]["body"]);
        assert_eq!(seen[2]["body"], seen[1]["body"]);
        assert_eq!(seen[3]["body"], seen[0]["body"]);
    }
}
#[tokio::test]
async fn native_deadlines_and_future_drop_join_without_repeat() {
    let c = corpus();
    let transport = Transport::from_builder(ClientBuilder::new().no_proxy()).unwrap();
    for mode in [
        "deadline-headers",
        "deadline-body",
        "drop-headers",
        "drop-body",
        "abandon-fixture",
    ] {
        let held = if mode.ends_with("headers") {
            Reply::HeldHeaders
        } else {
            Reply::HeldBody
        };
        let m = Mock::new(vec![held]);
        let client = Client::new(&transport, &m.url, "generated-token").unwrap();
        let id = c["sandboxId"].as_str().unwrap().to_owned();
        let deadline = mode.starts_with("deadline");
        let task = tokio::spawn(async move {
            let options = json!({"transportTimeoutMs":80});
            client
                .sandboxes("fortyfive")
                .list_resources(
                    &id,
                    &initial(),
                    if deadline { Some(&options) } else { None },
                )
                .await
        });
        if timeout(BOUND, m.observed.notified()).await.is_err() {
            task.abort();
            let _ = task.await;
            m.close();
            panic!("held request not observed; task joined");
        }
        if deadline {
            assert_eq!(
                join_client(task).await.unwrap().unwrap_err(),
                Error::Timeout
            );
        } else {
            task.abort();
            assert!(join_client(task).await.unwrap_err().is_cancelled());
        }
        timeout(BOUND, m.closed.notified()).await.unwrap();
        assert_eq!(m.requests().len(), 1);
        if mode == "abandon-fixture" {
            drop(m);
        } else {
            m.close();
        }
        let next = Mock::new(vec![reply(json!({"pool":"still usable"}))]);
        let client = Client::new(&transport, &next.url, "generated-token").unwrap();
        assert_eq!(
            client
                .sandboxes("fortyfive")
                .list_resources(c["sandboxId"].as_str().unwrap(), &initial(), None)
                .await
                .unwrap(),
            json!({"pool":"still usable"})
        );
        next.close();
    }
}
#[tokio::test]
async fn unpolled_and_completed_borrows_preserve_input() {
    let c = corpus();
    let m = Mock::new(vec![reply(json!({}))]);
    let client = m.client();
    let f = client.sandboxes("fortyfive");
    let mut value = initial();
    drop(f.list_resources(c["sandboxId"].as_str().unwrap(), &value, None));
    assert!(m.requests().is_empty());
    value["path"] = json!("after-unpolled-drop");
    let before = value.clone();
    f.list_resources(c["sandboxId"].as_str().unwrap(), &value, None)
        .await
        .unwrap();
    assert_eq!(value, before);
    let seen = m.requests();
    m.close();
    assert_eq!(seen[0]["body"], before);
    // Rust's shared borrow prohibits mutation while the future is live; no unsafe workaround.
}
#[tokio::test]
async fn native_options_keys_and_unrepresentable_numbers_refuse() {
    let c = corpus();
    let m = Mock::new(vec![]);
    let client = m.client();
    let family = client.sandboxes("fortyfive");
    let id = c["sandboxId"].as_str().unwrap();
    for options in [
        json!({"transportTimeoutMs":0}),
        json!({"transportTimeoutMs":-1}),
        json!({"transportTimeoutMs":2147483648u64}),
        json!([]),
        Value::Null,
    ] {
        assert!(
            family
                .list_resources(id, &initial(), Some(&options))
                .await
                .unwrap_err()
                .is_not_sent()
        );
    }
    for ns in ["", ".", ".."] {
        assert!(
            client
                .sandboxes(ns)
                .list_resources(id, &initial(), None)
                .await
                .unwrap_err()
                .is_not_sent()
        );
    }
    let mut cursor_input = case(&c, "continuation-exact")["input"].clone();
    cursor_input["cursor"]["hostCursor"] = json!(":".repeat(100_000));
    assert!(
        family
            .list_resources(id, &cursor_input, None)
            .await
            .unwrap_err()
            .is_not_sent()
    );
    let mut value = initial();
    value["fixture_secret"] = json!("not echoed");
    let e = family.list_resources(id, &value, None).await.unwrap_err();
    assert!(e.is_not_sent());
    assert!(!format!("{e:?} {e}").contains("fixture_secret"));
    for raw in [
        r#"{"version":1,"generation":NaN,"path":"","cursor":null}"#,
        r#"{"version":1,"generation":1,"path":"\ud800","cursor":null}"#,
    ] {
        assert!(serde_json::from_str::<Value>(raw).is_err());
    }
    assert!(serde_json::Number::from_f64(f64::INFINITY).is_none());
    assert!(serde_json::Number::from_f64(f64::NAN).is_none());
    assert!(m.requests().is_empty());
    m.close();
}
#[tokio::test]
async fn response_dialects_loss_and_redaction_remain_native() {
    let c = corpus();
    for mode in [
        "missing",
        "future",
        "null",
        "array",
        "malformed",
        "lost",
        "partial",
        "redirect",
        "safe-error",
    ] {
        let response = match mode {
            "missing" => reply(json!({})),
            "future" => reply(json!({"entries":"native-permissive","extra":1})),
            "null" => Reply::Body(200, b"null".to_vec()),
            "array" => Reply::Body(200, b"[]".to_vec()),
            "malformed" => Reply::Body(200, b"secret-generated".to_vec()),
            "lost" => Reply::Lost,
            "partial" => Reply::Partial,
            "redirect" => Reply::Body(302, vec![]),
            _ => Reply::Body(
                409,
                br#"{"error":"secret-generated","message":"secret-generated"}"#.to_vec(),
            ),
        };
        let m = Mock::new(vec![response]);
        let result = m
            .client()
            .sandboxes("fortyfive")
            .list_resources(c["sandboxId"].as_str().unwrap(), &initial(), None)
            .await;
        let requests = m.requests();
        m.close();
        assert_eq!(requests.len(), 1);
        match mode {
            "missing" => assert_eq!(result.unwrap(), json!({})),
            "future" => assert_eq!(
                result.unwrap(),
                json!({"entries":"native-permissive","extra":1})
            ),
            _ => {
                let e = result.unwrap_err();
                assert!(e.source().is_none());
                assert!(!format!("{e:?} {e}").contains("secret-generated"));
                let expected = match mode {
                    "lost" | "partial" => Error::Transport(TransportFailure::Exchange),
                    "redirect" => Error::Transport(TransportFailure::Redirect),
                    "safe-error" => Error::Http {
                        status: 409,
                        code: "request_failed".into(),
                    },
                    _ => Error::Response {
                        status: 200,
                        reason: ResponseFailure::InvalidJson,
                    },
                };
                assert_eq!(e, expected, "{mode}");
            }
        }
    }
}

#[tokio::test]
async fn fixture_abandonment_closes_held_exchange_before_client_join() {
    let c = corpus();
    let m = Mock::new(vec![Reply::HeldBody]);
    let client = m.client();
    let id = c["sandboxId"].as_str().unwrap().to_owned();
    let task = tokio::spawn(async move {
        client
            .sandboxes("fortyfive")
            .list_resources(&id, &initial(), None)
            .await
    });
    if timeout(BOUND, m.observed.notified()).await.is_err() {
        task.abort();
        let _ = task.await;
        m.close();
        panic!("request not observed");
    }
    let count = m.requests().len();
    m.close(); // closes the held socket and joins the server before the client's normal return
    assert_eq!(
        join_client(task).await.unwrap().unwrap_err(),
        Error::Transport(TransportFailure::Exchange)
    );
    assert_eq!(count, 1);
}
#[tokio::test]
async fn intrinsic_client_timeout_stays_native() {
    let c = corpus();
    let m = Mock::new(vec![Reply::HeldBody]);
    let transport = Transport::from_builder(
        ClientBuilder::new()
            .no_proxy()
            .timeout(Duration::from_millis(80)),
    )
    .unwrap();
    let client = Client::new(&transport, &m.url, "generated-token").unwrap();
    let error = client
        .sandboxes("fortyfive")
        .list_resources(
            c["sandboxId"].as_str().unwrap(),
            &initial(),
            Some(&json!({"transportTimeoutMs":1000})),
        )
        .await
        .unwrap_err();
    timeout(BOUND, m.closed.notified()).await.unwrap();
    let count = m.requests().len();
    m.close();
    assert_eq!(error, Error::Timeout);
    assert_eq!(count, 1);
}
#[tokio::test]
async fn listing_needs_fresh_reference_and_preserves_distinct_ranges() {
    let c: Value =
        serde_json::from_str(include_str!("fixtures/sandbox-resources-v1.json")).unwrap();
    let reference = &c["reference"];
    let id = c["sandboxId"].as_str().unwrap();
    let m = Mock::new(vec![
        reply(
            json!({"directory":{"version":1,"sandboxId":id,"generation":1,"path":"","rootId":reference["rootId"],"rootRevision":reference["rootRevision"]},"entries":[{"name":"a.txt","kind":"file","size":10,"modifiedAtMs":null}],"nextCursor":null}),
        ),
        reply(json!({"reference":reference})),
        reply(json!({"reference":reference,"offset":0,"length":1,"bytesBase64":"YQ=="})),
        reply(json!({"reference":reference,"offset":1,"length":1,"bytesBase64":"Yg=="})),
    ]);
    let client = m.client();
    let family = client.sandboxes("fortyfive");
    let page = family.list_resources(id, &initial(), None).await.unwrap();
    let meta = family
        .read_resource(
            id,
            &json!({"kind":"reference","generation":1,"path":page["entries"][0]["name"]}),
            None,
        )
        .await
        .unwrap();
    for (offset, expected) in ["YQ==", "Yg=="].iter().enumerate() {
        let value = family
            .read_resource(
                id,
                &json!({"kind":"read","reference":meta["reference"],"offset":offset,"length":1}),
                None,
            )
            .await
            .unwrap();
        assert_eq!(value["offset"], offset);
        assert_eq!(value["bytesBase64"], *expected);
    }
    let seen = m.requests();
    m.close();
    assert_eq!(seen.len(), 4);
    assert!(
        seen[0]["path"]
            .as_str()
            .unwrap()
            .ends_with("/resources/list")
    );
    assert_eq!(seen[1]["body"]["kind"], "reference");
    for offset in 0..2 {
        assert_eq!(seen[offset + 2]["body"]["offset"], offset);
        assert_eq!(seen[offset + 2]["body"]["reference"], *reference);
        assert!(
            seen[offset + 2]["path"]
                .as_str()
                .unwrap()
                .ends_with("/resources/read")
        );
    }
}
