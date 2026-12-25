//! Public run over generated loopback HTTP. No host/provider operation is made.
//! Native future drops yield no value; three corpus cancellation cases project
//! to that Rust behavior rather than inventing a cancellation error/result.
use dreamlake_sdk::{
    Client, ClientBuilder, RunError, RunFailureKind, RunPhase, RunReason, RunResult, Transport,
    Value, json,
};
use std::{
    collections::VecDeque,
    sync::{Arc, Mutex},
    time::Duration,
};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::{TcpListener, TcpStream},
    sync::{Notify, oneshot},
    task::JoinHandle,
    time::{Instant, timeout},
};
const CORPUS: &str = include_str!("fixtures/sandbox-run-v1.json");
const S: &str = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";
const P: &str = "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb";
const LONG: Duration = Duration::from_secs(5);

struct Mock {
    url: String,
    seen: Arc<Mutex<Vec<Value>>>,
    held: Arc<Notify>,
    closed: Arc<Notify>,
    stop: oneshot::Sender<()>,
    task: JoinHandle<()>,
}
impl Mock {
    async fn new(steps: Vec<Value>) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}", listener.local_addr().unwrap());
        let seen = Arc::new(Mutex::new(vec![]));
        let held = Arc::new(Notify::new());
        let closed = Arc::new(Notify::new());
        let (stop, mut halt) = oneshot::channel();
        let (records, held2, closed2) = (seen.clone(), held.clone(), closed.clone());
        let task = tokio::spawn(async move {
            let mut steps = VecDeque::from(steps);
            loop {
                let (mut socket, _) =
                    tokio::select! {_=&mut halt=>break, got=listener.accept()=>got.unwrap()};
                let exchange = async {
                    let request = receive(&mut socket).await;
                    records.lock().unwrap().push(request);
                    let step = steps.pop_front().unwrap_or_else(
                        || json!({"mode":"json","status":500,"body":{"error":"unexpected"}}),
                    );
                    match step["mode"].as_str().unwrap() {
                        "json" | "text" => {
                            let body = if step["mode"] == "json" {
                                step["body"].to_string()
                            } else {
                                step["body"].as_str().unwrap().to_owned()
                            };
                            let data = format!(
                                "HTTP/1.1 {} OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                                step["status"],
                                body.len(),
                                body
                            );
                            socket.write_all(data.as_bytes()).await.unwrap();
                        }
                        "lost" => {}
                        "lost_body" => {
                            socket.write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 1000\r\nConnection: close\r\n\r\n{\"process\":").await.unwrap();
                        }
                        "abort" | "hold" => {
                            socket.write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 1000\r\nConnection: close\r\n\r\n{\"process\":").await.unwrap();
                            held2.notify_one();
                            let mut data = [0; 64];
                            while matches!(socket.read(&mut data).await,Ok(n) if n>0) {}
                            closed2.notify_one();
                        }
                        _ => panic!("invalid fixture mode"),
                    }
                };
                tokio::select! {_=&mut halt=>break, result=timeout(LONG,exchange)=>result.expect("fixture timeout")}
            }
        });
        Self {
            url,
            seen,
            held,
            closed,
            stop,
            task,
        }
    }
    fn client(&self) -> Client {
        self.with_builder(ClientBuilder::new())
    }
    fn with_builder(&self, b: ClientBuilder) -> Client {
        Client::new(
            &Transport::from_builder(b.no_proxy()).unwrap(),
            &self.url,
            "generated-only",
        )
        .unwrap()
    }
    async fn close(self) -> Vec<Value> {
        let _ = self.stop.send(());
        let joined = timeout(LONG, self.task).await;
        let seen = self.seen.lock().unwrap().clone();
        joined.unwrap().unwrap();
        seen
    }
}
async fn receive(socket: &mut TcpStream) -> Value {
    let mut data = vec![];
    let end = loop {
        if let Some(i) = data.windows(4).position(|s| s == b"\r\n\r\n") {
            break i + 4;
        }
        assert!(data.len() < 8192);
        assert!(socket.read_buf(&mut data).await.unwrap() > 0);
    };
    let head = std::str::from_utf8(&data[..end]).unwrap();
    let mut lines = head.trim_end().split("\r\n");
    let first = lines.next().unwrap().split(' ').collect::<Vec<_>>();
    let (method, path) = (first[0].to_owned(), first[1].to_owned());
    let length = lines
        .find_map(|s| {
            s.split_once(':')
                .filter(|(k, _)| k.eq_ignore_ascii_case("content-length"))
                .map(|(_, v)| v.trim().parse::<usize>().unwrap())
        })
        .unwrap_or(0);
    assert!(length <= 60000);
    while data.len() < end + length {
        assert!(socket.read_buf(&mut data).await.unwrap() > 0);
    }
    let body = if length == 0 {
        Value::Null
    } else {
        serde_json::from_slice(&data[end..end + length]).unwrap()
    };
    json!({"method":method,"path":path,"body":body})
}
fn outcome(result: Result<RunResult, RunError>) -> Value {
    match result {
        Ok(value) => json!({"kind":"return","value":value}),
        Err(RunError::NotSent) => json!({"kind":"not_sent"}),
        Err(RunError::Failed {
            phase,
            kind,
            status,
            progress,
        }) => {
            let mut v = json!({"kind":"error","phase":phase,"failure":kind,"progress":progress});
            if let Some(s) = status {
                v["status"] = json!(s)
            };
            v
        }
        Err(_) => panic!("unexpected future error variant"),
    }
}
fn input() -> Value {
    json!({"requestId":"local-run","generation":1,"argv":["literal","$(no-shell)"],"env":{"SECRET":"NEVER_RETAIN"}})
}
fn limits(total: u64) -> Value {
    json!({"totalTimeoutMs":total,"maxPages":4,"maxOutputBytes":1024})
}
fn process(state: &str) -> Value {
    json!({"id":P,"sandboxId":S,"generation":1,"state":state,"exitCode":null,"signal":null,"leaderTerminationConfirmed":false,"descendantsMayRemain":true,"private":"NEVER_RETAIN"})
}
fn ack() -> Value {
    json!({"mode":"json","status":200,"body":{"process":process("running"),"created":true}})
}
fn page(state: &str, more: bool, cursor: &str) -> Value {
    json!({"mode":"json","status":200,"body":{"process":process(state),"output":{"status":"available","encoding":"base64","chunks":[{"stream":"stdout","data":"YQ=="}],"nextCursor":cursor,"hasMore":more,"truncated":false}}})
}

#[tokio::test]
async fn portable_corpus() {
    let corpus: Value = serde_json::from_str(CORPUS).unwrap();
    assert_eq!(corpus["cases"].as_array().unwrap().len(), 64);
    let mut traces = vec![];
    for f in corpus["cases"].as_array().unwrap() {
        let mock = Mock::new(f["steps"].as_array().unwrap().clone()).await;
        let client = mock.client();
        let boxes = client.sandboxes(corpus["namespace"].as_str().unwrap());
        let processes = boxes.processes(corpus["sandboxId"].as_str().unwrap());
        let mut call = Box::pin(processes.run(&f["input"], &f["limits"], None));
        let result = match f["cancel"].as_str().unwrap() {
            "before" => json!({"kind":"dropped"}),
            "server" => {
                tokio::select! {biased; result=&mut call=>outcome(result),_ = mock.held.notified()=>json!({"kind":"dropped"}),_ =tokio::time::sleep(LONG)=>json!({"kind":"watchdog"})}
            }
            "never" => match timeout(LONG, &mut call).await {
                Ok(r) => outcome(r),
                Err(_) => json!({"kind":"watchdog"}),
            },
            _ => panic!("unknown cancel policy"),
        };
        drop(call);
        let peer_closed = if f["cancel"] == "server" {
            timeout(LONG, mock.closed.notified()).await.is_ok()
        } else {
            true
        };
        let requests = mock.close().await;
        let expected = if f["cancel"] == "never" {
            f["expect"]["outcome"].clone()
        } else {
            json!({"kind":"dropped"})
        };
        assert!(peer_closed, "{} peer closure", f["name"]);
        assert_eq!(result, expected, "{} outcome", f["name"]);
        assert_eq!(
            json!(requests),
            f["expect"]["requests"],
            "{} requests",
            f["name"]
        );
        assert!(!result.to_string().contains("NEVER_RETAIN"));
        traces.push(json!({"case":f["name"],"requests":requests,"outcome":result,"joined":true,"nativeDropProjection":f["cancel"]!="never"}));
        println!("run case PASS {}", f["name"]);
    }
    assert_eq!(
        traces
            .iter()
            .map(|t| t["requests"].as_array().unwrap().len())
            .sum::<usize>(),
        84
    );
    if let Ok(path) = std::env::var("DREAMLAKE_RUN_TRACE") {
        std::fs::write(path, serde_json::to_vec_pretty(&traces).unwrap()).unwrap();
    }
}

async fn provenance(phase: &str, kind: &str, paused: bool) {
    let mut steps = vec![];
    if phase == "logs" {
        steps.push(ack());
    }
    steps.push(json!({"mode":"hold"}));
    let mock = Mock::new(steps).await;
    let builder = if kind == "intrinsic" {
        ClientBuilder::new().timeout(Duration::from_millis(20))
    } else {
        ClientBuilder::new()
    };
    let client = mock.with_builder(builder);
    let boxes = client.sandboxes("fixture");
    let processes = boxes.processes(S);
    let value = input();
    let bound = limits(100);
    let options = json!({"transportTimeoutMs":20});
    let mut call = Box::pin(processes.run(&value, &bound, (kind == "request").then_some(&options)));
    let reached = tokio::select! {biased;r=&mut call=>Some(r),_=mock.held.notified()=>None,_=tokio::time::sleep(LONG)=>Some(Err(RunError::NotSent))};
    if paused {
        tokio::time::sleep(Duration::from_millis(150)).await;
    }
    let result = if let Some(r) = reached {
        Some(r)
    } else {
        timeout(LONG, &mut call).await.ok()
    };
    drop(call);
    let peer_closed = timeout(LONG, mock.closed.notified()).await.is_ok();
    let seen = mock.close().await;
    assert!(peer_closed);
    assert_eq!(seen.len(), if phase == "start" { 1 } else { 2 });
    let result = result.expect("watchdog");
    if kind == "own" && phase == "logs" {
        let v = result.unwrap();
        assert_eq!(v.reason, RunReason::Deadline);
        assert!(v.progress.process.is_some());
    } else {
        let e = result.unwrap_err();
        let RunError::Failed {
            phase: actual,
            kind: failure,
            progress,
            ..
        } = &e
        else {
            panic!("unexpected preflight")
        };
        assert_eq!(*failure, RunFailureKind::Timeout);
        assert_eq!(
            *actual,
            if phase == "start" {
                RunPhase::Start
            } else {
                RunPhase::Logs
            }
        );
        assert_eq!(progress.process.is_some(), phase == "logs");
        assert!(std::error::Error::source(&e).is_none());
    }
    println!("provenance PASS phase={phase} kind={kind} paused={paused}; peer/server joined");
}
#[tokio::test]
async fn native_timeout_provenance() {
    for phase in ["start", "logs"] {
        for kind in ["own", "request", "intrinsic"] {
            for paused in [false, true] {
                provenance(phase, kind, paused).await;
            }
        }
    }
}

#[tokio::test]
async fn unpolled_drop_and_snapshot_at_first_poll() {
    let mock = Mock::new(vec![ack(), page("exited", false, "done")]).await;
    let client = mock.client();
    let boxes = client.sandboxes("fixture");
    let p = boxes.processes(S);
    let mut v = input();
    let bound = limits(1000);
    drop(p.run(&v, &bound, None)); // no execution or snapshot yet
    v["argv"][0] = json!("before-first-poll");
    let result = p.run(&v, &bound, None).await;
    let seen = mock.close().await;
    let result = result.unwrap();
    assert_eq!(seen.len(), 2);
    assert_eq!(seen[0]["body"], v);
    assert_eq!(result.reason, RunReason::Terminal);
    assert!(
        !serde_json::to_string(&result)
            .unwrap()
            .contains("NEVER_RETAIN")
    );
    // Borrowing prevents safe mutation during an in-flight future. No interior
    // mutation escape or unsafe aliasing is used to manufacture a snapshot test.
}

#[tokio::test]
async fn dropped_logs_future_keeps_transport_usable_and_never_cancels() {
    let mock = Mock::new(vec![
        ack(),
        json!({"mode":"hold"}),
        json!({"mode":"json","status":200,"body":{"alive":true}}),
    ])
    .await;
    let client = mock.client();
    let boxes = client.sandboxes("fixture");
    let p = boxes.processes(S);
    let v = input();
    let bound = limits(1000);
    let mut call = Box::pin(p.run(&v, &bound, None));
    let held = tokio::select! {r=&mut call=>{let _=r;false},_=mock.held.notified()=>true,_=tokio::time::sleep(LONG)=>false};
    drop(call);
    let closed = timeout(LONG, mock.closed.notified()).await.is_ok();
    let ordinary = timeout(LONG, p.get(P, None)).await;
    let seen = mock.close().await;
    assert!(held && closed);
    assert_eq!(ordinary.unwrap().unwrap(), json!({"alive":true}));
    assert_eq!(seen.len(), 3);
    assert_eq!(seen[0]["method"], "POST");
    assert_eq!(seen[1]["method"], "GET");
    assert_eq!(seen[2]["method"], "GET");
    assert!(
        seen.iter()
            .all(|r| !r["path"].as_str().unwrap().contains("cancel"))
    );
}

#[tokio::test]
async fn quiet_pause_and_partial_deadline() {
    for held in [false, true] {
        let mut steps = vec![ack(), page("running", held, "kept")];
        if held {
            steps.push(json!({"mode":"hold"}));
        }
        let mock = Mock::new(steps).await;
        let client = mock.client();
        let started = Instant::now();
        let result = client
            .sandboxes("fixture")
            .processes(S)
            .run(&input(), &limits(60), None)
            .await;
        let seen = mock.close().await;
        let value = result.unwrap();
        assert_eq!(value.reason, RunReason::Deadline);
        assert_eq!(value.progress.output.pages_read, 1);
        assert_eq!(value.progress.output.decoded_bytes, 1);
        assert_eq!(value.progress.output.cursor.as_deref(), Some("kept"));
        assert_eq!(seen.len(), if held { 3 } else { 2 });
        assert!(started.elapsed() >= Duration::from_millis(40));
    }
}

#[tokio::test]
async fn sticky_truncation_and_valid_chunk_boundary() {
    for mode in ["sticky", "overflow", "chunks128", "empty"] {
        let mut first = page("exited", false, "final");
        let mut steps = vec![ack()];
        let mut bound = limits(1000);
        match mode {
            "sticky" => {
                first["body"]["process"]["state"] = json!("running");
                first["body"]["output"]["hasMore"] = json!(true);
                first["body"]["output"]["truncated"] = json!(true);
                steps.push(first);
                steps.push(page("exited", false, "final"));
            }
            "overflow" => {
                first["body"]["output"]["chunks"] = json!([{"stream":"stdout","data":"YWI="}]);
                first["body"]["output"]["truncated"] = json!(true);
                bound["maxOutputBytes"] = json!(1);
                steps.push(first);
            }
            "chunks128" => {
                first["body"]["output"]["chunks"] =
                    json!(vec![json!({"stream":"stdout","data":"YQ=="}); 128]);
                bound["maxOutputBytes"] = json!(128);
                steps.push(first);
            }
            "empty" => {
                first["body"]["output"]["chunks"] =
                    json!([{"stream":"stdout","data":""},{"stream":"stderr","data":"YQ=="}]);
                steps.push(first);
            }
            _ => unreachable!(),
        }
        let mock = Mock::new(steps).await;
        let result = mock
            .client()
            .sandboxes("fixture")
            .processes(S)
            .run(&input(), &bound, None)
            .await;
        let seen = mock.close().await;
        let v = result.unwrap();
        match mode {
            "sticky" => {
                assert_eq!(v.reason, RunReason::Terminal);
                assert!(v.progress.output.truncated && !v.progress.output.complete);
                assert_eq!(v.progress.output.pages_read, 2);
                assert_eq!(seen.len(), 3);
            }
            "overflow" => {
                assert_eq!(v.reason, RunReason::OutputLimit);
                assert!(v.progress.output.truncated && !v.progress.output.complete);
                assert_eq!(v.progress.output.cursor, None);
                assert_eq!(v.progress.output.chunks.len(), 0);
            }
            "chunks128" => {
                assert_eq!(v.reason, RunReason::Terminal);
                assert!(v.progress.output.complete);
                assert_eq!(v.progress.output.chunks.len(), 128);
            }
            "empty" => {
                assert_eq!(v.progress.output.chunks.len(), 1);
                assert_eq!(v.progress.output.decoded_bytes, 1);
            }
            _ => unreachable!(),
        }
    }
}

#[tokio::test]
async fn malformed_ack_and_safe_error_projection() {
    for mode in [
        "missing-exit",
        "missing-signal",
        "fraction-exit",
        "unsafe-signal",
        "null-leader",
        "bad-json",
        "http-secret",
    ] {
        let mut a = ack();
        let p = a["body"]["process"].as_object_mut().unwrap();
        match mode {
            "missing-exit" => {
                p.remove("exitCode");
            }
            "missing-signal" => {
                p.remove("signal");
            }
            "fraction-exit" => {
                p.insert("exitCode".to_owned(), json!(1.5));
            }
            "unsafe-signal" => {
                p.insert("signal".to_owned(), json!(9007199254740992u64));
            }
            "null-leader" => {
                p.insert("leaderTerminationConfirmed".to_owned(), Value::Null);
            }
            "bad-json" => {
                a = json!({"mode":"text","status":200,"body":"{invalid NEVER_RETAIN"});
            }
            "http-secret" => {
                a = json!({"mode":"json","status":403,"body":{"error":"NEVER_RETAIN","hint":"NEVER_RETAIN"}});
            }
            _ => unreachable!(),
        }
        let mock = Mock::new(vec![a]).await;
        let result = mock
            .client()
            .sandboxes("fixture")
            .processes(S)
            .run(&input(), &limits(1000), None)
            .await;
        let seen = mock.close().await;
        let error = result.unwrap_err();
        assert_eq!(seen.len(), 1);
        assert!(std::error::Error::source(&error).is_none());
        assert!(!format!("{error:?} {error}").contains("NEVER_RETAIN"));
        let RunError::Failed {
            phase,
            kind,
            status,
            progress,
        } = error
        else {
            panic!("preflight")
        };
        assert_eq!(phase, RunPhase::Start);
        assert_eq!(progress.process, None);
        if mode == "http-secret" {
            assert_eq!(kind, RunFailureKind::Http);
            assert_eq!(status, Some(403));
        } else {
            assert_eq!(kind, RunFailureKind::ResponseInvalid);
        }
    }
}
