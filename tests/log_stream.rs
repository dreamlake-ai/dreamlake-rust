//! Public borrowing iterator over actual local HTTP; every fixture task is joined.
use dreamlake_sdk::{Client, ClientBuilder, Error, LogStreamEndReason, Transport, Value, json};
use std::{
    collections::VecDeque,
    sync::{Arc, Mutex},
    time::Duration,
};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::{TcpListener, TcpStream},
    sync::{Notify, oneshot},
    task::{JoinHandle, JoinSet},
    time::{Instant, timeout},
};
const S: &str = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";
const P: &str = "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb";
const LONG: Duration = Duration::from_secs(5);
const CORPUS: &str = include_str!("fixtures/sandbox-log-stream-v1.json");
#[derive(Clone)]
enum Reply {
    Json(u16, Value),
    Lost,
    HeldBody,
}
struct Mock {
    url: String,
    seen: Arc<Mutex<Vec<Value>>>,
    observed: Arc<Notify>,
    closed: Arc<Notify>,
    body_started: Arc<Notify>,
    stop: oneshot::Sender<()>,
    task: JoinHandle<()>,
}
impl Mock {
    async fn new(replies: Vec<Reply>) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}", listener.local_addr().unwrap());
        let seen = Arc::new(Mutex::new(vec![]));
        let observed = Arc::new(Notify::new());
        let closed = Arc::new(Notify::new());
        let body_started = Arc::new(Notify::new());
        let body_started2 = body_started.clone();
        let (stop, mut halt) = oneshot::channel();
        let (seen2, observed2, closed2) = (seen.clone(), observed.clone(), closed.clone());
        let task = tokio::spawn(async move {
            let mut jobs = JoinSet::new();
            let mut replies = VecDeque::from(replies);
            loop {
                tokio::select! {
                    _=&mut halt => break,
                    got=listener.accept() => {
                        let (socket,_)=got.unwrap();
                        let reply=replies.pop_front().unwrap_or(Reply::Json(500,json!({"error":"unexpected_request"})));
                        let (seen,observed,closed)=(seen2.clone(),observed2.clone(),closed2.clone());
                        let body_started = body_started2.clone();
                        jobs.spawn(async move { serve(socket,reply,seen,observed,closed,body_started).await; });
                    }
                }
            }
            jobs.abort_all();
            while let Some(result) = jobs.join_next().await {
                if let Err(error) = result {
                    assert!(error.is_cancelled(), "fixture task panicked: {error}");
                }
            }
        });
        Self {
            url,
            seen,
            observed,
            closed,
            body_started,
            stop,
            task,
        }
    }
    fn client(&self, transport: &Transport) -> Client {
        Client::new(transport, &self.url, "fixture-token").unwrap()
    }
    fn requests(&self) -> Vec<Value> {
        self.seen.lock().unwrap().clone()
    }
    async fn close(self) {
        let _ = self.stop.send(());
        timeout(LONG, self.task).await.unwrap().unwrap();
    }
}
async fn serve(
    mut socket: TcpStream,
    reply: Reply,
    seen: Arc<Mutex<Vec<Value>>>,
    observed: Arc<Notify>,
    closed: Arc<Notify>,
    body_started: Arc<Notify>,
) {
    let mut input = vec![];
    let mut part = [0; 1024];
    loop {
        let n = socket.read(&mut part).await.unwrap();
        if n == 0 {
            return;
        }
        input.extend_from_slice(&part[..n]);
        assert!(input.len() < 8192);
        if input.windows(4).any(|p| p == b"\r\n\r\n") {
            break;
        }
    }
    let text = String::from_utf8(input).unwrap();
    let first = text.lines().next().unwrap();
    let args = first.split_whitespace().collect::<Vec<_>>();
    assert_eq!(args[0], "GET");
    let url = reqwest::Url::parse(&format!("http://fixture{}", args[1])).unwrap();
    assert_eq!(
        url.path(),
        format!("/namespaces/fixture/sandboxes/{S}/processes/{P}/logs")
    );
    let pairs = url
        .query_pairs()
        .collect::<std::collections::BTreeMap<_, _>>();
    assert!(pairs.keys().all(|k| k == "cursor" || k == "waitMs"));
    let cursor = pairs.get("cursor").map(|x| x.to_string());
    let wait = pairs
        .get("waitMs")
        .map(|x| x.parse::<u64>().unwrap())
        .unwrap_or(0);
    seen.lock()
        .unwrap()
        .push(json!({"cursor":cursor,"waitMs":wait}));
    observed.notify_one();
    match reply {
        Reply::Lost => {}
        Reply::Json(status, body) => {
            let body = body.to_string();
            let header = format!(
                "HTTP/1.1 {status} Fixture\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                body.len()
            );
            let _ = socket.write_all(header.as_bytes()).await;
            let _ = socket.write_all(body.as_bytes()).await;
        }
        Reply::HeldBody => {
            socket.write_all(b"HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: 99999\r\nConnection: close\r\n\r\n{\"process\":").await.unwrap();
            body_started.notify_one();
            let mut b = [0; 128];
            loop {
                match socket.read(&mut b).await {
                    Ok(0) | Err(_) => break,
                    Ok(_) => {}
                }
            }
            closed.notify_one();
        }
    }
}
fn transport() -> Transport {
    Transport::from_builder(ClientBuilder::new().no_proxy()).unwrap()
}
fn page(state: &str, cursor: &str, more: bool) -> Value {
    json!({"process":{"id":P,"sandboxId":S,"generation":1,"state":state,"futureMetadata":{"keep":true}},"output":{"status":"available","encoding":"base64","chunks":[{"stream":"pty","data":"AP8="}],"nextCursor":cursor,"hasMore":more,"truncated":false}})
}
fn query(total: u64, pages: u64) -> Value {
    json!({"totalTimeoutMs":total,"maxPages":pages})
}
fn error_kind(error: Error) -> Value {
    match error {
        Error::NotSent(_) => json!({"kind":"not_sent"}),
        Error::Http { status, code } => json!({"kind":"http","status":status,"code":code}),
        Error::Transport(_) => json!({"kind":"transport"}),
        Error::LogStreamResponseInvalid => json!({"kind":"response"}),
        other => panic!("unexpected dialect: {other}"),
    }
}
#[tokio::test]
async fn portable_corpus_34_actual_http_cases() {
    let corpus: Value = serde_json::from_str(CORPUS).unwrap();
    let cases = corpus["cases"].as_array().unwrap();
    assert_eq!(cases.len(), 34);
    let mut trace = vec![];
    for case in cases {
        let replies = case["replies"]
            .as_array()
            .unwrap()
            .iter()
            .map(|r| {
                if r["failure"] == "lost" {
                    Reply::Lost
                } else {
                    Reply::Json(r["status"].as_u64().unwrap() as u16, r["json"].clone())
                }
            })
            .collect();
        let mock = Mock::new(replies).await;
        let t = transport();
        let client = mock.client(&t);
        let processes = client.sandboxes("fixture").processes(S);
        let mut values = vec![];
        let mut end = None;
        let mut error = None;
        match processes.stream_logs(P, &case["query"], None) {
            Err(e) => error = Some(error_kind(e)),
            Ok(mut stream) => {
                assert!(mock.requests().is_empty());
                for _ in 0..=20 {
                    match timeout(LONG, stream.next()).await.unwrap() {
                        Ok(Some(value)) => {
                            values.push(value);
                            let count = mock.requests().len();
                            tokio::task::yield_now().await;
                            assert_eq!(count, mock.requests().len(), "no prefetch");
                        }
                        Ok(None) => {
                            end = Some(serde_json::to_value(stream.end().unwrap()).unwrap());
                            break;
                        }
                        Err(e) => {
                            error = Some(error_kind(e));
                            assert!(stream.end().is_none());
                            break;
                        }
                    }
                }
            }
        }
        let expected = &case["expect"];
        let expected_values = expected["yieldedReplies"]
            .as_array()
            .unwrap()
            .iter()
            .map(|i| case["replies"][i.as_u64().unwrap() as usize]["json"].clone())
            .collect::<Vec<_>>();
        assert_eq!(
            mock.requests(),
            expected["requests"].as_array().unwrap().clone(),
            "{} requests",
            case["name"]
        );
        assert_eq!(values, expected_values, "{} values", case["name"]);
        assert_eq!(end.as_ref(), expected.get("end"), "{} end", case["name"]);
        // Existing transport only retains its fixed allowlist. This corpus code
        // is not in that list; preserve the real dialect, never rewrite the result.
        let dialect = json!({"kind":"http","status":403,"code":"request_failed"});
        let expected_error = if case["name"] == "http-refusal" {
            Some(&dialect)
        } else {
            expected.get("error")
        };
        assert_eq!(error.as_ref(), expected_error, "{} error", case["name"]);
        trace.push(json!({"case":case["name"],"requests":mock.requests(),"values":values,"end":end,"error":error}));
        mock.close().await;
    }
    if let Some(path) = std::env::var_os("LOG_STREAM_EVIDENCE") {
        std::fs::write(path, serde_json::to_vec_pretty(&trace).unwrap()).unwrap();
    }
}
#[tokio::test]
async fn dropped_pending_next_is_sticky_and_held_body_closes() {
    let mock = Mock::new(vec![Reply::HeldBody]).await;
    let t = transport();
    let client = mock.client(&t);
    let processes = client.sandboxes("fixture").processes(S);
    let mut stream = processes.stream_logs(P, &query(5000, 10), None).unwrap();
    let mut next = Box::pin(stream.next());
    tokio::select! {result=&mut next=>panic!("early: {result:?}"),_=mock.observed.notified()=>{}}
    drop(next);
    timeout(LONG, mock.closed.notified()).await.unwrap();
    assert_eq!(
        stream.next().await.unwrap_err(),
        Error::LogStreamInterrupted
    );
    assert_eq!(
        stream.next().await.unwrap_err(),
        Error::LogStreamInterrupted
    );
    assert!(stream.end().is_none());
    assert_eq!(mock.requests().len(), 1);
    mock.close().await;
}
#[tokio::test]
async fn unpolled_next_can_be_dropped_and_factory_is_lazy() {
    let mock = Mock::new(vec![Reply::Json(200, page("exited", "end", false))]).await;
    let t = transport();
    let client = mock.client(&t);
    let processes = client.sandboxes("fixture").processes(S);
    let mut stream = processes.stream_logs(P, &query(1000, 10), None).unwrap();
    drop(stream.next());
    assert!(mock.requests().is_empty());
    assert!(stream.next().await.unwrap().is_some());
    assert!(stream.next().await.unwrap().is_none());
    assert_eq!(stream.end().unwrap().reason, LogStreamEndReason::Terminal);
    mock.close().await;
}
#[tokio::test]
async fn deadline_closes_held_body_without_returning_partial_page() {
    let mock = Mock::new(vec![Reply::HeldBody]).await;
    let t = transport();
    let client = mock.client(&t);
    let processes = client.sandboxes("fixture").processes(S);
    let mut stream = processes.stream_logs(P, &query(80, 10), None).unwrap();
    assert!(stream.next().await.unwrap().is_none());
    assert_eq!(stream.end().unwrap().reason, LogStreamEndReason::Deadline);
    timeout(LONG, mock.closed.notified()).await.unwrap();
    assert_eq!(mock.requests().len(), 1);
    mock.close().await;
}
#[tokio::test]
async fn earlier_transport_timeout_remains_error_and_never_retries() {
    let mock = Mock::new(vec![Reply::HeldBody]).await;
    let t = transport();
    let client = mock.client(&t);
    let processes = client.sandboxes("fixture").processes(S);
    let mut stream = processes
        .stream_logs(P, &query(3000, 10), Some(&json!({"transportTimeoutMs":40})))
        .unwrap();
    assert_eq!(stream.next().await.unwrap_err(), Error::Timeout);
    timeout(LONG, mock.closed.notified()).await.unwrap();
    assert_eq!(stream.next().await.unwrap_err(), Error::Timeout);
    assert!(stream.end().is_none());
    assert_eq!(mock.requests().len(), 1);
    mock.close().await;
}
#[tokio::test]
async fn consumer_pause_consumes_budget_and_no_prefetch() {
    let mock = Mock::new(vec![Reply::Json(200, page("running", "one", false))]).await;
    let t = transport();
    let client = mock.client(&t);
    let processes = client.sandboxes("fixture").processes(S);
    let mut stream = processes.stream_logs(P, &query(100, 10), None).unwrap();
    assert!(stream.next().await.unwrap().is_some());
    tokio::time::sleep(Duration::from_millis(130)).await;
    assert_eq!(mock.requests().len(), 1);
    assert!(stream.next().await.unwrap().is_none());
    assert_eq!(stream.end().unwrap().reason, LogStreamEndReason::Deadline);
    mock.close().await;
}
#[tokio::test]
async fn deadline_during_pacing_sends_no_second_get() {
    let mock = Mock::new(vec![Reply::Json(200, page("running", "one", false))]).await;
    let t = transport();
    let client = mock.client(&t);
    let processes = client.sandboxes("fixture").processes(S);
    let mut stream = processes.stream_logs(P, &query(80, 10), None).unwrap();
    assert!(stream.next().await.unwrap().is_some());
    assert!(stream.next().await.unwrap().is_none());
    assert_eq!(stream.end().unwrap().reason, LogStreamEndReason::Deadline);
    assert_eq!(mock.requests().len(), 1);
    mock.close().await;
}
#[tokio::test]
async fn copied_inputs_and_returned_page_cannot_change_next_cursor() {
    let mock = Mock::new(vec![
        Reply::Json(200, page("running", "exact", true)),
        Reply::Json(200, page("exited", "end", false)),
    ])
    .await;
    let t = transport();
    let client = mock.client(&t);
    let processes = client.sandboxes("fixture").processes(S);
    let mut q = query(1000, 10);
    q["cursor"] = json!("initial");
    let mut options = json!({"transportTimeoutMs":500});
    let mut process_id = P.to_owned();
    let mut stream = processes
        .stream_logs(&process_id, &q, Some(&options))
        .unwrap();
    q["cursor"] = json!("foreign");
    options["transportTimeoutMs"] = json!(1);
    process_id.clear();
    let mut returned = stream.next().await.unwrap().unwrap();
    returned["output"]["nextCursor"] = json!("foreign");
    returned["process"]["state"] = json!("exited");
    assert!(stream.next().await.unwrap().is_some());
    assert!(stream.next().await.unwrap().is_none());
    assert_eq!(
        mock.requests(),
        vec![
            json!({"cursor":"initial","waitMs":0}),
            json!({"cursor":"exact","waitMs":0})
        ]
    );
    mock.close().await;
}
#[tokio::test]
async fn early_drop_has_no_prefetch_or_remote_cancel() {
    let mock = Mock::new(vec![Reply::Json(200, page("running", "one", false))]).await;
    let t = transport();
    let client = mock.client(&t);
    let processes = client.sandboxes("fixture").processes(S);
    let mut stream = processes.stream_logs(P, &query(1000, 10), None).unwrap();
    stream.next().await.unwrap().unwrap();
    assert!(stream.end().is_none());
    drop(stream);
    tokio::time::sleep(Duration::from_millis(110)).await;
    assert_eq!(mock.requests().len(), 1);
    mock.close().await;
}
#[tokio::test]
async fn explicit_short_timeout_sets_zero_follow_wait_and_paces() {
    let mock = Mock::new(vec![
        Reply::Json(200, page("running", "one", false)),
        Reply::Json(200, page("exited", "two", false)),
    ])
    .await;
    let t = transport();
    let client = mock.client(&t);
    let processes = client.sandboxes("fixture").processes(S);
    let mut stream = processes
        .stream_logs(
            P,
            &query(1000, 10),
            Some(&json!({"transportTimeoutMs":500})),
        )
        .unwrap();
    let start = Instant::now();
    stream.next().await.unwrap().unwrap();
    stream.next().await.unwrap().unwrap();
    assert!(start.elapsed() >= Duration::from_millis(95));
    assert_eq!(mock.requests()[1]["waitMs"], 0);
    mock.close().await;
}
#[tokio::test]
async fn malformed_controls_and_noncanonical_base64_are_closed_and_sticky() {
    let mut pages = vec![];
    let mut v = page("running", "one", false);
    v["private"] = json!("secret");
    pages.push(v);
    let mut v = page("running", "one", false);
    v["output"]["chunks"][0]["data"] = json!("AB==");
    pages.push(v);
    let mut v = page("running", "one", false);
    v["output"]["chunks"][0]["extra"] = json!("secret");
    pages.push(v);
    for page in pages {
        let mock = Mock::new(vec![Reply::Json(200, page)]).await;
        let t = transport();
        let client = mock.client(&t);
        let processes = client.sandboxes("fixture").processes(S);
        let mut stream = processes.stream_logs(P, &query(1000, 10), None).unwrap();
        let e = stream.next().await.unwrap_err();
        assert_eq!(e, Error::LogStreamResponseInvalid);
        assert_eq!(e.to_string(), "invalid log stream response");
        assert_eq!(stream.next().await.unwrap_err(), e);
        assert!(stream.end().is_none());
        assert_eq!(mock.requests().len(), 1);
        mock.close().await;
    }
}
#[tokio::test]
async fn invalid_options_and_identity_refuse_at_constructor() {
    let mock = Mock::new(vec![]).await;
    let t = transport();
    let client = mock.client(&t);
    let processes = client.sandboxes("fixture").processes(S);
    for options in [
        Value::Null,
        json!({"transportTimeoutMs":0}),
        json!({"transportTimeoutMs":1.5}),
        json!({"signal":"foreign"}),
    ] {
        assert!(matches!(
            processes.stream_logs(P, &query(1000, 1), Some(&options)),
            Err(Error::NotSent(_))
        ));
    }
    assert!(matches!(
        processes.stream_logs("foreign", &query(1000, 1), None),
        Err(Error::NotSent(_))
    ));
    assert!(mock.requests().is_empty());
    mock.close().await;
}
#[tokio::test]
async fn legacy_logs_still_returns_unvalidated_success() {
    let mock = Mock::new(vec![Reply::Json(200, json!({"legacy":"unchanged"}))]).await;
    let t = transport();
    let client = mock.client(&t);
    let processes = client.sandboxes("fixture").processes(S);
    assert_eq!(
        processes.logs(P, None, None).await.unwrap(),
        json!({"legacy":"unchanged"})
    );
    assert_eq!(mock.requests().len(), 1);
    mock.close().await;
}

async fn paused_deadline(earlier_request: bool, pause_polling: bool, intrinsic: bool) {
    let mock = Mock::new(vec![Reply::HeldBody]).await;
    let t = if intrinsic {
        Transport::from_builder(
            ClientBuilder::new()
                .no_proxy()
                .timeout(Duration::from_millis(if earlier_request {
                    20
                } else {
                    1000
                })),
        )
        .unwrap()
    } else {
        transport()
    };
    let client = mock.client(&t);
    let processes = client.sandboxes("fixture").processes(S);
    let options = json!({"transportTimeoutMs": 20});
    let mut stream = processes
        .stream_logs(
            P,
            &query(100, 2),
            (earlier_request && !intrinsic).then_some(&options),
        )
        .unwrap();
    let mut pending = Box::pin(stream.next());
    tokio::select! {
        biased;
        result = &mut pending => panic!("read ended before held partial body: {result:?}"),
        _ = mock.body_started.notified() => {},
        _ = tokio::time::sleep(LONG) => panic!("local partial-body fixture did not start"),
    }
    // Keep the public future alive but unpolled until both deadlines are due.
    // No injected transport, producer task or remote cancellation is involved.
    if pause_polling {
        tokio::time::sleep(Duration::from_millis(150)).await;
    }
    let result = timeout(LONG, &mut pending).await.unwrap();
    drop(pending);
    timeout(LONG, mock.closed.notified()).await.unwrap();
    let end = stream.end().cloned();
    let again = timeout(LONG, stream.next()).await.unwrap();
    let requests = mock.requests();
    mock.close().await;
    assert_eq!(requests.len(), 1, "no repeated GET after cancellation");
    if earlier_request {
        assert_eq!(result, Err(Error::Timeout));
        assert_eq!(again, Err(Error::Timeout));
        assert_eq!(end, None);
    } else {
        assert_eq!(result, Ok(None));
        assert_eq!(again, Ok(None));
        assert_eq!(end.unwrap().reason, LogStreamEndReason::Deadline);
    }
}

#[tokio::test]
async fn earlier_request_timeout_survives_poll_pause_past_total_deadline() {
    paused_deadline(true, true, false).await;
}
#[tokio::test]
async fn earlier_request_timeout_without_poll_pause_is_unchanged() {
    paused_deadline(true, false, false).await;
}
#[tokio::test]
async fn own_total_deadline_survives_poll_pause_as_bounded_end() {
    paused_deadline(false, true, false).await;
}

#[tokio::test]
async fn intrinsic_timeout_survives_poll_pause_past_total_deadline() {
    paused_deadline(true, true, true).await;
}

#[tokio::test]
async fn intrinsic_timeout_without_poll_pause_remains_error() {
    paused_deadline(true, false, true).await;
}

#[tokio::test]
async fn intrinsic_timeout_later_than_total_keeps_bounded_end() {
    paused_deadline(false, true, true).await;
}
