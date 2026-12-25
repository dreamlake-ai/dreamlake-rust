//! Resource reads use the public API and actual loopback HTTP. All fixture tasks join.
use dreamlake_sdk::{
    Client, ClientBuilder, Error, ResponseFailure, Transport, TransportFailure, Value, json,
};
use std::{
    error::Error as _,
    sync::{Arc, Mutex},
    time::Duration,
};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::{TcpListener, TcpStream},
    sync::{Notify, oneshot},
    task::{JoinHandle, JoinSet},
    time::timeout,
};

const CORPUS: &str = include_str!("fixtures/sandbox-resources-v1.json");
const BOUND: Duration = Duration::from_secs(5);
#[derive(Clone)]
enum Reply {
    Body(u16, Vec<u8>),
    Lost,
    HeldHeaders,
    HeldBody,
}
struct Mock {
    url: String,
    seen: Arc<Mutex<Vec<Value>>>,
    observed: Arc<Notify>,
    closed: Arc<Notify>,
    stop: oneshot::Sender<()>,
    task: JoinHandle<()>,
}
impl Mock {
    async fn new(reply: Reply) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}", listener.local_addr().unwrap());
        let seen = Arc::new(Mutex::new(vec![]));
        let observed = Arc::new(Notify::new());
        let closed = Arc::new(Notify::new());
        let (s, o, c) = (seen.clone(), observed.clone(), closed.clone());
        let (stop, mut halt) = oneshot::channel();
        let task = tokio::spawn(async move {
            let mut jobs = JoinSet::new();
            loop {
                tokio::select! {
                    _ = &mut halt => break,
                    socket = listener.accept() => {
                        let (socket, _) = socket.unwrap();
                        let (s, o, c, reply) = (s.clone(), o.clone(), c.clone(), reply.clone());
                        jobs.spawn(async move { timeout(BOUND, serve(socket,reply,s,o,c)).await.unwrap(); });
                    }
                }
            }
            // No detached acceptor/handlers and no fixture abort masking a held exchange.
            timeout(BOUND, async {
                while let Some(result) = jobs.join_next().await {
                    result.unwrap();
                }
            })
            .await
            .unwrap();
        });
        Self {
            url,
            seen,
            observed,
            closed,
            stop,
            task,
        }
    }
    fn client(&self) -> Client {
        let transport = Transport::from_builder(ClientBuilder::new().no_proxy()).unwrap();
        Client::new(&transport, &self.url, "generated-token").unwrap()
    }
    fn requests(&self) -> Vec<Value> {
        self.seen.lock().unwrap().clone()
    }
    async fn close(self) {
        let _ = self.stop.send(());
        timeout(BOUND, self.task).await.unwrap().unwrap();
    }
}
async fn serve(
    mut socket: TcpStream,
    reply: Reply,
    seen: Arc<Mutex<Vec<Value>>>,
    observed: Arc<Notify>,
    closed: Arc<Notify>,
) {
    let mut bytes = vec![];
    let mut buf = [0; 2048];
    let end = loop {
        let n = socket.read(&mut buf).await.unwrap();
        if n == 0 {
            return;
        }
        bytes.extend_from_slice(&buf[..n]);
        assert!(bytes.len() <= 16384);
        if let Some(at) = bytes.windows(4).position(|x| x == b"\r\n\r\n") {
            break at + 4;
        }
    };
    let header = std::str::from_utf8(&bytes[..end]).unwrap().to_owned();
    let length: usize = header
        .lines()
        .find_map(|line| {
            let (key, val) = line.split_once(':')?;
            key.eq_ignore_ascii_case("content-length")
                .then(|| val.trim().parse().unwrap())
        })
        .unwrap();
    assert!(length <= 4096);
    while bytes.len() < end + length {
        let n = socket.read(&mut buf).await.unwrap();
        assert!(n > 0);
        bytes.extend_from_slice(&buf[..n]);
    }
    assert_eq!(bytes.len(), end + length);
    let first = header
        .lines()
        .next()
        .unwrap()
        .split_whitespace()
        .collect::<Vec<_>>();
    let body: Value = serde_json::from_slice(&bytes[end..]).unwrap();
    assert!(
        header
            .lines()
            .any(|line| line.eq_ignore_ascii_case("authorization: Bearer generated-token"))
    );
    seen.lock()
        .unwrap()
        .push(json!({"method":first[0],"path":first[1],"body":body,"bodyUtf8Bytes":length}));
    if !matches!(&reply, Reply::HeldBody) {
        observed.notify_one();
    }
    match reply {
        Reply::Lost => {}
        Reply::Body(status, body) => {
            let redirect = if status == 302 {
                "Location: /must-not-follow\r\n"
            } else {
                ""
            };
            let head = format!(
                "HTTP/1.1 {status} Fixture\r\nContent-Type: application/json\r\nContent-Length: {}\r\n{redirect}Connection: close\r\n\r\n",
                body.len()
            );
            socket.write_all(head.as_bytes()).await.unwrap();
            socket.write_all(&body).await.unwrap();
        }
        held => {
            if matches!(held, Reply::HeldBody) {
                socket.write_all(b"HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: 99999\r\nConnection: close\r\n\r\n{\"reference\":").await.unwrap();
                observed.notify_one();
            }
            loop {
                match socket.read(&mut buf).await {
                    Ok(0) | Err(_) => break,
                    Ok(_) => {}
                }
            }
            closed.notify_one();
        }
    }
}
fn corpus() -> Value {
    serde_json::from_str(CORPUS).unwrap()
}
fn input(c: &Value) -> Value {
    json!({"kind":"read","reference":c["reference"],"offset":0,"length":4})
}
fn json_reply(v: Value) -> Reply {
    Reply::Body(200, v.to_string().into_bytes())
}

#[tokio::test]
async fn public_resource_operation_refuses_before_http() {
    let mock = Mock::new(json_reply(json!({}))).await;
    let client = mock.client();
    let error = client
        .sandboxes("fixture")
        .read_resource("bad", &json!({}), None)
        .await
        .unwrap_err();
    assert!(error.is_not_sent());
    assert!(mock.requests().is_empty());
    mock.close().await;
}

#[tokio::test]
async fn portable_155_cases_through_public_http() {
    let corpus = corpus();
    let cases = corpus["cases"].as_array().unwrap();
    assert_eq!(cases.len(), 155);
    let mut posts = 0;
    for case in cases {
        let name = case["name"].as_str().unwrap();
        let expected = &case["expect"];
        let status = case["reply"]["status"].as_u64().unwrap_or(200) as u16;
        let mock = Mock::new(Reply::Body(
            status,
            case["reply"]["json"].to_string().into_bytes(),
        ))
        .await;
        let client = mock.client();
        let result = client
            .sandboxes(corpus["namespace"].as_str().unwrap())
            .read_resource(case["sandboxId"].as_str().unwrap(), &case["input"], None)
            .await;
        match expected["outcome"].as_str().unwrap() {
            "success" => assert_eq!(result.unwrap(), expected["result"], "{name}"),
            "invalid_input" => assert!(result.unwrap_err().is_not_sent(), "{name}"),
            "http_error" => {
                let error = result.unwrap_err();
                assert!(error.source().is_none());
                assert_eq!(
                    error,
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
            _ => panic!("unknown corpus outcome"),
        }
        let requests = mock.requests();
        assert_eq!(
            requests.len() as u64,
            expected["requestCount"].as_u64().unwrap(),
            "{name}"
        );
        if let Some(request) = requests.first() {
            assert_eq!(request["method"], expected["request"]["method"], "{name}");
            assert_eq!(request["path"], expected["request"]["path"], "{name}");
            assert_eq!(request["body"], expected["request"]["body"], "{name}");
            assert_eq!(
                request["bodyUtf8Bytes"], expected["bodyUtf8Bytes"],
                "{name}"
            );
            posts += 1;
        }
        mock.close().await;
    }
    assert_eq!(posts, 31);
    println!("portable cases=155; invalid zero-HTTP=124; observed POSTs=31; every fixture joined");
}

#[tokio::test]
async fn lost_reply_is_one_post_without_recovery() {
    let c = corpus();
    let mock = Mock::new(Reply::Lost).await;
    let client = mock.client();
    let error = client
        .sandboxes("fortyfive")
        .read_resource(c["sandboxId"].as_str().unwrap(), &input(&c), None)
        .await
        .unwrap_err();
    assert_eq!(error, Error::Transport(TransportFailure::Exchange));
    assert!(error.source().is_none());
    assert_eq!(mock.requests().len(), 1);
    mock.close().await;
}

#[tokio::test]
async fn redirect_is_refused_without_followup() {
    let c = corpus();
    let mock = Mock::new(Reply::Body(302, vec![])).await;
    let client = mock.client();
    assert_eq!(
        client
            .sandboxes("fortyfive")
            .read_resource(c["sandboxId"].as_str().unwrap(), &input(&c), None)
            .await
            .unwrap_err(),
        Error::Transport(TransportFailure::Redirect)
    );
    assert_eq!(mock.requests().len(), 1);
    mock.close().await;
}

#[tokio::test]
async fn malformed_success_keeps_native_object_decoder_and_privacy() {
    let c = corpus();
    for body in [
        b"fixture-secret".to_vec(),
        b"[\"fixture-secret\"]".to_vec(),
        b"null".to_vec(),
    ] {
        let mock = Mock::new(Reply::Body(200, body)).await;
        let client = mock.client();
        let error = client
            .sandboxes("fortyfive")
            .read_resource(c["sandboxId"].as_str().unwrap(), &input(&c), None)
            .await
            .unwrap_err();
        assert_eq!(
            error,
            Error::Response {
                status: 200,
                reason: ResponseFailure::InvalidJson
            }
        );
        assert!(!format!("{error:?} {error}").contains("fixture-secret"));
        assert!(error.source().is_none());
        assert_eq!(mock.requests().len(), 1);
        mock.close().await;
    }
    let mock = Mock::new(json_reply(json!({"opaque":"unchanged"}))).await;
    let client = mock.client();
    assert_eq!(
        client
            .sandboxes("fortyfive")
            .read_resource(c["sandboxId"].as_str().unwrap(), &input(&c), None)
            .await
            .unwrap(),
        json!({"opaque":"unchanged"})
    );
    assert_eq!(mock.requests().len(), 1);
    mock.close().await;
}

#[tokio::test]
async fn deadline_closes_header_and_body_waits_without_second_post() {
    let c = corpus();
    for reply in [Reply::HeldHeaders, Reply::HeldBody] {
        let mock = Mock::new(reply).await;
        let client = mock.client();
        let result = client
            .sandboxes("fortyfive")
            .read_resource(
                c["sandboxId"].as_str().unwrap(),
                &input(&c),
                Some(&json!({"transportTimeoutMs":40})),
            )
            .await;
        assert_eq!(result.unwrap_err(), Error::Timeout);
        timeout(BOUND, mock.closed.notified()).await.unwrap();
        assert_eq!(mock.requests().len(), 1);
        mock.close().await;
    }
}

#[tokio::test]
async fn caller_cancellation_joins_exchange_and_preserves_shared_transport() {
    let c = corpus();
    let transport = Transport::from_builder(ClientBuilder::new().no_proxy()).unwrap();
    for reply in [Reply::HeldHeaders, Reply::HeldBody] {
        let mock = Mock::new(reply).await;
        let client = Client::new(&transport, &mock.url, "generated-token").unwrap();
        let task = {
            let client = client.clone();
            let c = c.clone();
            tokio::spawn(async move {
                client
                    .sandboxes("fortyfive")
                    .read_resource(c["sandboxId"].as_str().unwrap(), &input(&c), None)
                    .await
            })
        };
        timeout(BOUND, mock.observed.notified()).await.unwrap();
        task.abort();
        assert!(task.await.unwrap_err().is_cancelled());
        timeout(BOUND, mock.closed.notified()).await.unwrap();
        assert_eq!(mock.requests().len(), 1);
        mock.close().await;
        // Dropping a polled operation does not invalidate the separately owned client pool.
        let next = Mock::new(json_reply(json!({"ok":true}))).await;
        let next_client = Client::new(&transport, &next.url, "generated-token").unwrap();
        assert_eq!(
            next_client
                .sandboxes("fortyfive")
                .read_resource(c["sandboxId"].as_str().unwrap(), &input(&c), None)
                .await
                .unwrap(),
            json!({"ok":true})
        );
        next.close().await;
    }
}

#[tokio::test]
async fn unpolled_future_has_no_request_and_owned_input_is_unchanged() {
    let c = corpus();
    let mock = Mock::new(json_reply(json!({"ok":true}))).await;
    let client = mock.client();
    let family = client.sandboxes("fortyfive");
    let mut value = input(&c);
    let future = family.read_resource(c["sandboxId"].as_str().unwrap(), &value, None);
    drop(future);
    assert!(mock.requests().is_empty());
    value["offset"] = json!(3);
    let snapshot = value.clone();
    family
        .read_resource(c["sandboxId"].as_str().unwrap(), &value, None)
        .await
        .unwrap();
    assert_eq!(value, snapshot);
    assert_eq!(mock.requests()[0]["body"], snapshot);
    mock.close().await;
}

#[tokio::test]
async fn invalid_caller_keys_are_not_echoed_and_options_refuse_before_dispatch() {
    let c = corpus();
    let mock = Mock::new(json_reply(json!({}))).await;
    let client = mock.client();
    let mut value = input(&c);
    value["fixture_secret"] = json!(true);
    let error = client
        .sandboxes("fortyfive")
        .read_resource(c["sandboxId"].as_str().unwrap(), &value, None)
        .await
        .unwrap_err();
    assert!(error.is_not_sent());
    assert!(!format!("{error:?} {error}").contains("fixture_secret"));
    assert!(
        client
            .sandboxes("fortyfive")
            .read_resource(
                c["sandboxId"].as_str().unwrap(),
                &input(&c),
                Some(&json!({"transportTimeoutMs":0}))
            )
            .await
            .unwrap_err()
            .is_not_sent()
    );
    assert!(mock.requests().is_empty());
    mock.close().await;
}
