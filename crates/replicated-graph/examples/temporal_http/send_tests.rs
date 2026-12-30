use super::*;
use crate::{router, Service, TemporalStore};
use axum::{body::Body, http::Request};
use hyper::client::conn::http1::{handshake, SendRequest};
use hyper_util::rt::TokioIo;
use std::time::Duration;

const HEAD: &[u8] =
    b"HTTP/1.1 200 OK\r\nx-velagraph-stages-ns: 11,10,20,30\r\nContent-Length: 3\r\n\r\n";

#[test]
fn partial_vectored_writes_require_a_complete_body_and_successful_flush() {
    let mut state = Wire::default();
    let ready = Instant::now();
    let t = |ns| ready + Duration::from_nanos(ns);
    state.prepare(11, 3, ready);
    state.wrote(t(2), t(3), &Poll::Pending, std::iter::once(HEAD));
    state.wrote(t(5), t(8), &Poll::Ready(Ok(4)), std::iter::once(HEAD));
    state.flushed(&Poll::Ready(Ok(())));
    assert!(state.complete.is_none());
    state.wrote(
        t(9),
        t(12),
        &Poll::Ready(Ok(HEAD.len() - 4 + 1)),
        [&HEAD[4..HEAD.len() - 2], &HEAD[HEAD.len() - 2..], b"abc"].into_iter(),
    );
    state.flushed(&Poll::Ready(Ok(())));
    assert!(state.complete.is_none());
    state.wrote(
        t(15),
        t(19),
        &Poll::Ready(Ok(2)),
        std::iter::once(b"bc".as_slice()),
    );
    state.flushed(&Poll::Pending);
    assert!(state.complete.is_none());
    state.flushed(&Poll::Ready(Ok(())));
    state.flushed(&Poll::Ready(Ok(())));
    let c = state.begin().unwrap();
    assert_eq!((c.id, c.to_write, c.write), (11, 2, 17));
    assert!(state.begin().is_none());
}

#[test]
fn invalid_frames_failures_and_intervening_writes_do_not_leak_samples() {
    let mut state = Wire::default();
    let t = Instant::now();
    for (id, n, header) in [
        (12, 3, HEAD),
        (11, 2, HEAD),
        (11, 3, &[b'x'; HEADER_LIMIT + 1][..]),
    ] {
        state.prepare(id, n, t);
        state.wrote(
            t,
            t,
            &Poll::Ready(Ok(header.len() + 3)),
            [header, b"abc"].into_iter(),
        );
        state.flushed(&Poll::Ready(Ok(())));
        assert!(state.begin().is_none());
    }
    for n in [0, 2, 4] {
        state.prepare(11, 3, t);
        state.wrote(
            t,
            t,
            &Poll::Ready(Ok(HEAD.len() + n)),
            [HEAD, b"abcd"].into_iter(),
        );
        state.flushed(&Poll::Ready(Ok(())));
        assert!(state.begin().is_none());
    }
    for failure in [
        Poll::Ready(Ok(0)),
        Poll::Ready(Err(io::ErrorKind::BrokenPipe.into())),
    ] {
        state.prepare(11, 3, t);
        state.wrote(t, t, &failure, std::iter::once(HEAD));
        state.wrote(
            t,
            t,
            &Poll::Ready(Ok(HEAD.len() + 3)),
            [HEAD, b"abc"].into_iter(),
        );
        state.flushed(&Poll::Ready(Ok(())));
        assert!(state.begin().is_none());
    }
    state.prepare(11, 3, t);
    state.wrote(
        t,
        t,
        &Poll::Ready(Ok(HEAD.len() + 3)),
        [HEAD, b"abc"].into_iter(),
    );
    state.flushed(&Poll::Ready(Err(io::ErrorKind::BrokenPipe.into())));
    assert!(state.begin().is_none());
    state.prepare(11, 3, t);
    state.wrote(
        t,
        t,
        &Poll::Ready(Ok(HEAD.len() + 3)),
        [HEAD, b"abc"].into_iter(),
    );
    state.flushed(&Poll::Ready(Ok(())));
    state.wrote(t, t, &Poll::Ready(Ok(1)), std::iter::once(b"x".as_slice()));
    assert!(state.begin().is_none());
}

#[test]
fn trace_tokens_require_one_nonzero_decimal_u64() {
    for bad in ["", "0", "+1", "-1", "1,2", "18446744073709551616"] {
        let mut headers = HeaderMap::new();
        headers.insert(ID, bad.parse().unwrap());
        assert_eq!(token(&headers), None);
    }
    let mut headers = HeaderMap::new();
    headers.insert(ID, u64::MAX.into());
    assert_eq!(token(&headers), Some(u64::MAX));
    headers.append(ID, 5u64.into());
    assert_eq!(token(&headers), None);
}

async fn client(addr: SocketAddr) -> SendRequest<Body> {
    let stream = TcpStream::connect(addr).await.unwrap();
    let (client, conn) = handshake(TokioIo::new(stream)).await.unwrap();
    tokio::spawn(conn);
    client
}

const COMMIT: &str = r#"{"expected_version":0,"mutations":[]}"#;
const READ: &str = r#"{"request_id":7,"valid_time":5,"starts":[7],"direction":"out","min_hops":1,"max_hops":1,"keys":[]}"#;

async fn request(
    client: &mut SendRequest<Body>,
    commit: bool,
    id: Option<u64>,
    expect: u16,
) -> HeaderMap {
    let (route, body) = if commit {
        ("commit", COMMIT)
    } else {
        ("read", READ)
    };
    let mut req = Request::post(format!("/v1/temporal/{route}")).header("host", "localhost");
    if let Some(id) = id {
        req = req.header(ID, id);
    }
    let response = client
        .send_request(req.body(Body::from(body)).unwrap())
        .await
        .unwrap();
    assert_eq!(response.status().as_u16(), expect);
    let (meta, body) = response.into_parts();
    let bytes = axum::body::to_bytes(Body::new(body), 4096).await.unwrap();
    if expect == 200 {
        assert!(meta.headers.contains_key("x-velagraph-dispatch-ns"));
        let data: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
        assert_eq!(data["version"], 1);
        if commit {
            assert!(meta.headers.contains_key("x-velagraph-commit-ns"));
        } else {
            assert_eq!(data["request_id"], 7);
            assert!(data["rust_ns"].is_u64());
        }
        if let Some(id) = id {
            let stages = numbers(&meta.headers, STAGES);
            assert_eq!(stages.len(), 4);
            assert_eq!(stages[0], id);
            let handler = numbers(&meta.headers, HANDLER);
            assert_eq!(handler.len(), 3);
            assert_eq!(handler[0], id);
            assert!(handler[1] > 0 && handler[2] >= stages[1] + stages[2] + stages[3]);
        }
    }
    meta.headers
}

fn numbers(headers: &HeaderMap, name: &str) -> Vec<u64> {
    headers[name]
        .to_str()
        .unwrap()
        .split(',')
        .map(|s| s.parse().unwrap())
        .collect()
}

#[tokio::test]
async fn loopback_reports_only_the_preceding_success_on_the_same_connection() {
    let dir = tempfile::tempdir().unwrap();
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let service = Service {
        db: Arc::new(TemporalStore::open_profiled_with_interval_index(dir.path()).unwrap()),
        workers: Arc::new(tokio::sync::Semaphore::new(64)),
    };
    let app = router(service).into_make_service_with_connect_info::<Connection>();
    let task =
        tokio::spawn(async move { axum::serve(TimedListener(listener), app).await.unwrap() });
    let mut a = client(addr).await;
    let mut b = client(addr).await;
    let first = request(&mut a, true, Some(1), 200).await;
    let separate = request(&mut b, false, Some(2), 200).await;
    let stages = first["x-velagraph-commit-stages-ns"]
        .to_str()
        .unwrap()
        .split(',')
        .map(|s| s.parse::<i64>().unwrap())
        .collect::<Vec<_>>();
    assert_eq!(stages.len(), 15);
    assert_eq!(stages[0], 1);
    assert!(stages[13] >= 0 && stages[14] <= stages[5]);
    // The handler and the six stages have independent clock samples.
    // A failed stage invalidates the entire CPU array, never just one field.
    for (headers, id) in [(&first, 1), (&separate, 2)] {
        if headers.contains_key("x-velagraph-cpu-ns") {
            let cpu = numbers(headers, "x-velagraph-cpu-ns");
            assert_eq!(cpu.len(), 2);
            assert_eq!(cpu[0], id);
        }
    }
    assert!(stages[7..13] == [-1; 6] || stages[7..13].iter().all(|&ns| ns >= 0));
    assert!(!separate.contains_key("x-velagraph-commit-stages-ns"));
    assert!(!first.contains_key(PREVIOUS));
    assert!(!separate.contains_key(PREVIOUS));
    let second = request(&mut a, false, Some(3), 200).await;
    assert_eq!(numbers(&second, PREVIOUS).len(), 3);
    assert_eq!(numbers(&second, PREVIOUS)[0], 1);
    let third = request(&mut b, false, Some(4), 200).await;
    assert_eq!(numbers(&third, PREVIOUS)[0], 2);
    let plain = request(&mut a, false, None, 200).await;
    assert!(!plain.contains_key("x-velagraph-cpu-ns"));
    assert!(!plain.contains_key(STAGES) && !plain.contains_key(PREVIOUS));
    assert!(!request(&mut a, false, Some(5), 200)
        .await
        .contains_key(PREVIOUS));
    let conflict = request(&mut a, true, Some(6), 409).await;
    assert!(!conflict.contains_key(STAGES));
    assert!(!request(&mut a, false, Some(7), 200)
        .await
        .contains_key(PREVIOUS));
    task.abort();
}
