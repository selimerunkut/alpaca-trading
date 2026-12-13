//! End-to-end tests against local mock servers that speak Alpaca's wire format.

use std::sync::{
    Arc,
    atomic::{AtomicBool, Ordering},
};

use alpaca_lite::*;
use futures_util::{SinkExt, StreamExt};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::TcpListener,
    sync::mpsc,
};
use tokio_tungstenite::{accept_async, tungstenite::Message as Ws};

/// Minimal HTTP/1.1 server: records each request head, answers from `route`.
async fn http_mock(
    route: fn(&str) -> (u16, &'static str),
) -> (String, mpsc::UnboundedReceiver<String>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    let (tx, rx) = mpsc::unbounded_channel();
    tokio::spawn(async move {
        loop {
            let (mut sock, _) = listener.accept().await.unwrap();
            let tx = tx.clone();
            tokio::spawn(async move {
                let mut buf = vec![0u8; 8192];
                let mut len = 0;
                loop {
                    let n = sock.read(&mut buf[len..]).await.unwrap();
                    if n == 0 {
                        return;
                    }
                    len += n;
                    let head = String::from_utf8_lossy(&buf[..len]).to_string();
                    let Some(end) = head.find("\r\n\r\n") else {
                        continue;
                    };
                    let body_len = head
                        .lines()
                        .find_map(|l| {
                            l.to_ascii_lowercase()
                                .strip_prefix("content-length: ")
                                .map(|v| v.trim().parse::<usize>().unwrap())
                        })
                        .unwrap_or(0);
                    if len < end + 4 + body_len {
                        continue;
                    }
                    let request_line = head.lines().next().unwrap().to_string();
                    tx.send(head[..end + 4 + body_len].to_string()).unwrap();
                    let (status, body) = route(&request_line);
                    let resp = format!(
                        "HTTP/1.1 {status} X\r\ncontent-type: application/json\r\ncontent-length: {}\r\n\r\n{body}",
                        body.len()
                    );
                    sock.write_all(resp.as_bytes()).await.unwrap();
                    len = 0;
                }
            });
        }
    });
    (url, rx)
}

fn route(req: &str) -> (u16, &'static str) {
    let path = req.split(' ').nth(1).unwrap();
    match path {
        "/v2/clock" => (
            200,
            r#"{"timestamp":"2026-12-13T09:00:00-05:00","is_open":true,"next_open":"2026-12-14T09:30:00-05:00","next_close":"2026-12-13T16:00:00-05:00"}"#,
        ),
        "/v2/orders" if req.starts_with("POST") => (200, include_str!("order.json")),
        p if p.starts_with("/v2/orders/") && req.starts_with("DELETE") => (204, ""),
        "/v2/positions/BTC%2FUSD" => (
            404,
            r#"{"code":40410000,"message":"position does not exist"}"#,
        ),
        p if p.starts_with("/v2/stocks/bars") && !p.contains("page_token") => (
            200,
            r#"{"bars":{"AAPL":[{"t":"2026-12-10T05:00:00Z","o":1,"h":2,"l":0.5,"c":1.5,"v":100,"n":10,"vw":1.2}]},"next_page_token":"abc"}"#,
        ),
        p if p.starts_with("/v2/stocks/bars") => (
            200,
            r#"{"bars":{"AAPL":[{"t":"2026-12-11T05:00:00Z","o":1.5,"h":3,"l":1,"c":2,"v":200,"n":20,"vw":2.1}]},"next_page_token":null}"#,
        ),
        p if p.starts_with("/v2/stocks/quotes/latest") => (
            200,
            r#"{"quotes":{"AAPL":{"t":"2026-12-11T15:00:00Z","ax":"V","ap":201.5,"as":2,"bx":"V","bp":201.4,"bs":3,"c":["R"],"z":"C"}}}"#,
        ),
        p if p.starts_with("/v2/stocks/trades/latest") => (200, r#"{"trades":null}"#),
        _ => (500, "boom not json"),
    }
}

#[tokio::test]
async fn rest_end_to_end() {
    let (url, mut reqs) = http_mock(route).await;
    let c = Client::with_urls("KEY", "SECRET", &url, &url).unwrap();

    // auth headers on every request, decoded clock
    let clock = c.clock().await.unwrap();
    assert!(clock.is_open);
    let head = reqs.recv().await.unwrap().to_ascii_lowercase();
    assert!(head.contains("apca-api-key-id: key") && head.contains("apca-api-secret-key: secret"));

    // order body serialization + response decoding
    let mut req = OrderRequest::limit("AAPL", Side::Buy, "1", "150.5");
    req.time_in_force = TimeInForce::Gtc;
    let order = c.submit_order(&req).await.unwrap();
    assert_eq!(order.status, "filled");
    assert_eq!(order.order_class, "");
    let sent = reqs.recv().await.unwrap();
    assert!(sent.ends_with(r#"{"symbol":"AAPL","side":"buy","type":"limit","time_in_force":"gtc","qty":"1","limit_price":"150.5"}"#), "{sent}");

    // 204 with empty body
    c.cancel_order("a5be8f5e").await.unwrap();
    reqs.recv().await.unwrap();

    // path encoding + structured API error
    match c.position("BTC/USD").await {
        Err(Error::Api {
            status: 404,
            code: Some(40410000),
            message,
        }) => assert_eq!(message, "position does not exist"),
        other => panic!("{other:?}"),
    }
    reqs.recv().await.unwrap();

    // non-JSON error body is kept as text
    match c.account().await {
        Err(Error::Api {
            status: 500,
            message,
            ..
        }) => assert_eq!(message, "boom not json"),
        other => panic!("{other:?}"),
    }
    reqs.recv().await.unwrap();

    // pagination merges pages; borrowed query serializes correctly
    let q = BarsQuery {
        symbols: "AAPL",
        timeframe: "1Day",
        feed: Some("iex"),
        ..Default::default()
    };
    let bars = c.stock_bars_all(&q).await.unwrap();
    assert_eq!(bars["AAPL"].len(), 2);
    assert_eq!(bars["AAPL"][1].close, 2.0);
    let first = reqs.recv().await.unwrap();
    assert!(
        first.starts_with("GET /v2/stocks/bars?symbols=AAPL&timeframe=1Day&feed=iex HTTP"),
        "{first}"
    );
    let second = reqs.recv().await.unwrap();
    assert!(second.contains("page_token=abc"), "{second}");

    // resuming from a caller-supplied token must not restart at page one
    let resume = BarsQuery {
        page_token: Some("abc"),
        ..q.clone()
    };
    let bars = c.stock_bars_all(&resume).await.unwrap();
    assert_eq!(bars["AAPL"].len(), 1);
    assert!(reqs.recv().await.unwrap().contains("page_token=abc"));
    assert!(reqs.try_recv().is_err());

    let quotes = c.stock_latest_quotes("AAPL", None).await.unwrap();
    assert_eq!(quotes["AAPL"].ask_price, 201.5);
    assert!(
        c.stock_latest_trades("AAPL", None)
            .await
            .unwrap()
            .is_empty()
    );
}

#[tokio::test]
async fn market_stream_restores_desired_subscriptions_after_closing_old_socket() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("ws://{}", listener.local_addr().unwrap());

    let server = tokio::spawn(async move {
        // Connection 1: never confirms the subscription and never closes.
        let (sock, _) = listener.accept().await.unwrap();
        let mut ws = accept_async(sock).await.unwrap();
        handshake(&mut ws).await;
        let sub = ws.next().await.unwrap().unwrap().into_text().unwrap();
        assert_eq!(
            sub.as_str(),
            r#"{"action":"subscribe","trades":["FAKEPACA"],"bars":["FAKEPACA"]}"#
        );
        let unsub = ws.next().await.unwrap().unwrap().into_text().unwrap();
        assert_eq!(
            unsub.as_str(),
            r#"{"action":"unsubscribe","bars":["FAKEPACA"]}"#
        );
        ws.send(Ws::text(concat!(
            r#"[{"T":"t","S":"FAKEPACA","i":1,"x":"V","p":10.5,"s":3,"c":["@"],"t":"2026-12-13T10:00:00Z","z":"C"},"#,
            r#"{"T":"b","S":"FAKEPACA","o":1,"h":2,"l":0.5,"c":1.5,"v":205,"t":"2026-12-13T10:00:00Z","n":16,"vw":1.3},"#,
            r#"{"T":"s","S":"FAKEPACA","sc":"H"}]"#
        )))
        .await
        .unwrap();
        let old_closed = Arc::new(AtomicBool::new(false));
        let flag = old_closed.clone();
        tokio::spawn(async move {
            while let Some(Ok(m)) = ws.next().await {
                if m.is_close() {
                    flag.store(true, Ordering::SeqCst);
                }
            }
        });

        // Connection 2: the old one must already be closed (one-connection limit).
        let (sock, _) = listener.accept().await.unwrap();
        assert!(old_closed.load(Ordering::SeqCst), "old socket still open");
        let mut ws = accept_async(sock).await.unwrap();
        handshake(&mut ws).await;
        let resub = ws.next().await.unwrap().unwrap().into_text().unwrap();
        ws.send(Ws::text(
            r#"[{"T":"subscription","trades":["FAKEPACA"],"quotes":[],"bars":[]}]"#,
        ))
        .await
        .unwrap();
        resub.to_string() // dropping `ws` now simulates a lost connection
    });

    let mut s = MarketStream::connect_with_keys(&url, "K", "S")
        .await
        .unwrap();
    let one = |v: &str| vec![v.to_string()];
    s.subscribe(&Channels {
        trades: one("FAKEPACA"),
        bars: one("FAKEPACA"),
        ..Default::default()
    })
    .await
    .unwrap();
    s.unsubscribe(&Channels {
        bars: one("FAKEPACA"),
        ..Default::default()
    })
    .await
    .unwrap();
    let want = Channels {
        trades: one("FAKEPACA"),
        ..Default::default()
    };
    assert_eq!(s.channels(), &want);

    let batch = s.next().await.unwrap();
    assert!(matches!(&batch[0], Message::Trade(t) if t.symbol == "FAKEPACA" && t.price == 10.5));
    assert!(matches!(&batch[1], Message::Bar(b) if b.volume == 205.0));
    assert!(matches!(&batch[2], Message::Other));

    // No confirmation ever arrived; reconnect must still restore what we asked for.
    s.reconnect().await.unwrap();
    assert!(matches!(&s.next().await.unwrap()[0], Message::Subscription(c) if *c == want));
    assert_eq!(
        server.await.unwrap(),
        r#"{"action":"subscribe","trades":["FAKEPACA"]}"#
    );
    assert!(matches!(s.next().await, Err(Error::Closed | Error::Ws(_))));
}

async fn handshake(ws: &mut tokio_tungstenite::WebSocketStream<tokio::net::TcpStream>) {
    ws.send(Ws::text(r#"[{"T":"success","msg":"connected"}]"#))
        .await
        .unwrap();
    let auth = ws.next().await.unwrap().unwrap().into_text().unwrap();
    assert_eq!(auth.as_str(), r#"{"action":"auth","key":"K","secret":"S"}"#);
    ws.send(Ws::text(r#"[{"T":"success","msg":"authenticated"}]"#))
        .await
        .unwrap();
}

#[tokio::test]
async fn trade_stream_fails_when_trade_updates_not_granted() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("ws://{}/stream", listener.local_addr().unwrap());
    tokio::spawn(async move {
        let (sock, _) = listener.accept().await.unwrap();
        let mut ws = accept_async(sock).await.unwrap();
        ws.next().await.unwrap().unwrap(); // auth
        ws.send(Ws::binary(
            r#"{"stream":"authorization","data":{"status":"authorized","action":"authenticate"}}"#,
        ))
        .await
        .unwrap();
        ws.next().await.unwrap().unwrap(); // listen
        ws.send(Ws::binary(
            r#"{"stream":"listening","data":{"streams":[]}}"#,
        ))
        .await
        .unwrap();
        ws.next().await;
    });
    match TradeStream::connect_with_keys(&url, "K", "S").await {
        Err(Error::Stream(m)) => assert_eq!(m, "trade_updates not granted"),
        other => panic!("{:?}", other.map(|_| ())),
    }
}

#[test]
fn lenient_response_decoding() {
    let acct: Account = serde_json::from_str(r#"{"id":"a","account_number":null,"status":"ACTIVE","currency":"USD","cash":"10","equity":"10","last_equity":"9","buying_power":"20","pattern_day_trader":null}"#).unwrap();
    assert_eq!(acct.account_number, None);
    assert!(!acct.pattern_day_trader);
    let asset: Asset = serde_json::from_str(r#"{"id":"x","class":"us_equity","exchange":"NASDAQ","symbol":"AAPL","name":null,"status":"active","tradable":true,"borrow_status":"easy_to_borrow"}"#).unwrap();
    assert_eq!(asset.borrow_status.as_deref(), Some("easy_to_borrow"));
    assert_eq!(asset.name, "");
}
#[tokio::test]
async fn trade_stream_binary_frames() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("ws://{}/stream", listener.local_addr().unwrap());

    tokio::spawn(async move {
        let (sock, _) = listener.accept().await.unwrap();
        let mut ws = accept_async(sock).await.unwrap();
        ws.next().await.unwrap().unwrap(); // auth
        ws.send(Ws::binary(
            r#"{"stream":"authorization","data":{"status":"authorized","action":"authenticate"}}"#,
        ))
        .await
        .unwrap();
        let listen = ws.next().await.unwrap().unwrap().into_text().unwrap();
        assert_eq!(
            listen.as_str(),
            r#"{"action":"listen","data":{"streams":["trade_updates"]}}"#
        );
        ws.send(Ws::binary(
            r#"{"stream":"listening","data":{"streams":["trade_updates"]}}"#,
        ))
        .await
        .unwrap();
        let update = format!(
            r#"{{"stream":"trade_updates","data":{{"event":"fill","execution_id":"x1","order":{},"position_qty":"0","price":"105.8988475","qty":"1790.86","timestamp":"2022-04-19T17:45:05.024916716Z"}}}}"#,
            include_str!("order.json")
        );
        ws.send(Ws::binary(update)).await.unwrap();
        ws.next().await;
    });

    let mut s = TradeStream::connect_with_keys(&url, "K", "S")
        .await
        .unwrap();
    let u = s.next().await.unwrap();
    assert_eq!(u.event, "fill");
    assert_eq!(u.price.as_deref(), Some("105.8988475"));
    assert_eq!(u.order.symbol, "SOLUSD");
    assert_eq!(u.order.filled_qty, "1790.86");
    s.close().await;
}
