# alpaca-lite

A small async Rust client for [Alpaca](https://alpaca.markets), built on tokio.

It covers the parts most trading bots use: account, orders, positions, assets,
clock, historical bars, latest quotes and trades, the market data stream, and
the order-update stream. That's about 1,200 lines in one crate. The project
that inspired it, [alpaca-rs](https://github.com/joaquinbejar/alpaca-rs), has
about 15,000 lines across four crates.

## Quick start

```rust
use alpaca_lite::{Client, OrderRequest, Side};

#[tokio::main]
async fn main() -> alpaca_lite::Result<()> {
    // Reads APCA_API_KEY_ID and APCA_API_SECRET_KEY. Uses paper trading
    // unless APCA_API_BASE_URL says otherwise.
    let client = Client::from_env()?;

    let account = client.account().await?;
    println!("cash: {}", account.cash);

    let order = client
        .submit_order(&OrderRequest::limit("AAPL", Side::Buy, "1", "150"))
        .await?;
    println!("order {} is {}", order.id, order.status);
    Ok(())
}
```

You can find a longer example, with concurrent requests and both streams, in
`examples/quickstart.rs`:

```sh
APCA_API_KEY_ID=... APCA_API_SECRET_KEY=... cargo run --example quickstart
```

## Streams

There's no background task and no channel. You own the socket and pull
messages from it:

```rust
use alpaca_lite::{stream, Channels, MarketStream, Message};

let mut md = MarketStream::connect(&client, stream::STOCKS_IEX).await?;
md.subscribe(&Channels { trades: vec!["AAPL".into()], ..Default::default() }).await?;
loop {
    match md.next().await {
        Ok(batch) => for m in batch {
            if let Message::Trade(t) = m { println!("{} {}", t.symbol, t.price) }
        },
        Err(_) => md.reconnect().await?, // closes the old socket, logs in, resubscribes
    }
}
```

`reconnect()` closes the old socket before opening a new one, because Alpaca
often allows only one stream connection per account. It then resubscribes to
everything you asked for with `subscribe` and `unsubscribe`, even changes the
server never confirmed. `TradeStream::connect` returns an error if Alpaca
doesn't grant `trade_updates`, so you won't sit on a stream that never sends
fills.

`next()` is cancel-safe, so it works inside `tokio::select!` and
`tokio::time::timeout`. Use a timeout if you want to notice a silent
connection. `TradeStream::connect(&client)` works the same way and gives you
fills, cancels and other order events.

## Design choices

- **One client, one connection pool.** `Client` is cheap to clone (two `Arc`s).
  The auth headers are built once, not on every request.
- **Decoding straight from bytes.** REST responses go from bytes straight into
  your types, with no `String` copy and no `serde_json::Value` step. Stream
  frames are decoded straight into a tagged enum. serde buffers each message
  briefly to read its `T` tag first, which still costs far less than parsing to
  `Value` and cloning it.
- **Exact numbers.** Trading API prices and quantities stay `String`, exactly as
  Alpaca sends them, so nothing gets rounded. Parse them with whatever decimal
  type you like. Market data uses `f64`.
- **Lenient responses.** Response fields such as `side` and `status` are
  strings, and missing or `null` fields fall back to defaults. Alpaca sometimes sends `""`
  or new values, and a strict enum would make the whole response fail.
- **Small dependency tree.** tokio, reqwest (rustls, gzip, HTTP/2),
  tokio-tungstenite, serde and thiserror. No chrono, uuid or url crates.

## Anything else

For an endpoint this crate doesn't wrap, build the request yourself. Auth is
already set:

```rust
use alpaca_lite::Method;
let watchlists: serde_json::Value =
    client.send(client.trading_request(Method::GET, "/v2/watchlists")).await?;
```

## Not included

Broker API, FIX, options and news endpoints, MessagePack, and automatic
retries or rate limiting. Use the raw request above if you need one of them.

## Tests

```sh
cargo test                     # mock HTTP and WebSocket servers speaking Alpaca's format
cargo run --example bad_keys   # hits the real endpoints with fake keys; expects clean auth errors
```
