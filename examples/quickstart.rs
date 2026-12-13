//! Run with paper keys:
//! APCA_API_KEY_ID=... APCA_API_SECRET_KEY=... cargo run --example quickstart

use std::time::Duration;

use alpaca_lite::{BarsQuery, Channels, Client, MarketStream, Message, TradeStream, stream};

#[tokio::main(flavor = "current_thread")]
async fn main() -> alpaca_lite::Result<()> {
    let client = Client::from_env()?;

    // Independent requests run concurrently over one connection pool.
    let (clock, account, quotes) = tokio::try_join!(
        client.clock(),
        client.account(),
        client.stock_latest_quotes("AAPL,MSFT", Some("iex")),
    )?;
    println!("market open: {}, cash: {}", clock.is_open, account.cash);
    for (sym, q) in &quotes {
        println!("{sym}: bid {} ask {}", q.bid_price, q.ask_price);
    }

    let q = BarsQuery {
        symbols: "AAPL",
        timeframe: "1Day",
        start: Some("2026-11-01"),
        feed: Some("iex"),
        ..Default::default()
    };
    let bars = client.stock_bars_all(&q).await?;
    println!("AAPL daily bars: {}", bars.get("AAPL").map_or(0, Vec::len));

    // Order events in the background.
    let mut trades = TradeStream::connect(&client).await?;
    tokio::spawn(async move {
        while let Ok(u) = trades.next().await {
            println!("order {} {}: {}", u.order.symbol, u.order.id, u.event);
        }
    });

    // Test market data feed (works outside market hours).
    let mut md = MarketStream::connect(&client, stream::STOCKS_TEST).await?;
    md.subscribe(&Channels {
        trades: vec!["FAKEPACA".into()],
        quotes: vec!["FAKEPACA".into()],
        ..Default::default()
    })
    .await?;
    let mut left = 5;
    while left > 0 {
        let batch = match tokio::time::timeout(Duration::from_secs(30), md.next()).await {
            Ok(Ok(batch)) => batch,
            Ok(Err(e)) => {
                eprintln!("stream error: {e}, reconnecting");
                tokio::time::sleep(Duration::from_secs(1)).await;
                md.reconnect().await?;
                continue;
            }
            Err(_) => {
                eprintln!("no data for 30s");
                break;
            }
        };
        for m in batch {
            match m {
                Message::Trade(t) => println!("trade {} {} x {}", t.symbol, t.price, t.size),
                Message::Quote(q) => {
                    println!("quote {} {} / {}", q.symbol, q.bid_price, q.ask_price)
                }
                Message::Subscription(ch) => println!("subscribed: {ch:?}"),
                _ => continue,
            }
            left -= 1;
        }
    }
    md.close().await;
    Ok(())
}
