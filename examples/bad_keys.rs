//! Checks real Alpaca endpoints reject bad keys cleanly (no account needed).
use alpaca_lite::{Client, MarketStream, TradeStream, stream};

#[tokio::main(flavor = "current_thread")]
async fn main() {
    let c = Client::paper("PKBADKEY000000000000", "badsecret").unwrap();
    println!("rest account:  {:?}", c.account().await.map(|_| ()));
    println!(
        "rest bars:     {:?}",
        c.stock_latest_quotes("AAPL", Some("iex")).await.map(|_| ())
    );
    println!(
        "market stream: {:?}",
        MarketStream::connect(&c, stream::STOCKS_TEST)
            .await
            .map(|_| ())
    );
    println!(
        "crypto stream: {:?}",
        MarketStream::connect(&c, stream::CRYPTO_US)
            .await
            .map(|_| ())
    );
    println!(
        "trade stream:  {:?}",
        TradeStream::connect(&c).await.map(|_| ())
    );
}
