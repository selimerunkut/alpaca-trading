//! Small async Alpaca client on tokio: REST (trading + market data) and
//! WebSocket streams (market data + trade updates).
//!
//! ```no_run
//! use alpaca_lite::{Client, OrderRequest, Side};
//!
//! # async fn run() -> alpaca_lite::Result<()> {
//! let client = Client::from_env()?; // APCA_API_KEY_ID / APCA_API_SECRET_KEY, paper by default
//! let account = client.account().await?;
//! println!("cash: {}", account.cash);
//! let order = client.submit_order(&OrderRequest::market("AAPL", Side::Buy, "1")).await?;
//! println!("order {} is {}", order.id, order.status);
//! # Ok(()) }
//! ```

mod client;
mod error;
pub mod stream;
pub mod types;

pub use client::{Client, DATA_URL, LIVE_URL, PAPER_URL};
pub use error::{Error, Result};
pub use reqwest::Method;
pub use stream::{Channels, MarketStream, Message, TradeStream, TradeUpdate};
pub use types::*;
