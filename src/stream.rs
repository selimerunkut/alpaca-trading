//! WebSocket streams: real-time market data and account trade updates.
//!
//! No background task and no channel: you own the socket and pull messages with
//! `next().await`. That keeps latency and memory minimal and makes back-pressure
//! explicit. `next()` is cancel-safe, so it works inside `tokio::select!` and
//! `tokio::time::timeout`.
//!
//! On any error, call `reconnect()`. It logs in again and restores the current
//! subscriptions. Add your own backoff between attempts.

use std::time::Duration;

use futures_util::{SinkExt, StreamExt};
use serde::{Deserialize, Serialize};
use tokio::{net::TcpStream, time::timeout};
use tokio_tungstenite::{
    MaybeTlsStream, WebSocketStream, connect_async,
    tungstenite::{Bytes, Message as WsMessage},
};

use crate::{Client, error::*, types::*};

pub const STOCKS_IEX: &str = "wss://stream.data.alpaca.markets/v2/iex";
pub const STOCKS_SIP: &str = "wss://stream.data.alpaca.markets/v2/sip";
/// Always-on test feed. Subscribe to the symbol `FAKEPACA`.
pub const STOCKS_TEST: &str = "wss://stream.data.alpaca.markets/v2/test";
pub const CRYPTO_US: &str = "wss://stream.data.alpaca.markets/v1beta3/crypto/us";

const HANDSHAKE_TIMEOUT: Duration = Duration::from_secs(10);

type Ws = WebSocketStream<MaybeTlsStream<TcpStream>>;

// ---------- market data ----------

/// Symbols per channel. Use `"*"` for all symbols.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", default)]
pub struct Channels {
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub trades: Vec<String>,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub quotes: Vec<String>,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub bars: Vec<String>,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub updated_bars: Vec<String>,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub daily_bars: Vec<String>,
}

impl Channels {
    pub fn is_empty(&self) -> bool {
        self.trades.is_empty()
            && self.quotes.is_empty()
            && self.bars.is_empty()
            && self.updated_bars.is_empty()
            && self.daily_bars.is_empty()
    }
}

/// One market data message. Decoded in a single pass, straight from the frame.
#[derive(Debug, Clone, Deserialize)]
#[serde(tag = "T")]
pub enum Message {
    #[serde(rename = "t")]
    Trade(Trade),
    #[serde(rename = "q")]
    Quote(Quote),
    #[serde(rename = "b")]
    Bar(Bar),
    #[serde(rename = "u")]
    UpdatedBar(Bar),
    #[serde(rename = "d")]
    DailyBar(Bar),
    /// Your full, current subscription list (sent after every (un)subscribe).
    #[serde(rename = "subscription")]
    Subscription(Channels),
    #[serde(rename = "success")]
    Success { msg: String },
    #[serde(rename = "error")]
    Error { code: u16, msg: String },
    /// Any message type this crate does not model (statuses, LULDs, ...).
    #[serde(other)]
    Other,
}

pub struct MarketStream {
    ws: Ws,
    url: String,
    key: String,
    secret: String,
    channels: Channels,
}

impl MarketStream {
    /// Connects and authenticates with the client's keys. `url` is e.g. [`STOCKS_IEX`].
    pub async fn connect(client: &Client, url: &str) -> Result<Self> {
        let c = client.config();
        Self::connect_with_keys(url, &c.key, &c.secret).await
    }

    pub async fn connect_with_keys(url: &str, key: &str, secret: &str) -> Result<Self> {
        Ok(Self {
            ws: Self::open(url, key, secret).await?,
            url: url.into(),
            key: key.into(),
            secret: secret.into(),
            channels: Channels::default(),
        })
    }

    async fn open(url: &str, key: &str, secret: &str) -> Result<Ws> {
        let handshake = async {
            let (mut ws, _) = connect_async(url).await?;
            expect_success(&mut ws, "connected").await?;
            send_json(
                &mut ws,
                &Auth {
                    action: "auth",
                    key,
                    secret,
                },
            )
            .await?;
            expect_success(&mut ws, "authenticated").await?;
            Ok(ws)
        };
        timeout(HANDSHAKE_TIMEOUT, handshake)
            .await
            .map_err(|_| Error::Stream("handshake timed out".into()))?
    }

    /// Adds channels. The server confirms with a [`Message::Subscription`] in `next()`.
    pub async fn subscribe(&mut self, channels: &Channels) -> Result<()> {
        send_json(
            &mut self.ws,
            &Action {
                action: "subscribe",
                channels,
            },
        )
        .await
    }

    pub async fn unsubscribe(&mut self, channels: &Channels) -> Result<()> {
        send_json(
            &mut self.ws,
            &Action {
                action: "unsubscribe",
                channels,
            },
        )
        .await
    }

    /// The subscription list last confirmed by the server.
    pub fn channels(&self) -> &Channels {
        &self.channels
    }

    /// Next batch of messages (Alpaca packs several into one frame). Cancel-safe.
    pub async fn next(&mut self) -> Result<Vec<Message>> {
        let frame = read_frame(&mut self.ws).await?;
        let msgs: Vec<Message> = serde_json::from_slice(&frame)?;
        for m in &msgs {
            if let Message::Subscription(ch) = m {
                self.channels = ch.clone();
            }
        }
        Ok(msgs)
    }

    /// Opens a fresh connection and restores the confirmed subscriptions.
    pub async fn reconnect(&mut self) -> Result<()> {
        self.ws = Self::open(&self.url, &self.key, &self.secret).await?;
        if !self.channels.is_empty() {
            let channels = self.channels.clone();
            self.subscribe(&channels).await?;
        }
        Ok(())
    }

    pub async fn close(mut self) -> Result<()> {
        Ok(self.ws.close(None).await?)
    }
}

async fn expect_success(ws: &mut Ws, want: &str) -> Result<()> {
    loop {
        let frame = read_frame(ws).await?;
        for m in serde_json::from_slice::<Vec<Message>>(&frame)? {
            match m {
                Message::Success { msg } if msg == want => return Ok(()),
                Message::Error { code, msg } => return Err(Error::Stream(format!("{code} {msg}"))),
                _ => {}
            }
        }
    }
}

// ---------- trade updates ----------

/// One event on the `trade_updates` stream (fill, partial_fill, canceled, ...).
#[derive(Debug, Clone, Deserialize)]
pub struct TradeUpdate {
    pub event: String,
    pub order: Order,
    pub timestamp: Option<String>,
    pub price: Option<String>,
    pub qty: Option<String>,
    pub position_qty: Option<String>,
    pub execution_id: Option<String>,
}

// Short-lived and moved out right away; boxing would only add an allocation.
#[allow(clippy::large_enum_variant)]
#[derive(Deserialize)]
#[serde(tag = "stream", content = "data")]
enum TradeFrame {
    #[serde(rename = "trade_updates")]
    Update(TradeUpdate),
    #[serde(rename = "authorization")]
    Authorization { status: String },
    #[serde(rename = "listening")]
    Listening {},
    #[serde(other)]
    Other,
}

/// Order and fill events for your account.
pub struct TradeStream {
    ws: Ws,
    url: String,
    key: String,
    secret: String,
}

impl TradeStream {
    /// Uses the client's keys and trading URL (`https://x` -> `wss://x/stream`).
    pub async fn connect(client: &Client) -> Result<Self> {
        let c = client.config();
        let url = format!("{}/stream", c.trading_url.replacen("http", "ws", 1));
        Self::connect_with_keys(&url, &c.key, &c.secret).await
    }

    pub async fn connect_with_keys(url: &str, key: &str, secret: &str) -> Result<Self> {
        Ok(Self {
            ws: Self::open(url, key, secret).await?,
            url: url.into(),
            key: key.into(),
            secret: secret.into(),
        })
    }

    async fn open(url: &str, key: &str, secret: &str) -> Result<Ws> {
        #[derive(Serialize)]
        struct Listen {
            action: &'static str,
            data: Streams,
        }
        #[derive(Serialize)]
        struct Streams {
            streams: [&'static str; 1],
        }
        let handshake = async {
            let (mut ws, _) = connect_async(url).await?;
            send_json(
                &mut ws,
                &Auth {
                    action: "auth",
                    key,
                    secret,
                },
            )
            .await?;
            loop {
                match serde_json::from_slice(&read_frame(&mut ws).await?)? {
                    TradeFrame::Authorization { status } if status == "authorized" => break,
                    TradeFrame::Authorization { status } => return Err(Error::Stream(status)),
                    _ => {}
                }
            }
            let listen = Listen {
                action: "listen",
                data: Streams {
                    streams: ["trade_updates"],
                },
            };
            send_json(&mut ws, &listen).await?;
            loop {
                if let TradeFrame::Listening {} =
                    serde_json::from_slice(&read_frame(&mut ws).await?)?
                {
                    return Ok(ws);
                }
            }
        };
        timeout(HANDSHAKE_TIMEOUT, handshake)
            .await
            .map_err(|_| Error::Stream("handshake timed out".into()))?
    }

    /// Next order event. Cancel-safe.
    pub async fn next(&mut self) -> Result<TradeUpdate> {
        loop {
            match serde_json::from_slice(&read_frame(&mut self.ws).await?)? {
                TradeFrame::Update(u) => return Ok(u),
                TradeFrame::Authorization { status } => return Err(Error::Stream(status)),
                _ => {}
            }
        }
    }

    pub async fn reconnect(&mut self) -> Result<()> {
        self.ws = Self::open(&self.url, &self.key, &self.secret).await?;
        Ok(())
    }

    pub async fn close(mut self) -> Result<()> {
        Ok(self.ws.close(None).await?)
    }
}

// ---------- shared ----------

#[derive(Serialize)]
struct Auth<'a> {
    action: &'static str,
    key: &'a str,
    secret: &'a str,
}

#[derive(Serialize)]
struct Action<'a> {
    action: &'static str,
    #[serde(flatten)]
    channels: &'a Channels,
}

async fn send_json<T: Serialize>(ws: &mut Ws, msg: &T) -> Result<()> {
    let text = serde_json::to_string(msg)?;
    Ok(ws.send(WsMessage::text(text)).await?)
}

/// Next data frame as bytes. Text and binary are both JSON here (the trade
/// stream uses binary frames). Pings are answered by tungstenite while reading.
async fn read_frame(ws: &mut Ws) -> Result<Bytes> {
    loop {
        match ws.next().await {
            Some(Ok(m @ (WsMessage::Text(_) | WsMessage::Binary(_)))) => return Ok(m.into_data()),
            Some(Ok(WsMessage::Close(_))) | None => return Err(Error::Closed),
            Some(Ok(_)) => continue,
            Some(Err(e)) => return Err(e.into()),
        }
    }
}
