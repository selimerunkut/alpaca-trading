//! Request and response models.
//!
//! Trading API money and quantity fields are kept as `String`, exactly as Alpaca
//! sends them, so no precision is lost. Parse them with the decimal type you like.
//! Response enums (side, status, ...) are also `String`: Alpaca sometimes sends
//! `""` or new values, and a strict enum would make the whole response fail.
//! Missing or `null` fields in account/asset/order/position become defaults.

use serde::{Deserialize, Serialize};

// ---------- trading: responses ----------

#[derive(Debug, Clone, Default, Deserialize)]
#[serde(default)]
pub struct Account {
    #[serde(deserialize_with = "null_as_default")]
    pub id: String,
    pub account_number: Option<String>,
    #[serde(deserialize_with = "null_as_default")]
    pub status: String,
    #[serde(deserialize_with = "null_as_default")]
    pub currency: String,
    #[serde(deserialize_with = "null_as_default")]
    pub cash: String,
    #[serde(deserialize_with = "null_as_default")]
    pub equity: String,
    #[serde(deserialize_with = "null_as_default")]
    pub last_equity: String,
    pub portfolio_value: Option<String>,
    #[serde(deserialize_with = "null_as_default")]
    pub buying_power: String,
    pub daytrading_buying_power: Option<String>,
    pub regt_buying_power: Option<String>,
    pub non_marginable_buying_power: Option<String>,
    pub long_market_value: Option<String>,
    pub short_market_value: Option<String>,
    pub initial_margin: Option<String>,
    pub maintenance_margin: Option<String>,
    pub multiplier: Option<String>,
    pub daytrade_count: Option<i64>,
    #[serde(deserialize_with = "null_as_default")]
    pub pattern_day_trader: bool,
    #[serde(deserialize_with = "null_as_default")]
    pub trading_blocked: bool,
    #[serde(deserialize_with = "null_as_default")]
    pub account_blocked: bool,
    #[serde(deserialize_with = "null_as_default")]
    pub shorting_enabled: bool,
    pub created_at: Option<String>,
}

#[derive(Debug, Clone, Deserialize)]
pub struct Clock {
    pub timestamp: String,
    pub is_open: bool,
    pub next_open: String,
    pub next_close: String,
}

#[derive(Debug, Clone, Default, Deserialize)]
#[serde(default)]
pub struct Asset {
    #[serde(deserialize_with = "null_as_default")]
    pub id: String,
    #[serde(deserialize_with = "null_as_default")]
    pub class: String,
    #[serde(deserialize_with = "null_as_default")]
    pub exchange: String,
    #[serde(deserialize_with = "null_as_default")]
    pub symbol: String,
    #[serde(deserialize_with = "null_as_default")]
    pub name: String,
    #[serde(deserialize_with = "null_as_default")]
    pub status: String,
    #[serde(deserialize_with = "null_as_default")]
    pub tradable: bool,
    #[serde(deserialize_with = "null_as_default")]
    pub marginable: bool,
    #[serde(deserialize_with = "null_as_default")]
    pub shortable: bool,
    #[serde(deserialize_with = "null_as_default")]
    pub easy_to_borrow: bool,
    /// Newer field, e.g. `easy_to_borrow`; may replace the bool above.
    pub borrow_status: Option<String>,
    #[serde(deserialize_with = "null_as_default")]
    pub fractionable: bool,
}

#[derive(Debug, Clone, Default, Deserialize)]
#[serde(default)]
pub struct Order {
    #[serde(deserialize_with = "null_as_default")]
    pub id: String,
    #[serde(deserialize_with = "null_as_default")]
    pub client_order_id: String,
    #[serde(deserialize_with = "null_as_default")]
    pub created_at: String,
    pub updated_at: Option<String>,
    pub submitted_at: Option<String>,
    pub filled_at: Option<String>,
    pub expired_at: Option<String>,
    pub canceled_at: Option<String>,
    pub failed_at: Option<String>,
    pub replaced_at: Option<String>,
    pub replaced_by: Option<String>,
    pub replaces: Option<String>,
    #[serde(deserialize_with = "null_as_default")]
    pub asset_id: String,
    #[serde(deserialize_with = "null_as_default")]
    pub symbol: String,
    #[serde(deserialize_with = "null_as_default")]
    pub asset_class: String,
    pub notional: Option<String>,
    pub qty: Option<String>,
    #[serde(deserialize_with = "null_as_default")]
    pub filled_qty: String,
    pub filled_avg_price: Option<String>,
    #[serde(deserialize_with = "null_as_default")]
    pub order_class: String,
    #[serde(rename = "type")]
    #[serde(deserialize_with = "null_as_default")]
    pub order_type: String,
    #[serde(deserialize_with = "null_as_default")]
    pub side: String,
    #[serde(deserialize_with = "null_as_default")]
    pub time_in_force: String,
    pub limit_price: Option<String>,
    pub stop_price: Option<String>,
    pub trail_price: Option<String>,
    pub trail_percent: Option<String>,
    pub hwm: Option<String>,
    #[serde(deserialize_with = "null_as_default")]
    pub status: String,
    #[serde(deserialize_with = "null_as_default")]
    pub extended_hours: bool,
    pub legs: Option<Vec<Order>>,
}

#[derive(Debug, Clone, Default, Deserialize)]
#[serde(default)]
pub struct Position {
    #[serde(deserialize_with = "null_as_default")]
    pub asset_id: String,
    #[serde(deserialize_with = "null_as_default")]
    pub symbol: String,
    #[serde(deserialize_with = "null_as_default")]
    pub exchange: String,
    #[serde(deserialize_with = "null_as_default")]
    pub asset_class: String,
    #[serde(deserialize_with = "null_as_default")]
    pub avg_entry_price: String,
    #[serde(deserialize_with = "null_as_default")]
    pub qty: String,
    pub qty_available: Option<String>,
    #[serde(deserialize_with = "null_as_default")]
    pub side: String,
    pub market_value: Option<String>,
    #[serde(deserialize_with = "null_as_default")]
    pub cost_basis: String,
    pub unrealized_pl: Option<String>,
    pub unrealized_plpc: Option<String>,
    pub unrealized_intraday_pl: Option<String>,
    pub unrealized_intraday_plpc: Option<String>,
    pub current_price: Option<String>,
    pub lastday_price: Option<String>,
    pub change_today: Option<String>,
}

/// One entry of a bulk response (cancel all orders / close all positions).
/// `id` is set for orders, `symbol` for positions. `body` is the raw result.
#[derive(Debug, Clone, Deserialize)]
pub struct BulkResult {
    pub id: Option<String>,
    pub symbol: Option<String>,
    pub status: u16,
    pub body: Option<serde_json::Value>,
}

// ---------- trading: requests ----------

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum Side {
    Buy,
    Sell,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum OrderType {
    Market,
    Limit,
    Stop,
    StopLimit,
    TrailingStop,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum TimeInForce {
    Day,
    Gtc,
    Opg,
    Cls,
    Ioc,
    Fok,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum OrderClass {
    Simple,
    Bracket,
    Oco,
    Oto,
}

#[derive(Debug, Clone, Serialize)]
pub struct TakeProfit {
    pub limit_price: String,
}

#[derive(Debug, Clone, Serialize)]
pub struct StopLoss {
    pub stop_price: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub limit_price: Option<String>,
}

/// Body of `POST /v2/orders`. Use [`OrderRequest::market`] or
/// [`OrderRequest::limit`], then set any other public field.
#[derive(Debug, Clone, Serialize)]
pub struct OrderRequest {
    pub symbol: String,
    pub side: Side,
    #[serde(rename = "type")]
    pub order_type: OrderType,
    pub time_in_force: TimeInForce,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub qty: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub notional: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub limit_price: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub stop_price: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub trail_price: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub trail_percent: Option<String>,
    #[serde(skip_serializing_if = "std::ops::Not::not")]
    pub extended_hours: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub client_order_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub order_class: Option<OrderClass>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub take_profit: Option<TakeProfit>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub stop_loss: Option<StopLoss>,
}

impl OrderRequest {
    /// Day market order for `qty` units.
    pub fn market(symbol: impl Into<String>, side: Side, qty: impl Into<String>) -> Self {
        Self {
            symbol: symbol.into(),
            side,
            order_type: OrderType::Market,
            time_in_force: TimeInForce::Day,
            qty: Some(qty.into()),
            notional: None,
            limit_price: None,
            stop_price: None,
            trail_price: None,
            trail_percent: None,
            extended_hours: false,
            client_order_id: None,
            order_class: None,
            take_profit: None,
            stop_loss: None,
        }
    }

    /// Day limit order for `qty` units at `price`.
    pub fn limit(
        symbol: impl Into<String>,
        side: Side,
        qty: impl Into<String>,
        price: impl Into<String>,
    ) -> Self {
        Self {
            order_type: OrderType::Limit,
            limit_price: Some(price.into()),
            ..Self::market(symbol, side, qty)
        }
    }
}

/// Body of `PATCH /v2/orders/{id}`.
#[derive(Debug, Clone, Default, Serialize)]
pub struct ReplaceOrder {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub qty: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub time_in_force: Option<TimeInForce>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub limit_price: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub stop_price: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub trail: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub client_order_id: Option<String>,
}

/// Query for `GET /v2/orders`. Borrowed strings: no allocation to build it.
#[derive(Debug, Clone, Default, Serialize)]
pub struct OrdersQuery<'a> {
    /// `open` (API default), `closed` or `all`.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub status: Option<&'a str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub limit: Option<u32>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub after: Option<&'a str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub until: Option<&'a str>,
    /// `asc` or `desc`.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub direction: Option<&'a str>,
    #[serde(skip_serializing_if = "std::ops::Not::not")]
    pub nested: bool,
    /// Comma-separated symbols.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub symbols: Option<&'a str>,
}

/// Query for `GET /v2/assets`.
#[derive(Debug, Clone, Default, Serialize)]
pub struct AssetsQuery<'a> {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub status: Option<&'a str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub asset_class: Option<&'a str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub exchange: Option<&'a str>,
}

// ---------- market data ----------
// Field names follow Alpaca's one-letter keys. Sizes and volumes are `f64`
// because crypto uses fractional sizes. `symbol` is filled on stream messages
// and empty on REST responses (there the symbol is the map key).

#[derive(Debug, Clone, Deserialize)]
pub struct Bar {
    #[serde(rename = "S", default)]
    pub symbol: String,
    #[serde(rename = "t")]
    pub time: String,
    #[serde(rename = "o")]
    pub open: f64,
    #[serde(rename = "h")]
    pub high: f64,
    #[serde(rename = "l")]
    pub low: f64,
    #[serde(rename = "c")]
    pub close: f64,
    #[serde(rename = "v")]
    pub volume: f64,
    #[serde(rename = "n", default)]
    pub trade_count: u64,
    #[serde(rename = "vw", default)]
    pub vwap: f64,
}

#[derive(Debug, Clone, Deserialize)]
pub struct Trade {
    #[serde(rename = "S", default)]
    pub symbol: String,
    #[serde(rename = "t")]
    pub time: String,
    #[serde(rename = "p")]
    pub price: f64,
    #[serde(rename = "s")]
    pub size: f64,
    #[serde(rename = "i", default)]
    pub id: u64,
    #[serde(rename = "x", default)]
    pub exchange: String,
    #[serde(rename = "c", default)]
    pub conditions: Vec<String>,
    #[serde(rename = "z", default)]
    pub tape: String,
    /// Crypto only: taker side, `B` or `S`.
    #[serde(rename = "tks", default)]
    pub taker_side: String,
}

#[derive(Debug, Clone, Deserialize)]
pub struct Quote {
    #[serde(rename = "S", default)]
    pub symbol: String,
    #[serde(rename = "t")]
    pub time: String,
    #[serde(rename = "bp")]
    pub bid_price: f64,
    #[serde(rename = "bs")]
    pub bid_size: f64,
    #[serde(rename = "ap")]
    pub ask_price: f64,
    #[serde(rename = "as")]
    pub ask_size: f64,
    #[serde(rename = "bx", default)]
    pub bid_exchange: String,
    #[serde(rename = "ax", default)]
    pub ask_exchange: String,
    #[serde(rename = "c", default)]
    pub conditions: Vec<String>,
    #[serde(rename = "z", default)]
    pub tape: String,
}

/// Query for historical bars (stocks and crypto).
#[derive(Debug, Clone, Default, Serialize)]
pub struct BarsQuery<'a> {
    /// Comma-separated, e.g. `"AAPL,MSFT"` or `"BTC/USD"`.
    pub symbols: &'a str,
    /// e.g. `"1Min"`, `"15Min"`, `"1Hour"`, `"1Day"`.
    pub timeframe: &'a str,
    /// RFC 3339 or `YYYY-MM-DD`.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub start: Option<&'a str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub end: Option<&'a str>,
    /// Max data points per page (1..=10000).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub limit: Option<u32>,
    /// Stocks only: `iex`, `sip`, ...
    #[serde(skip_serializing_if = "Option::is_none")]
    pub feed: Option<&'a str>,
    /// Stocks only: `raw`, `split`, `dividend`, `all`.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub adjustment: Option<&'a str>,
    /// `asc` or `desc`.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub sort: Option<&'a str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub page_token: Option<&'a str>,
}

#[derive(Debug, Clone, Deserialize)]
pub struct BarsPage {
    /// Alpaca sends `null` here when there is no data.
    #[serde(default, deserialize_with = "null_as_default")]
    pub bars: std::collections::HashMap<String, Vec<Bar>>,
    pub next_page_token: Option<String>,
}

fn null_as_default<'de, D, T>(d: D) -> Result<T, D::Error>
where
    D: serde::Deserializer<'de>,
    T: Default + Deserialize<'de>,
{
    Ok(Option::<T>::deserialize(d)?.unwrap_or_default())
}
