use std::{borrow::Cow, collections::HashMap, fmt, sync::Arc, time::Duration};

use reqwest::{
    Method, RequestBuilder,
    header::{HeaderMap, HeaderValue},
};
use serde::{Serialize, de::DeserializeOwned};

use crate::{error::*, types::*};

pub const PAPER_URL: &str = "https://paper-api.alpaca.markets";
pub const LIVE_URL: &str = "https://api.alpaca.markets";
pub const DATA_URL: &str = "https://data.alpaca.markets";

/// REST client for the Trading and Market Data APIs.
///
/// Cheap to clone (two `Arc`s). Share one instance across tasks so all of them
/// reuse the same connection pool.
#[derive(Clone)]
pub struct Client {
    http: reqwest::Client,
    cfg: Arc<Config>,
}

pub(crate) struct Config {
    pub(crate) key: String,
    pub(crate) secret: String,
    pub(crate) trading_url: String,
    data_url: String,
}

impl fmt::Debug for Client {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Client")
            .field("trading_url", &self.cfg.trading_url)
            .field("data_url", &self.cfg.data_url)
            .finish_non_exhaustive() // never print keys
    }
}

impl Client {
    pub fn paper(key: impl Into<String>, secret: impl Into<String>) -> Result<Self> {
        Self::with_urls(key, secret, PAPER_URL, DATA_URL)
    }

    pub fn live(key: impl Into<String>, secret: impl Into<String>) -> Result<Self> {
        Self::with_urls(key, secret, LIVE_URL, DATA_URL)
    }

    /// Reads `APCA_API_KEY_ID`, `APCA_API_SECRET_KEY` and optionally
    /// `APCA_API_BASE_URL` (default: paper) and `APCA_API_DATA_URL`.
    pub fn from_env() -> Result<Self> {
        let var = |k: &str| std::env::var(k).map_err(|_| Error::Config(format!("{k} not set")));
        Self::with_urls(
            var("APCA_API_KEY_ID")?,
            var("APCA_API_SECRET_KEY")?,
            var("APCA_API_BASE_URL").unwrap_or_else(|_| PAPER_URL.into()),
            var("APCA_API_DATA_URL").unwrap_or_else(|_| DATA_URL.into()),
        )
    }

    /// Custom base URLs (sandbox, proxies, local test servers).
    pub fn with_urls(
        key: impl Into<String>,
        secret: impl Into<String>,
        trading_url: impl Into<String>,
        data_url: impl Into<String>,
    ) -> Result<Self> {
        let (key, secret) = (key.into(), secret.into());
        let header = |v: &str| {
            let mut h = HeaderValue::from_str(v)
                .map_err(|_| Error::Config("API key contains invalid characters".into()))?;
            h.set_sensitive(true);
            Ok::<_, Error>(h)
        };
        // Auth headers are built once here, not on every request.
        let mut headers = HeaderMap::with_capacity(2);
        headers.insert("APCA-API-KEY-ID", header(&key)?);
        headers.insert("APCA-API-SECRET-KEY", header(&secret)?);

        let http = reqwest::Client::builder()
            .default_headers(headers)
            .user_agent(concat!("alpaca-lite/", env!("CARGO_PKG_VERSION")))
            .connect_timeout(Duration::from_secs(10))
            .timeout(Duration::from_secs(30))
            .tcp_nodelay(true)
            .pool_idle_timeout(Duration::from_secs(90))
            .build()?;

        let trim = |s: String| s.trim_end_matches('/').to_owned();
        Ok(Self {
            http,
            cfg: Arc::new(Config {
                key,
                secret,
                trading_url: trim(trading_url.into()),
                data_url: trim(data_url.into()),
            }),
        })
    }

    pub(crate) fn config(&self) -> &Config {
        &self.cfg
    }

    // ---------- raw access (for endpoints not wrapped below) ----------

    /// Request to the Trading API, with auth headers already set.
    pub fn trading_request(&self, method: Method, path: &str) -> RequestBuilder {
        self.http
            .request(method, format!("{}{path}", self.cfg.trading_url))
    }

    /// GET request to the Market Data API, with auth headers already set.
    pub fn data_request(&self, path: &str) -> RequestBuilder {
        self.http.get(format!("{}{path}", self.cfg.data_url))
    }

    /// Sends a request and decodes the JSON body straight from the response bytes.
    /// Use `T = ()` for endpoints that return no body.
    pub async fn send<T: DeserializeOwned>(&self, req: RequestBuilder) -> Result<T> {
        let resp = req.send().await?;
        let status = resp.status();
        let body = resp.bytes().await?;
        if !status.is_success() {
            return Err(Error::api(status.as_u16(), &body));
        }
        let body: &[u8] = if body.is_empty() { b"null" } else { &body };
        Ok(serde_json::from_slice(body)?)
    }

    async fn get<T: DeserializeOwned>(&self, path: &str) -> Result<T> {
        self.send(self.trading_request(Method::GET, path)).await
    }

    // ---------- trading ----------

    pub async fn account(&self) -> Result<Account> {
        self.get("/v2/account").await
    }

    pub async fn clock(&self) -> Result<Clock> {
        self.get("/v2/clock").await
    }

    pub async fn assets(&self, q: &AssetsQuery<'_>) -> Result<Vec<Asset>> {
        self.send(self.trading_request(Method::GET, "/v2/assets").query(q))
            .await
    }

    /// `symbol_or_id` may be `"AAPL"`, `"BTC/USD"` or an asset UUID.
    pub async fn asset(&self, symbol_or_id: &str) -> Result<Asset> {
        self.get(&format!("/v2/assets/{}", seg(symbol_or_id))).await
    }

    pub async fn submit_order(&self, order: &OrderRequest) -> Result<Order> {
        self.send(self.trading_request(Method::POST, "/v2/orders").json(order))
            .await
    }

    pub async fn orders(&self, q: &OrdersQuery<'_>) -> Result<Vec<Order>> {
        self.send(self.trading_request(Method::GET, "/v2/orders").query(q))
            .await
    }

    pub async fn order(&self, id: &str) -> Result<Order> {
        self.get(&format!("/v2/orders/{}", seg(id))).await
    }

    pub async fn order_by_client_id(&self, client_order_id: &str) -> Result<Order> {
        let req = self
            .trading_request(Method::GET, "/v2/orders:by_client_order_id")
            .query(&[("client_order_id", client_order_id)]);
        self.send(req).await
    }

    pub async fn replace_order(&self, id: &str, change: &ReplaceOrder) -> Result<Order> {
        let path = format!("/v2/orders/{}", seg(id));
        self.send(self.trading_request(Method::PATCH, &path).json(change))
            .await
    }

    pub async fn cancel_order(&self, id: &str) -> Result<()> {
        let path = format!("/v2/orders/{}", seg(id));
        self.send(self.trading_request(Method::DELETE, &path)).await
    }

    pub async fn cancel_all_orders(&self) -> Result<Vec<BulkResult>> {
        self.send(self.trading_request(Method::DELETE, "/v2/orders"))
            .await
    }

    pub async fn positions(&self) -> Result<Vec<Position>> {
        self.get("/v2/positions").await
    }

    pub async fn position(&self, symbol_or_id: &str) -> Result<Position> {
        self.get(&format!("/v2/positions/{}", seg(symbol_or_id)))
            .await
    }

    /// Closes the whole position with a market order.
    pub async fn close_position(&self, symbol_or_id: &str) -> Result<Order> {
        let path = format!("/v2/positions/{}", seg(symbol_or_id));
        self.send(self.trading_request(Method::DELETE, &path)).await
    }

    pub async fn close_all_positions(&self, cancel_orders: bool) -> Result<Vec<BulkResult>> {
        let req = self
            .trading_request(Method::DELETE, "/v2/positions")
            .query(&[("cancel_orders", cancel_orders)]);
        self.send(req).await
    }

    // ---------- market data ----------

    /// One page of historical stock bars. See [`Client::stock_bars_all`].
    pub async fn stock_bars(&self, q: &BarsQuery<'_>) -> Result<BarsPage> {
        self.send(self.data_request("/v2/stocks/bars").query(q))
            .await
    }

    /// One page of historical crypto bars (US location).
    pub async fn crypto_bars(&self, q: &BarsQuery<'_>) -> Result<BarsPage> {
        self.send(self.data_request("/v1beta3/crypto/us/bars").query(q))
            .await
    }

    /// Follows `next_page_token` until done and merges all pages.
    pub async fn stock_bars_all(&self, q: &BarsQuery<'_>) -> Result<HashMap<String, Vec<Bar>>> {
        self.all_pages("/v2/stocks/bars", q).await
    }

    pub async fn crypto_bars_all(&self, q: &BarsQuery<'_>) -> Result<HashMap<String, Vec<Bar>>> {
        self.all_pages("/v1beta3/crypto/us/bars", q).await
    }

    async fn all_pages(&self, path: &str, q: &BarsQuery<'_>) -> Result<HashMap<String, Vec<Bar>>> {
        let mut out: HashMap<String, Vec<Bar>> = HashMap::new();
        let mut token: Option<String> = q.page_token.map(str::to_owned);
        loop {
            let q = BarsQuery {
                page_token: token.as_deref(),
                ..q.clone()
            };
            let page: BarsPage = self.send(self.data_request(path).query(&q)).await?;
            for (sym, bars) in page.bars {
                out.entry(sym).or_default().extend(bars);
            }
            match page.next_page_token {
                Some(t) if !t.is_empty() => token = Some(t),
                _ => return Ok(out),
            }
        }
    }

    /// Latest trade per symbol. `symbols` is comma-separated. `feed`: `None` = account default.
    pub async fn stock_latest_trades(
        &self,
        symbols: &str,
        feed: Option<&str>,
    ) -> Result<HashMap<String, Trade>> {
        self.latest("/v2/stocks/trades/latest", symbols, feed).await
    }

    pub async fn stock_latest_quotes(
        &self,
        symbols: &str,
        feed: Option<&str>,
    ) -> Result<HashMap<String, Quote>> {
        self.latest("/v2/stocks/quotes/latest", symbols, feed).await
    }

    pub async fn crypto_latest_trades(&self, symbols: &str) -> Result<HashMap<String, Trade>> {
        self.latest("/v1beta3/crypto/us/latest/trades", symbols, None)
            .await
    }

    pub async fn crypto_latest_quotes(&self, symbols: &str) -> Result<HashMap<String, Quote>> {
        self.latest("/v1beta3/crypto/us/latest/quotes", symbols, None)
            .await
    }

    async fn latest<T: DeserializeOwned>(
        &self,
        path: &str,
        symbols: &str,
        feed: Option<&str>,
    ) -> Result<HashMap<String, T>> {
        #[derive(Serialize)]
        struct Q<'a> {
            symbols: &'a str,
            #[serde(skip_serializing_if = "Option::is_none")]
            feed: Option<&'a str>,
        }
        // The response is `{"trades": {...}}` or `{"quotes": {...}}`: decode either
        // key directly into the map, without an intermediate `Value`.
        #[derive(serde::Deserialize)]
        #[serde(bound = "T: DeserializeOwned")]
        struct Latest<T> {
            #[serde(alias = "quotes", default = "Option::default")]
            trades: Option<HashMap<String, T>>,
        }
        let body: Latest<T> = self
            .send(self.data_request(path).query(&Q { symbols, feed }))
            .await?;
        Ok(body.trades.unwrap_or_default())
    }
}

/// Percent-encodes one URL path segment (`BTC/USD` -> `BTC%2FUSD`).
/// Borrows when nothing needs encoding, which is the common case.
fn seg(s: &str) -> Cow<'_, str> {
    let keep = |b: u8| b.is_ascii_alphanumeric() || b"-._~".contains(&b);
    if s.bytes().all(keep) {
        return Cow::Borrowed(s);
    }
    let mut out = String::with_capacity(s.len() + 8);
    for b in s.bytes() {
        if keep(b) {
            out.push(b as char);
        } else {
            let _ = fmt::Write::write_fmt(&mut out, format_args!("%{b:02X}"));
        }
    }
    Cow::Owned(out)
}

#[cfg(test)]
mod tests {
    use super::seg;

    #[test]
    fn encodes_path_segments() {
        assert_eq!(seg("AAPL"), "AAPL");
        assert_eq!(seg("BTC/USD"), "BTC%2FUSD");
        assert_eq!(seg("a b"), "a%20b");
    }
}
