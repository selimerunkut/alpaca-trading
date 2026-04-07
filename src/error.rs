use serde::Deserialize;

pub type Result<T, E = Error> = std::result::Result<T, E>;

#[derive(Debug, thiserror::Error)]
pub enum Error {
    #[error("http: {0}")]
    Http(#[from] reqwest::Error),
    /// Non-2xx response from Alpaca. `code` is Alpaca's numeric error code, when present.
    #[error("api {status}: {message}")]
    Api {
        status: u16,
        code: Option<u64>,
        message: String,
    },
    #[error("json: {0}")]
    Json(#[from] serde_json::Error),
    /// Boxed: tungstenite's error is large and would bloat every `Result`.
    #[error("websocket: {0}")]
    Ws(Box<tokio_tungstenite::tungstenite::Error>),
    /// Protocol problem on a stream, e.g. failed authentication.
    #[error("stream: {0}")]
    Stream(String),
    #[error("stream closed")]
    Closed,
    #[error("config: {0}")]
    Config(String),
}

impl From<tokio_tungstenite::tungstenite::Error> for Error {
    fn from(e: tokio_tungstenite::tungstenite::Error) -> Self {
        Error::Ws(Box::new(e))
    }
}

impl Error {
    pub(crate) fn api(status: u16, body: &[u8]) -> Self {
        #[derive(Deserialize)]
        struct Body {
            code: Option<u64>,
            message: Option<String>,
        }
        match serde_json::from_slice::<Body>(body) {
            Ok(Body {
                code,
                message: Some(message),
            }) => Error::Api {
                status,
                code,
                message,
            },
            _ => Error::Api {
                status,
                code: None,
                message: String::from_utf8_lossy(body).into_owned(),
            },
        }
    }
}
