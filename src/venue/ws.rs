use std::time::Duration;

use anyhow::{Context, Result};
use futures_util::{SinkExt, StreamExt};
use serde::Deserialize;
use tokio::sync::mpsc;
use tokio_tungstenite::{connect_async, tungstenite::Message};
use tracing::{debug, info, warn};

use super::book::{BookTicker, DepthSnapshot, DepthUpdate};

#[derive(Clone, Debug)]
pub enum MarketDataEvent {
    Connected,
    Snapshot(DepthSnapshot),
    Depth(DepthUpdate),
    Quote(BookTicker),
    Trade(TradeEvent),
    Resync(String),
    Disconnected(String),
}

#[derive(Clone, Debug, Deserialize)]
pub struct TradeEvent {
    #[serde(rename = "E")]
    pub event_time_ms: Option<u64>,
    #[serde(rename = "s")]
    pub symbol: String,
    #[serde(rename = "t")]
    pub ordinal: Option<u64>,
    #[serde(rename = "L")]
    pub log_index: Option<u64>,
    #[serde(rename = "p")]
    pub price: String,
    #[serde(rename = "q")]
    pub quantity: String,
    #[serde(rename = "T")]
    pub trade_time_ms: Option<u64>,
    #[serde(rename = "m")]
    pub buyer_is_maker: bool,
}

pub async fn run_market_data_stream(
    ws_url: String,
    target: String,
    sender: mpsc::Sender<MarketDataEvent>,
    mut shutdown: tokio::sync::watch::Receiver<bool>,
) {
    let mut backoff = Duration::from_secs(1);
    loop {
        if *shutdown.borrow() {
            return;
        }
        match connect_async(&ws_url).await {
            Ok((mut socket, _)) => {
                info!(url = %ws_url, "market-data WebSocket connected");
                let subscriptions = serde_json::json!({
                    "method": "SUBSCRIBE",
                    "params": [
                        format!("{target}@bookTicker"),
                        format!("{target}@depth@100ms"),
                        format!("{target}@trade"),
                    ],
                    "id": 1,
                });
                if let Err(error) = socket
                    .send(Message::Text(subscriptions.to_string().into()))
                    .await
                {
                    warn!(%error, "failed to subscribe to market data");
                    continue;
                }
                if sender.send(MarketDataEvent::Connected).await.is_err() {
                    return;
                }
                backoff = Duration::from_secs(1);

                let disconnect_reason = loop {
                    tokio::select! {
                        changed = shutdown.changed() => {
                            if changed.is_ok() && *shutdown.borrow() {
                                let _ = socket.close(None).await;
                                return;
                            }
                        }
                        frame = socket.next() => {
                            match frame {
                                Some(Ok(Message::Text(text))) => {
                                    match parse_frame(&text) {
                                        Ok(Some(event)) => {
                                            if sender.send(event).await.is_err() {
                                                return;
                                            }
                                        }
                                        Ok(None) => debug!(frame = %text, "ignored market-data control frame"),
                                        Err(error) => warn!(%error, frame = %text, "invalid market-data frame"),
                                    }
                                }
                                Some(Ok(Message::Ping(payload))) => {
                                    if let Err(error) = socket.send(Message::Pong(payload)).await {
                                        break error.to_string();
                                    }
                                }
                                Some(Ok(Message::Close(reason))) => break format!("server closed: {reason:?}"),
                                Some(Ok(_)) => {}
                                Some(Err(error)) => break error.to_string(),
                                None => break "stream ended".to_string(),
                            }
                        }
                    }
                };

                if sender
                    .send(MarketDataEvent::Disconnected(disconnect_reason.clone()))
                    .await
                    .is_err()
                {
                    return;
                }
                warn!(reason = %disconnect_reason, "market-data WebSocket disconnected");
            }
            Err(error) => warn!(%error, "market-data WebSocket connection failed"),
        }

        tokio::select! {
            changed = shutdown.changed() => {
                if changed.is_ok() && *shutdown.borrow() {
                    return;
                }
            }
            _ = tokio::time::sleep(backoff) => {}
        }
        backoff = (backoff * 2).min(Duration::from_secs(10));
    }
}

pub fn parse_frame(text: &str) -> Result<Option<MarketDataEvent>> {
    let value: serde_json::Value = serde_json::from_str(text).context("invalid JSON")?;
    let payload = value
        .get("data")
        .filter(|_| value.get("stream").is_some())
        .unwrap_or(&value);

    if payload.get("result").is_some() || payload.get("error").is_some() {
        return Ok(None);
    }
    let event_type = payload.get("e").and_then(|value| value.as_str());
    match event_type {
        Some("depthSnapshot") => Ok(Some(MarketDataEvent::Snapshot(
            serde_json::from_value(payload.clone()).context("invalid depthSnapshot")?,
        ))),
        Some("depthUpdate") => Ok(Some(MarketDataEvent::Depth(
            serde_json::from_value(payload.clone()).context("invalid depthUpdate")?,
        ))),
        Some("trade") => Ok(Some(MarketDataEvent::Trade(
            serde_json::from_value(payload.clone()).context("invalid trade")?,
        ))),
        Some("resync") => Ok(Some(MarketDataEvent::Resync(
            payload
                .get("reason")
                .and_then(|value| value.as_str())
                .unwrap_or("venue requested resync")
                .to_string(),
        ))),
        Some(_) => Ok(None),
        None if payload.get("u").is_some()
            && payload.get("b").is_some()
            && payload.get("a").is_some() =>
        {
            Ok(Some(MarketDataEvent::Quote(
                serde_json::from_value(payload.clone()).context("invalid bookTicker")?,
            )))
        }
        None => Ok(None),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_empty_book_ticker_without_event_field() {
        let event = parse_frame(r#"{"A":"0","B":"0","a":"0","b":"0","s":"gbpusd","u":3}"#)
            .unwrap()
            .unwrap();
        assert!(matches!(event, MarketDataEvent::Quote(_)));
    }

    #[test]
    fn parses_combined_depth_snapshot() {
        let event = parse_frame(
            r#"{"stream":"gbpusd@depth@100ms","data":{"e":"depthSnapshot","E":1,"s":"gbpusd","lastUpdateId":2,"bids":[],"asks":[]}}"#,
        )
        .unwrap()
        .unwrap();
        assert!(matches!(
            event,
            MarketDataEvent::Snapshot(DepthSnapshot {
                last_update_id: 2,
                ..
            })
        ));
    }
}
