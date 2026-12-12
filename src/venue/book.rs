use std::collections::BTreeMap;

use rust_decimal::Decimal;
use serde::Deserialize;
use thiserror::Error;

#[derive(Clone, Debug, Deserialize)]
pub struct DepthSnapshot {
    #[serde(rename = "E")]
    pub event_time_ms: Option<u64>,
    #[serde(rename = "lastUpdateId")]
    pub last_update_id: u64,
    pub bids: Vec<Vec<String>>,
    pub asks: Vec<Vec<String>>,
}

#[derive(Clone, Debug, Deserialize)]
pub struct DepthUpdate {
    #[serde(rename = "E")]
    pub event_time_ms: Option<u64>,
    #[serde(rename = "U")]
    pub first_update_id: u64,
    #[serde(rename = "u")]
    pub final_update_id: u64,
    #[serde(rename = "b", default)]
    pub bids: Vec<[String; 2]>,
    #[serde(rename = "a", default)]
    pub asks: Vec<[String; 2]>,
}

#[derive(Clone, Debug, Deserialize)]
pub struct BookTicker {
    #[serde(rename = "E")]
    pub event_time_ms: Option<u64>,
    #[serde(rename = "u")]
    pub update_id: u64,
    #[serde(rename = "b")]
    pub bid_price: String,
    #[serde(rename = "B")]
    pub bid_quantity: String,
    #[serde(rename = "a")]
    pub ask_price: String,
    #[serde(rename = "A")]
    pub ask_quantity: String,
}

#[derive(Debug, Error)]
pub enum BookError {
    #[error("invalid decimal in order book: {0}")]
    InvalidDecimal(String),
    #[error("depth gap: previous update {previous}, received U={first} u={last}")]
    Gap {
        previous: u64,
        first: u64,
        last: u64,
    },
}

#[derive(Clone, Debug, Default)]
pub struct LocalBook {
    bids: BTreeMap<Decimal, Decimal>,
    asks: BTreeMap<Decimal, Decimal>,
    last_update_id: Option<u64>,
    awaiting_first_update: bool,
}

impl LocalBook {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn last_update_id(&self) -> Option<u64> {
        self.last_update_id
    }

    pub fn is_empty(&self) -> bool {
        self.bids.is_empty() && self.asks.is_empty()
    }

    pub fn apply_snapshot(&mut self, snapshot: DepthSnapshot) -> Result<(), BookError> {
        let mut bids = BTreeMap::new();
        let mut asks = BTreeMap::new();
        for level in snapshot.bids {
            insert_level(&mut bids, &level[0], &level[1])?;
        }
        for level in snapshot.asks {
            insert_level(&mut asks, &level[0], &level[1])?;
        }
        self.bids = bids;
        self.asks = asks;
        self.last_update_id = Some(snapshot.last_update_id);
        self.awaiting_first_update = true;
        Ok(())
    }

    pub fn apply_update(&mut self, update: DepthUpdate) -> Result<bool, BookError> {
        let Some(previous) = self.last_update_id else {
            return Ok(false);
        };
        if update.final_update_id <= previous {
            return Ok(false);
        }
        let contiguous = if self.awaiting_first_update {
            update.first_update_id <= previous + 1 && update.final_update_id > previous
        } else {
            update.first_update_id == previous + 1
        };
        if !contiguous {
            self.last_update_id = None;
            self.awaiting_first_update = false;
            self.bids.clear();
            self.asks.clear();
            return Err(BookError::Gap {
                previous,
                first: update.first_update_id,
                last: update.final_update_id,
            });
        }

        for [price, quantity] in update.bids {
            insert_level(&mut self.bids, &price, &quantity)?;
        }
        for [price, quantity] in update.asks {
            insert_level(&mut self.asks, &price, &quantity)?;
        }
        self.last_update_id = Some(update.final_update_id);
        self.awaiting_first_update = false;
        Ok(true)
    }

    pub fn best_bid(&self) -> Option<(Decimal, Decimal)> {
        self.bids
            .iter()
            .next_back()
            .map(|(price, quantity)| (*price, *quantity))
    }

    pub fn best_ask(&self) -> Option<(Decimal, Decimal)> {
        self.asks
            .iter()
            .next()
            .map(|(price, quantity)| (*price, *quantity))
    }

    pub fn mid(&self) -> Option<Decimal> {
        Some((self.best_bid()?.0 + self.best_ask()?.0) / Decimal::TWO)
    }
}

fn insert_level(
    levels: &mut BTreeMap<Decimal, Decimal>,
    price: &str,
    quantity: &str,
) -> Result<(), BookError> {
    let price = parse_decimal(price)?;
    let quantity = parse_decimal(quantity)?;
    if quantity.is_zero() {
        levels.remove(&price);
    } else {
        levels.insert(price, quantity);
    }
    Ok(())
}

fn parse_decimal(value: &str) -> Result<Decimal, BookError> {
    value
        .parse()
        .map_err(|_| BookError::InvalidDecimal(value.to_string()))
}

#[cfg(test)]
mod tests {
    use pretty_assertions::assert_eq;
    use rust_decimal_macros::dec;

    use super::*;

    fn snapshot() -> DepthSnapshot {
        DepthSnapshot {
            event_time_ms: None,
            last_update_id: 10,
            bids: vec![vec!["1.29".into(), "5".into()]],
            asks: vec![vec!["1.31".into(), "4".into()]],
        }
    }

    #[test]
    fn snapshot_and_updates_maintain_best_prices() {
        let mut book = LocalBook::new();
        book.apply_snapshot(snapshot()).unwrap();
        assert_eq!(book.mid(), Some(dec!(1.30)));

        let applied = book
            .apply_update(DepthUpdate {
                event_time_ms: None,
                first_update_id: 11,
                final_update_id: 11,
                bids: vec![["1.30".into(), "2".into()], ["1.29".into(), "0".into()]],
                asks: vec![],
            })
            .unwrap();

        assert!(applied);
        assert_eq!(book.best_bid(), Some((dec!(1.30), dec!(2))));
        assert_eq!(book.mid(), Some(dec!(1.305)));
    }

    #[test]
    fn stale_updates_are_ignored() {
        let mut book = LocalBook::new();
        book.apply_snapshot(snapshot()).unwrap();
        let applied = book
            .apply_update(DepthUpdate {
                event_time_ms: None,
                first_update_id: 10,
                final_update_id: 10,
                bids: vec![["1.20".into(), "1".into()]],
                asks: vec![],
            })
            .unwrap();
        assert!(!applied);
        assert_eq!(book.best_bid(), Some((dec!(1.29), dec!(5))));
    }

    #[test]
    fn gaps_invalidate_the_book() {
        let mut book = LocalBook::new();
        book.apply_snapshot(snapshot()).unwrap();
        let result = book.apply_update(DepthUpdate {
            event_time_ms: None,
            first_update_id: 12,
            final_update_id: 12,
            bids: vec![],
            asks: vec![],
        });
        assert!(matches!(result, Err(BookError::Gap { .. })));
        assert!(book.is_empty());
        assert_eq!(book.last_update_id(), None);
    }

    #[test]
    fn overlap_is_only_allowed_for_the_first_update_after_snapshot() {
        let mut book = LocalBook::new();
        book.apply_snapshot(snapshot()).unwrap();
        book.apply_update(DepthUpdate {
            event_time_ms: None,
            first_update_id: 10,
            final_update_id: 11,
            bids: vec![],
            asks: vec![],
        })
        .unwrap();

        let result = book.apply_update(DepthUpdate {
            event_time_ms: None,
            first_update_id: 10,
            final_update_id: 12,
            bids: vec![],
            asks: vec![],
        });
        assert!(matches!(result, Err(BookError::Gap { .. })));
    }
}
