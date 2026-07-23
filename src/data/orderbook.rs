//! Order book implementation
//!
//! Maintains bid and ask levels for a single symbol on a single exchange.
//! Bids are kept ordered descending by price (best bid = highest),
//! asks ordered ascending by price (best ask = lowest).

use crate::connectors::Exchange;
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;

/// An order book for a single symbol/exchange pair.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct OrderBook {
    /// Trading symbol (e.g. "BTCUSDT")
    pub symbol: String,
    /// Exchange this book belongs to
    pub exchange: Exchange,
    /// Bid levels keyed by price (ascending). Best bid = highest price.
    #[serde(default)]
    bids: BTreeMap<OrderedFloat, f64>,
    /// Ask levels keyed by price (ascending). Best ask = lowest price.
    #[serde(default)]
    asks: BTreeMap<OrderedFloat, f64>,
    /// Last update timestamp (nanoseconds since epoch where available)
    #[serde(default)]
    timestamp: i64,
}

/// Wrapper around f64 that implements Ord and serde traits, for use as a
/// BTreeMap key.
#[derive(Clone, Copy, Serialize, Deserialize)]
struct OrderedFloat(f64);

impl OrderedFloat {
    fn new(v: f64) -> Self {
        Self(if v.is_finite() { v } else { 0.0 })
    }
}

impl PartialEq for OrderedFloat {
    fn eq(&self, other: &Self) -> bool {
        self.0.total_cmp(&other.0) == std::cmp::Ordering::Equal
    }
}

impl Eq for OrderedFloat {}

impl PartialOrd for OrderedFloat {
    fn partial_cmp(&self, other: &Self) -> Option<std::cmp::Ordering> {
        Some(self.cmp(other))
    }
}

impl Ord for OrderedFloat {
    fn cmp(&self, other: &Self) -> std::cmp::Ordering {
        self.0.total_cmp(&other.0)
    }
}

impl std::fmt::Debug for OrderedFloat {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        std::fmt::Debug::fmt(&self.0, f)
    }
}

impl Default for OrderBook {
    fn default() -> Self {
        Self {
            symbol: String::new(),
            exchange: Exchange::Binance,
            bids: BTreeMap::new(),
            asks: BTreeMap::new(),
            timestamp: 0,
        }
    }
}

impl OrderBook {
    /// Create a new empty order book.
    pub fn new(symbol: impl Into<String>, exchange: Exchange) -> Self {
        Self {
            symbol: symbol.into(),
            exchange,
            bids: BTreeMap::new(),
            asks: BTreeMap::new(),
            timestamp: 0,
        }
    }

    /// Set the last update timestamp.
    pub fn set_timestamp(&mut self, ts: i64) {
        self.timestamp = ts;
    }

    /// Get the last update timestamp.
    pub fn timestamp(&self) -> i64 {
        self.timestamp
    }

    /// Update (or remove) a bid level.
    ///
    /// A quantity of zero removes the level.
    pub fn update_bid(&mut self, price: f64, quantity: f64) {
        let key = OrderedFloat::new(price);
        if quantity > 0.0 {
            self.bids.insert(key, quantity);
        } else {
            self.bids.remove(&key);
        }
    }

    /// Update (or remove) an ask level.
    ///
    /// A quantity of zero removes the level.
    pub fn update_ask(&mut self, price: f64, quantity: f64) {
        let key = OrderedFloat::new(price);
        if quantity > 0.0 {
            self.asks.insert(key, quantity);
        } else {
            self.asks.remove(&key);
        }
    }

    /// Best (highest) bid price, if any.
    pub fn best_bid(&self) -> Option<f64> {
        // bids stored ascending, so the last entry has the highest price.
        self.bids.iter().next_back().map(|(k, _)| k.0)
    }

    /// Best (lowest) ask price, if any.
    pub fn best_ask(&self) -> Option<f64> {
        // asks stored ascending, so the first entry has the lowest price.
        self.asks.iter().next().map(|(k, _)| k.0)
    }

    /// Quantity available at the best bid, if any.
    pub fn best_bid_quantity(&self) -> Option<f64> {
        self.bids.iter().next_back().map(|(_, q)| *q)
    }

    /// Quantity available at the best ask, if any.
    pub fn best_ask_quantity(&self) -> Option<f64> {
        self.asks.iter().next().map(|(_, q)| *q)
    }

    /// Mid price between best bid and best ask, if both exist.
    pub fn mid_price(&self) -> Option<f64> {
        match (self.best_bid(), self.best_ask()) {
            (Some(bid), Some(ask)) => Some((bid + ask) / 2.0),
            _ => None,
        }
    }

    /// Current spread (ask - bid), if both sides exist.
    pub fn spread(&self) -> Option<f64> {
        match (self.best_bid(), self.best_ask()) {
            (Some(bid), Some(ask)) => Some(ask - bid),
            _ => None,
        }
    }

    /// Whether the book has both bid and ask sides populated.
    pub fn is_complete(&self) -> bool {
        self.best_bid().is_some() && self.best_ask().is_some()
    }

    /// Number of bid levels.
    pub fn bid_depth(&self) -> usize {
        self.bids.len()
    }

    /// Number of ask levels.
    pub fn ask_depth(&self) -> usize {
        self.asks.len()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_best_bid_ask_after_updates() {
        let mut ob = OrderBook::new("BTCUSDT", Exchange::Binance);
        ob.update_bid(50000.0, 1.0);
        ob.update_bid(49900.0, 2.0);
        ob.update_ask(50100.0, 1.5);
        ob.update_ask(50200.0, 0.5);

        assert_eq!(ob.best_bid(), Some(50000.0));
        assert_eq!(ob.best_bid_quantity(), Some(1.0));
        assert_eq!(ob.best_ask(), Some(50100.0));
        assert_eq!(ob.best_ask_quantity(), Some(1.5));
        assert_eq!(ob.mid_price(), Some(50050.0));
        assert_eq!(ob.spread(), Some(100.0));
        assert!(ob.is_complete());
    }

    #[test]
    fn test_zero_quantity_removes_level() {
        let mut ob = OrderBook::new("ETHUSDT", Exchange::Bybit);
        ob.update_bid(3000.0, 1.0);
        assert_eq!(ob.best_bid(), Some(3000.0));
        ob.update_bid(3000.0, 0.0);
        assert_eq!(ob.best_bid(), None);
    }

    #[test]
    fn test_incomplete_book() {
        let ob = OrderBook::new("XRPUSDT", Exchange::Binance);
        assert!(!ob.is_complete());
        assert_eq!(ob.mid_price(), None);
    }
}
