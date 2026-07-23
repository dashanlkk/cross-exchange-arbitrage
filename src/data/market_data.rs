//! Market data manager
//!
//! Aggregates order book updates received from exchange connectors and
//! exposes the latest book per (exchange, symbol).

use crate::connectors::{Exchange, MarketDataUpdate};
use crate::data::OrderBook;
use std::collections::HashMap;
use tracing::trace;

/// Aggregates the latest market data across exchanges.
#[derive(Debug, Default)]
pub struct MarketDataManager {
    /// Latest order book keyed by (exchange, symbol).
    orderbooks: HashMap<(Exchange, String), OrderBook>,
    /// Configured history buffer size (kept for API compatibility).
    #[allow(dead_code)]
    buffer_size: usize,
    /// Total number of updates processed.
    update_count: u64,
}

impl MarketDataManager {
    /// Create a new manager with the given history buffer size.
    pub fn new(buffer_size: usize) -> Self {
        Self {
            orderbooks: HashMap::new(),
            buffer_size,
            update_count: 0,
        }
    }

    /// Process an incoming market data update.
    pub async fn process_update(&mut self, update: MarketDataUpdate) {
        match update {
            MarketDataUpdate::OrderBook {
                exchange,
                symbol,
                orderbook,
                timestamp,
            } => {
                let _ = timestamp; // orderbook already carries its own timestamp
                let ex = match exchange.to_lowercase().as_str() {
                    "binance" => Exchange::Binance,
                    "bybit" => Exchange::Bybit,
                    other => {
                        trace!("Unknown exchange in update: {}", other);
                        return;
                    }
                };
                self.orderbooks.insert((ex, symbol), orderbook);
                self.update_count += 1;
            }
            MarketDataUpdate::Trade { .. } | MarketDataUpdate::Ticker { .. } => {
                // Trades and tickers are not needed for order-book-driven arbitrage.
            }
        }
    }

    /// Get the latest order book for an exchange/symbol pair.
    pub async fn get_orderbook(&self, exchange: Exchange, symbol: &str) -> Option<OrderBook> {
        self.orderbooks
            .get(&(exchange, symbol.to_string()))
            .cloned()
    }

    /// Total number of updates processed so far.
    pub fn update_count(&self) -> u64 {
        self.update_count
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn test_process_and_retrieve_orderbook() {
        let mut mgr = MarketDataManager::new(100);

        let mut ob = OrderBook::new("BTCUSDT", Exchange::Binance);
        ob.update_bid(50000.0, 1.0);
        ob.update_ask(50100.0, 1.0);

        let update = MarketDataUpdate::OrderBook {
            exchange: "binance".to_string(),
            symbol: "BTCUSDT".to_string(),
            orderbook: ob,
            timestamp: 123,
        };

        mgr.process_update(update).await;

        let fetched = mgr.get_orderbook(Exchange::Binance, "BTCUSDT").await;
        assert!(fetched.is_some());
        let fetched = fetched.unwrap();
        assert_eq!(fetched.best_bid(), Some(50000.0));
        assert_eq!(fetched.best_ask(), Some(50100.0));
        assert_eq!(mgr.update_count(), 1);
    }

    #[tokio::test]
    async fn test_missing_orderbook() {
        let mgr = MarketDataManager::new(100);
        assert!(mgr
            .get_orderbook(Exchange::Bybit, "ETHUSDT")
            .await
            .is_none());
    }
}
