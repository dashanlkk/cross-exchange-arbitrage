//! Market data structures
//!
//! Contains order book representation and other market data types used
//! throughout the arbitrage system.

pub mod market_data;
pub mod orderbook;

pub use market_data::MarketDataManager;
pub use orderbook::OrderBook;
