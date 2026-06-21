// src/gas/oracle.rs

use alloy::providers::{Provider, ProviderBuilder};
use anyhow::Result;
use tracing::debug;

pub struct GasOracle {
    http_url: String,
}

impl GasOracle {
    pub fn new(http_url: String) -> Self {
        Self { http_url }
    }

    /// Текущий gas_price + 20% чтобы попасть в следующий блок.
    pub async fn recommended_gas_price(&self) -> Result<u128> {
        let provider  = ProviderBuilder::new().on_http(self.http_url.parse()?);
        let gas_price = provider.get_gas_price().await?;
        let bumped    = gas_price * 120 / 100;
        debug!(base_gwei = gas_price / 1_000_000_000, bumped_gwei = bumped / 1_000_000_000, "Gas");
        Ok(bumped)
    }

    /// Максимальный gas_price при котором арб ещё прибылен.
    pub fn max_profitable_gas_price(profit_wei: u128, gas_units: u64) -> u128 {
        if gas_units == 0 { return 0; }
        profit_wei / gas_units as u128
    }
}