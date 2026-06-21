use alloy::primitives::U256;

#[derive(Debug, Clone)]
pub struct ProfitCheck {
    pub is_profitable:    bool,
    pub gross_profit_wei: U256,
    pub flashloan_fee:    U256,
    pub gas_cost_wei:     U256,
    pub net_profit_wei:   U256,
    pub net_profit_usd:   f64,
}

pub struct ProfitGuard {
    pub min_profit_wei:    U256,
    pub flashloan_fee_bps: u32,
}

impl ProfitGuard {
    pub fn new(min_profit_wei: u128, flashloan_fee_bps: u32) -> Self {
        Self {
            min_profit_wei:    U256::from(min_profit_wei),
            flashloan_fee_bps,
        }
    }

    pub fn check(
        &self,
        loan_amount:  U256,
        amount_out:   U256,
        gas_units:    u64,
        gas_price:    U256,
        eth_price:    f64,
    ) -> ProfitCheck {
        // Flashloan fee
        let flashloan_fee = loan_amount
            * U256::from(self.flashloan_fee_bps)
            / U256::from(10_000u32);

        // Gas cost
        let gas_cost_wei = U256::from(gas_units) * gas_price;

        // Gross profit = сколько получили минус сколько отдали
        let gross_profit = if amount_out > loan_amount {
            amount_out - loan_amount
        } else {
            U256::ZERO
        };

        // Net profit = gross - flashloan_fee - gas
        let total_costs = flashloan_fee + gas_cost_wei;
        let net_profit = if gross_profit > total_costs {
            gross_profit - total_costs
        } else {
            U256::ZERO
        };

        let is_profitable = net_profit >= self.min_profit_wei
            && net_profit > U256::ZERO;

        // Конвертируем в USD для отображения
        let net_profit_eth = net_profit.to::<u128>() as f64 / 1e18;
        let net_profit_usd = net_profit_eth * eth_price;

        ProfitCheck {
            is_profitable,
            gross_profit_wei: gross_profit,
            flashloan_fee,
            gas_cost_wei,
            net_profit_wei: net_profit,
            net_profit_usd,
        }
    }

    /// Максимальная цена газа при которой сделка ещё прибыльна
    pub fn max_gas_price(
        &self,
        loan_amount:  U256,
        gross_profit: U256,
        gas_units:    u64,
    ) -> U256 {
        let flashloan_fee = loan_amount
            * U256::from(self.flashloan_fee_bps)
            / U256::from(10_000u32);

        if gross_profit <= flashloan_fee + self.min_profit_wei {
            return U256::ZERO;
        }

        let available = gross_profit - flashloan_fee - self.min_profit_wei;
        available / U256::from(gas_units)
    }
}