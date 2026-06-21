// src/simulator/static_call.rs
//
// Симуляция арбитража через eth_call ПЕРЕД отправкой транзакции.
// Если симуляция reverts — не отправляем, не тратим газ.
// Также считаем реальный amountOut с учётом slippage пула.

use alloy::primitives::{Address, Bytes, U256};
use alloy::providers::{Provider, ProviderBuilder, WsConnect, RootProvider};
use alloy::pubsub::PubSubFrontend;
use alloy::signers::local::PrivateKeySigner;
use alloy::sol;
use alloy::sol_types::SolCall;
use anyhow::Result;
use tracing::{info, warn, debug};

use crate::pricer::detector::{ArbOpportunity, ArbRoute};

sol!(
    #[allow(missing_docs)]
    function executeArbitrage(
        address asset,
        uint256 amount,
        bytes calldata params,
        uint256 minProfit
    ) external;

);

const WETH: &str = "0x4200000000000000000000000000000000000006";
const AAVE_POOL: &str = "0xA238Dd80C259a72e81d7e4664a9801593F98d1c5";

pub struct SimulationResult {
    pub success:        bool,
    pub reason:         String,
    pub estimated_profit_usd: f64,
    pub real_amount_out: f64,   // реальный amountOut с учётом slippage
    pub slippage_pct:   f64,    // сколько потеряли на slippage
}

pub struct StaticCallSimulator {
    provider:       RootProvider<PubSubFrontend>,
    contract:       Address,
    caller:         Address,
    min_profit_usd: f64,
}

impl StaticCallSimulator {
    pub async fn new(
        ws_url:         String,
        contract:       String,
        private_key:    String,
        min_profit_usd: f64,
    ) -> Result<Self> {
        let ws = WsConnect::new(ws_url);
        let provider = ProviderBuilder::new().on_ws(ws).await?;
        let contract: Address = contract.parse()?;

        // Определяем адрес кошелька из приватного ключа.
        // eth_call должен идти с from=owner иначе onlyOwner revert.
        let signer: PrivateKeySigner = private_key.parse()
            .map_err(|e| anyhow::anyhow!("Неверный PRIVATE_KEY: {}", e))?;
        let caller = signer.address();

        Ok(Self { provider, contract, caller, min_profit_usd })
    }

    /// Полная симуляция арбитража:
    /// 1. Считаем реальный amountOut с учётом slippage
    /// 2. Проверяем что прибыль > комиссии
    /// 3. Делаем eth_call симуляцию контракта
    pub async fn simulate(
        &self,
        arb:       &ArbOpportunity,
        eth_price: f64,
    ) -> Result<SimulationResult> {

        // ── Шаг 1: Считаем реальный выход с учётом slippage ──────
        let loan_eth = arb.optimal_loan_eth;
        let loan_wei = (loan_eth * 1e18) as u128;

        let (pool_buy, pool_sell) = match &arb.route {
            ArbRoute::Direct { pool_buy, pool_sell } => (pool_buy, pool_sell),
            ArbRoute::Triangle { pool1, pool3, .. } => (pool1, pool3),
        };

        let slippage_for = |pool: &crate::streams::price::PoolPrice| -> f64 {
            let loan_raw = arb.optimal_loan_eth * 1e18;
            if pool.is_v3 {
                if pool.liquidity == 0 { return 0.05; }
                let price_raw = pool.price * 10f64.powi(pool.decimals1 - pool.decimals0);
                let sqrt_p    = price_raw.sqrt();
                if sqrt_p <= 0.0 { return 0.05; }
                let virt_t0   = pool.liquidity as f64 / sqrt_p;
                (loan_raw / (2.0 * virt_t0)).min(0.5)
            } else {
                // V2: impact = amountIn / (2 * reserve_in)
                if pool.reserve0 == 0 { return 0.05; }
                (loan_raw / (2.0 * pool.reserve0 as f64)).min(0.5)
            }
        };

        let slippage_buy  = slippage_for(pool_buy);
        let slippage_sell = slippage_for(pool_sell);

        let total_slippage = slippage_buy + slippage_sell;

        // Реальный amountOut после slippage
        let gross_diff     = arb.price_diff / 100.0;
        let real_diff      = gross_diff - total_slippage;

        // Все комиссии
        let flashloan_fee  = 0.0009f64;  // Aave 0.09%
        let swap_fee_buy   = pool_buy.fee_tier;
        let swap_fee_sell  = pool_sell.fee_tier;
        let gas_cost_eth   = 0.000030f64; // ~300k gas на Base

        let net_diff = real_diff - flashloan_fee - swap_fee_buy - swap_fee_sell;

        if net_diff <= 0.0 {
            return Ok(SimulationResult {
                success: false,
                reason: format!(
                    "После slippage {:.4}% не прибыльно: net_diff={:.4}%",
                    total_slippage * 100.0,
                    net_diff * 100.0
                ),
                estimated_profit_usd: 0.0,
                real_amount_out: 0.0,
                slippage_pct: total_slippage * 100.0,
            });
        }

        let profit_eth = loan_eth * net_diff - gas_cost_eth;
        let profit_usd = profit_eth * eth_price;

        if profit_usd < self.min_profit_usd {
            return Ok(SimulationResult {
                success: false,
                reason: format!(
                    "Прибыль ${:.4} < минимума ${:.4}",
                    profit_usd, self.min_profit_usd
                ),
                estimated_profit_usd: profit_usd,
                real_amount_out: loan_eth * (1.0 + net_diff),
                slippage_pct: total_slippage * 100.0,
            });
        }

        // ── Шаг 2: eth_call симуляция контракта ──────────────────
        let weth: Address = WETH.parse()?;
        let min_profit_wei = U256::from(
            (profit_usd * 0.5 / eth_price * 1e18) as u128
        );

        // Step 1: sell WETH at expensive pool → USDC
        let swap1 = encode_swap_step(
            pool_sell.pool_address,
            pool_sell.token0,
            pool_sell.token1,
            (pool_sell.fee_tier * 1_000_000.0) as u32,
        );
        // Step 2: buy WETH at cheap pool → WETH
        let swap2 = encode_swap_step(
            pool_buy.pool_address,
            pool_buy.token1,
            pool_buy.token0,
            (pool_buy.fee_tier * 1_000_000.0) as u32,
        );

        let mut params_bytes = Vec::new();
        params_bytes.extend_from_slice(&swap1);
        params_bytes.extend_from_slice(&swap2);

        let calldata = executeArbitrageCall {
            asset:     weth,
            amount:    U256::from(loan_wei),
            params:    Bytes::from(params_bytes),
            minProfit: min_profit_wei,
        }.abi_encode();

        let sim_result = self.provider
            .call(
                &alloy::rpc::types::TransactionRequest::default()
                    .from(self.caller)
                    .to(self.contract)
                    .input(Bytes::from(calldata).into()),
            )
            .await;

        match sim_result {
            Ok(_) => {
                info!(
                    loan_eth   = format!("{:.4}", loan_eth),
                    slippage   = format!("{:.4}%", total_slippage * 100.0),
                    profit_usd = format!("${:.4}", profit_usd),
                    "✅ СИМУЛЯЦИЯ ПРОШЛА — отправляем"
                );
                Ok(SimulationResult {
                    success: true,
                    reason: "OK".to_string(),
                    estimated_profit_usd: profit_usd,
                    real_amount_out: loan_eth * (1.0 + net_diff),
                    slippage_pct: total_slippage * 100.0,
                })
            }
            Err(e) => {
                warn!(
                    error    = %e,
                    loan_eth = format!("{:.4}", loan_eth),
                    "❌ СИМУЛЯЦИЯ REVERTED — пропускаем"
                );
                Ok(SimulationResult {
                    success: false,
                    reason: format!("eth_call revert: {}", e),
                    estimated_profit_usd: profit_usd,
                    real_amount_out: 0.0,
                    slippage_pct: total_slippage * 100.0,
                })
            }
        }
    }

}

// 63 байта: pool(20) + tokenIn(20) + tokenOut(20) + fee(3)
fn encode_swap_step(
    pool:      Address,
    token_in:  Address,
    token_out: Address,
    fee:       u32,
) -> Vec<u8> {
    let mut buf = Vec::with_capacity(63);
    buf.extend_from_slice(pool.as_slice());
    buf.extend_from_slice(token_in.as_slice());
    buf.extend_from_slice(token_out.as_slice());
    buf.extend_from_slice(&fee.to_be_bytes()[1..]);
    buf
}