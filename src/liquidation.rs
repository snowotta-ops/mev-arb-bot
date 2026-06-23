//! Калькулятор ликвидации (Aave V3) — ФАЗА 3, paper-trading «мозг».
//!
//! По снимку позиции (HF<1 + разбивка по резервам + параметры/цены) считает оценку сделки:
//!   • выбирает ДОЛГ к гашению (макс. по USD) и ЗАЛОГ к захвату (макс. liquidation bonus);
//!   • debtToCover по close-factor Aave (HF<0.95 → до 100%, иначе до 50%), ограничен залогом;
//!   • профит = бонус − flash fee − проскальзывание свопа залога обратно − газ.
//!
//! Оценка ПРЕДВАРИТЕЛЬНАЯ (для наблюдения частоты/размера). Точное проскальзывание по
//! конкретному DEX-пулу (math/v3::simulate_swap) подключим в исполнителе (Фаза 4). Сейчас —
//! консервативный буфер slippage_pct, чтобы не переоценивать прибыль.

use std::collections::HashMap;

use alloy::primitives::{Address, U256};

use crate::aave::{ReserveInfo, UserAccountData, UserReserve};

/// Параметры оценки (берутся из env/конфига бота).
#[derive(Debug, Clone)]
pub struct LiqParams {
    pub min_net_profit_usd: f64, // порог «цели» — ниже считаем мелочью
    pub flash_fee_pct:      f64, // 0.0 Balancer / 0.0005 Aave
    pub slippage_pct:       f64, // допущение по проскальзыванию свопа залога→долг
    pub gas_usd:            f64, // оценка газа ликвидации на Base
}

impl Default for LiqParams {
    fn default() -> Self {
        Self { min_net_profit_usd: 20.0, flash_fee_pct: 0.0, slippage_pct: 0.005, gas_usd: 0.30 }
    }
}

/// Оценка ликвидации одной позиции.
#[derive(Debug, Clone)]
pub struct LiquidationOpportunity {
    pub user:              Address,
    pub hf:                f64,
    pub debt_asset:        Address,
    pub collateral_asset:  Address,
    pub debt_to_cover_usd: f64,
    pub bonus_pct:         f64,
    pub gross_bonus_usd:   f64, // валовый бонус (debtToCover × bonus)
    pub est_costs_usd:     f64, // flash + slippage + gas
    pub net_profit_usd:    f64,
}

impl LiquidationOpportunity {
    pub fn is_target(&self, p: &LiqParams) -> bool {
        self.net_profit_usd >= p.min_net_profit_usd
    }
}

/// Оценивает ликвидацию. None — если позиция не ликвидируема либо нет валидной пары залог/долг.
/// Возвращает оценку ДАЖЕ при net<порога (caller сам решает, цель это или мелочь) — для
/// наблюдения статистики в paper-режиме.
pub fn evaluate(
    acc:      &UserAccountData,
    reserves: &[UserReserve],
    infos:    &HashMap<Address, ReserveInfo>,
    prices:   &HashMap<Address, U256>,
    p:        &LiqParams,
) -> Option<LiquidationOpportunity> {
    if !acc.is_liquidatable() { return None; }
    let hf = acc.hf();

    // USD-стоимость суммы токена: raw/10^dec × price/1e8.
    let usd = |asset: &Address, raw: U256| -> Option<f64> {
        let info  = infos.get(asset)?;
        let price = prices.get(asset)?;
        let amt   = u256_to_f64(raw) / 10f64.powi(info.decimals);
        Some(amt * u256_to_f64(*price) / 1e8)
    };

    // ── Долг к гашению: берём крупнейший по USD ──
    let mut best_debt: Option<(Address, f64)> = None;
    for r in reserves {
        if r.debt_raw.is_zero() { continue; }
        if let Some(v) = usd(&r.asset, r.debt_raw) {
            if best_debt.map_or(true, |(_, bv)| v > bv) {
                best_debt = Some((r.asset, v));
            }
        }
    }
    let (debt_asset, debt_usd) = best_debt?;

    // ── Залог к захвату: берём с максимальным liquidation bonus (среди usable, value>0) ──
    let mut best_col: Option<(Address, f64, f64)> = None; // (asset, value_usd, bonus_pct)
    for r in reserves {
        if r.collateral_raw.is_zero() || !r.usage_as_collateral { continue; }
        let info = match infos.get(&r.asset) { Some(i) => i, None => continue };
        let bonus_pct = (info.liq_bonus_bps as f64 / 10_000.0 - 1.0).max(0.0);
        if let Some(v) = usd(&r.asset, r.collateral_raw) {
            if best_col.map_or(true, |(_, _, bb)| bonus_pct > bb) {
                best_col = Some((r.asset, v, bonus_pct));
            }
        }
    }
    let (collateral_asset, collateral_usd, bonus_pct) = best_col?;

    // ── debtToCover: close-factor Aave, ограниченный наличным залогом ──
    // HF<0.95 → можно закрыть до 100% долга, иначе до 50%.
    let close = if hf < 0.95 { 1.0 } else { 0.5 };
    let max_by_close = debt_usd * close;
    // Захват = debtToCover×(1+bonus) ≤ collateral_usd ⇒ debtToCover ≤ collateral_usd/(1+bonus).
    let max_by_collateral = collateral_usd / (1.0 + bonus_pct);
    let debt_to_cover_usd = max_by_close.min(max_by_collateral);
    if debt_to_cover_usd <= 0.0 { return None; }

    let gross_bonus_usd = debt_to_cover_usd * bonus_pct;
    let seized_usd      = debt_to_cover_usd * (1.0 + bonus_pct);
    let est_costs_usd   = debt_to_cover_usd * p.flash_fee_pct
                        + seized_usd * p.slippage_pct
                        + p.gas_usd;
    let net_profit_usd  = gross_bonus_usd - est_costs_usd;

    Some(LiquidationOpportunity {
        user: acc.user, hf, debt_asset, collateral_asset,
        debt_to_cover_usd, bonus_pct, gross_bonus_usd, est_costs_usd, net_profit_usd,
    })
}

/// U256 → f64, с насыщением (не паникует на огромных значениях).
fn u256_to_f64(x: U256) -> f64 {
    let max = U256::from(u128::MAX);
    if x > max { f64::MAX } else { x.to::<u128>() as f64 }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn info(asset: Address, decimals: i32, bonus_bps: u32) -> ReserveInfo {
        ReserveInfo { asset, decimals, liq_threshold_bps: 8500, liq_bonus_bps: bonus_bps, active: true, flash_enabled: true }
    }

    #[test]
    fn profitable_liquidation_nets_positive() {
        let user = Address::ZERO;
        let weth: Address = "0x4200000000000000000000000000000000000006".parse().unwrap();
        let usdc: Address = "0x833589fCD6eDb6E08f4c7C32D4f71b54bdA02913".parse().unwrap();

        // HF 0.9 → close-factor 100%. Долг 10000 USDC, залог 1 WETH (~$12000), бонус 5%.
        let acc = UserAccountData {
            user,
            total_collateral_base: U256::from(1_200_000_000_000u128), // $12000 (1e8)
            total_debt_base:       U256::from(1_000_000_000_000u128), // $10000
            current_liquidation_threshold: U256::from(8500u64),
            ltv: U256::from(8000u64),
            health_factor: U256::from(900_000_000_000_000_000u128),   // 0.9 wad
        };
        let reserves = vec![
            UserReserve { asset: usdc, collateral_raw: U256::ZERO, debt_raw: U256::from(10_000_000_000u128), usage_as_collateral: false }, // 10000 USDC (6dec)
            UserReserve { asset: weth, collateral_raw: U256::from(1_000_000_000_000_000_000u128), debt_raw: U256::ZERO, usage_as_collateral: true }, // 1 WETH
        ];
        let mut infos = HashMap::new();
        infos.insert(usdc, info(usdc, 6, 10000));   // долг — бонус неважен
        infos.insert(weth, info(weth, 18, 10500));  // залог: бонус 5%
        let mut prices = HashMap::new();
        prices.insert(usdc, U256::from(100_000_000u128));        // $1 (1e8)
        prices.insert(weth, U256::from(1_200_000_000_000u128));  // $12000 (1e8)

        let p = LiqParams { min_net_profit_usd: 20.0, flash_fee_pct: 0.0005, slippage_pct: 0.005, gas_usd: 0.30 };
        let op = evaluate(&acc, &reserves, &infos, &prices, &p).expect("должна быть оценка");

        assert_eq!(op.debt_asset, usdc);
        assert_eq!(op.collateral_asset, weth);
        // debtToCover ограничен залогом: $12000/1.05 ≈ $11428, но close=100% долга = $10000 → берём $10000.
        assert!((op.debt_to_cover_usd - 10_000.0).abs() < 1.0, "debtToCover={}", op.debt_to_cover_usd);
        // Бонус 5% от $10000 = $500, минус газ/slippage/flash → заметно положительный.
        assert!(op.net_profit_usd > 400.0, "net={}", op.net_profit_usd);
        assert!(op.is_target(&p));
    }

    #[test]
    fn healthy_position_yields_none() {
        let acc = UserAccountData {
            user: Address::ZERO,
            total_collateral_base: U256::from(1_200_000_000_000u128),
            total_debt_base:       U256::from(1_000_000_000_000u128),
            current_liquidation_threshold: U256::from(8500u64),
            ltv: U256::from(8000u64),
            health_factor: U256::from(1_100_000_000_000_000_000u128), // 1.1 wad → здорова
        };
        assert!(evaluate(&acc, &[], &HashMap::new(), &HashMap::new(), &LiqParams::default()).is_none());
    }
}
