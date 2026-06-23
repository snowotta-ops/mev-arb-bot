//! Анализатор ИСТОРИИ ликвидаций Aave V3 на Base (read-only).
//!
//! Отвечает на вопрос «есть ли на Base реальные ликвидации, как часто и какого размера»:
//! сканирует события LiquidationCall за последние N дней, оценивает каждую в USD
//! (debtToCover × цена оракула; захваченный бонус = seized − repaid), агрегирует:
//!   • частота (всего / в день);
//!   • распределение размеров (сколько ≥$20 — наш порог — и крупнее);
//!   • суммарный захваченный бонус (= адресный рынок $/день);
//!   • концентрация (топ-ликвидаторы — насколько занято профи).
//!
//! Цены оракула берутся ТЕКУЩИЕ (историю оракула не тянем) — для частоты/распределения
//! достаточно; стейблы ~константа, волатильные ±. Газ НЕ тратит, ключ НЕ нужен.
//!
//! Запуск:  cargo run --bin liq_history
//! Env:     RPC_HTTP_URL (обяз.), LIQ_HISTORY_DAYS (по умолч. 30)

use std::collections::HashMap;
use std::env;

use alloy::primitives::{Address, U256};
use mev_arb_bot::{aave, indexer};
use tracing::info;
use tracing_subscriber::filter::LevelFilter;
use tracing_subscriber::prelude::*;

const BLOCKS_PER_DAY: u64 = 43_200; // Base ~2с/блок

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    tracing_subscriber::registry()
        .with(tracing_subscriber::fmt::layer().with_target(false))
        .with(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| tracing_subscriber::EnvFilter::new("info")),
        )
        .with(LevelFilter::INFO)
        .init();

    dotenvy::dotenv().ok();
    let http = env::var("RPC_HTTP_URL").map_err(|_| anyhow::anyhow!("RPC_HTTP_URL не задан в .env"))?;
    let days = env::var("LIQ_HISTORY_DAYS").ok().and_then(|s| s.parse().ok()).unwrap_or(30u64);

    info!("📜 История ликвидаций Aave V3 / Base — окно {} дней", days);

    // Адреса + параметры резервов (decimals) + текущие цены оракула.
    let addrs    = aave::resolve_addresses(&http).await?;
    let infos    = aave::fetch_reserve_infos(&http).await?;
    let reserves = aave::fetch_reserves(&http).await?;
    let prices   = aave::fetch_asset_prices(&http, addrs.oracle, &reserves).await?;

    // Скан истории LiquidationCall.
    let events = indexer::fetch_liquidations(&http, days * BLOCKS_PER_DAY).await?;
    if events.is_empty() {
        info!("За окно ликвидаций не найдено — увеличь LIQ_HISTORY_DAYS");
        return Ok(());
    }

    // USD-стоимость суммы токена: raw/10^dec × price/1e8.
    let usd = |asset: Address, raw: U256| -> Option<f64> {
        let info  = infos.get(&asset)?;
        let price = prices.get(&asset)?;
        Some(u256_to_f64(raw) / 10f64.powi(info.decimals) * u256_to_f64(*price) / 1e8)
    };

    let mut sizes_usd: Vec<f64> = Vec::new();    // debtToCover в USD по каждой ликвидации
    let mut total_repaid = 0.0;
    let mut total_bonus  = 0.0;                   // захваченный бонус (seized − repaid)
    let mut by_liquidator: HashMap<Address, (u32, f64)> = HashMap::new(); // (кол-во, бонус$)
    let mut largest: (f64, Option<indexer::LiquidationEvent>) = (0.0, None);
    let mut priced = 0usize;

    for ev in &events {
        let debt_usd   = usd(ev.debt, ev.debt_to_cover_raw);
        let seized_usd = usd(ev.collateral, ev.collateral_seized_raw);
        if let (Some(d), Some(s)) = (debt_usd, seized_usd) {
            priced += 1;
            let bonus = (s - d).max(0.0);
            sizes_usd.push(d);
            total_repaid += d;
            total_bonus  += bonus;
            let e = by_liquidator.entry(ev.liquidator).or_insert((0, 0.0));
            e.0 += 1; e.1 += bonus;
            if d > largest.0 { largest = (d, Some(ev.clone())); }
        }
    }

    sizes_usd.sort_by(|a, b| a.partial_cmp(b).unwrap_or(std::cmp::Ordering::Equal));
    let count   = events.len();
    let per_day = count as f64 / days as f64;
    let median  = if sizes_usd.is_empty() { 0.0 } else { sizes_usd[sizes_usd.len() / 2] };

    let ge = |t: f64| sizes_usd.iter().filter(|&&x| x >= t).count();

    info!("══════════════════ ИТОГ ({} дней) ══════════════════", days);
    info!("Всего ликвидаций      : {}  (~{:.1}/день)", count, per_day);
    info!("Оценено в USD         : {} (остальные — активы вне оракула)", priced);
    info!("Объём погашенного долга: ${:.0}  (~${:.0}/день)", total_repaid, total_repaid / days as f64);
    info!("ЗАХВАЧЕННЫЙ БОНУС      : ${:.0}  (~${:.0}/день) ← адресный рынок", total_bonus, total_bonus / days as f64);
    info!("Медиана / макс. долг   : ${:.2} / ${:.0}", median, largest.0);
    info!("─────────── распределение по размеру долга ───────────");
    info!("  ≥ $20 (наш порог)    : {:>4}  (~{:.2}/день)", ge(20.0),    ge(20.0)    as f64 / days as f64);
    info!("  ≥ $100               : {:>4}  (~{:.2}/день)", ge(100.0),   ge(100.0)   as f64 / days as f64);
    info!("  ≥ $1 000             : {:>4}  (~{:.2}/день)", ge(1_000.0), ge(1_000.0) as f64 / days as f64);
    info!("  ≥ $10 000            : {:>4}", ge(10_000.0));

    if let Some(ev) = &largest.1 {
        info!("─────────── крупнейшая ликвидация ───────────");
        info!(
            "  долг {} ${:.0} → залог {}  | ликвидатор {} (блок {})",
            aave::token_symbol(ev.debt), largest.0,
            aave::token_symbol(ev.collateral), aave::token_symbol(ev.liquidator), ev.block
        );
    }

    // Концентрация: топ-ликвидаторы по числу сделок.
    let mut top: Vec<(Address, (u32, f64))> = by_liquidator.into_iter().collect();
    top.sort_by(|a, b| b.1 .0.cmp(&a.1 .0));
    info!("─────────── топ-ликвидаторы (концентрация) ───────────");
    info!("Уникальных ликвидаторов: {}", top.len());
    for (addr, (n, bonus)) in top.iter().take(5) {
        info!("  {} — {} сделок, бонус ${:.0}", aave::token_symbol(*addr), n, bonus);
    }

    Ok(())
}

fn u256_to_f64(x: U256) -> f64 {
    let max = U256::from(u128::MAX);
    if x > max { f64::MAX } else { x.to::<u128>() as f64 }
}
