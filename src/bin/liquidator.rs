//! Ликвидационный бот (Aave V3, Base) — ФАЗА 1-2: read-only + персистентный индекс.
//!
//! Что делает за один запуск:
//!   1. Резолвит адреса Aave из Pool (без хардкода).
//!   2. Грузит индекс позиций с диска, догоняет голову цепи (или window-bootstrap при первом
//!      запуске), делает бюджетный шаг deep-индексации вниз к деплою Aave, сохраняет прогресс.
//!   3. Батчем читает Health Factor всех индексированных позиций, печатает зону риска (HF<1.2)
//!      и помечает ликвидируемые (HF<1). Газ НЕ тратит, приватный ключ НЕ нужен.
//!
//! Запуск повторяемый: каждый прогон догоняет новые блоки и углубляет историю (резюм с диска).
//!
//! Запуск:  cargo run --bin liquidator
//! Env:     RPC_HTTP_URL (обяз.)
//!          LIQ_STATE_FILE        (по умолч. liquidator_state.json)
//!          LIQ_WINDOW_BLOCKS     (302400 ≈ 7 дней Base)
//!          LIQ_DEPLOY_BLOCK      (2000000 — нижняя граница deep-скана, ≈ деплой Aave V3 Base)
//!          LIQ_DEEP_CALLS_PER_RUN(60 — бюджет getLogs deep-скана за прогон)
//!          LIQ_RISK_BAND         (1.2 — печатать позиции с HF ниже этого)

use std::env;
use std::time::Duration;

use mev_arb_bot::{aave, indexer, liquidation};
use mev_arb_bot::indexer::PositionIndex;
use mev_arb_bot::liquidation::LiqParams;
use alloy::primitives::Address;
use tracing::info;
use tracing_subscriber::filter::LevelFilter;
use tracing_subscriber::prelude::*;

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
    let http = env::var("RPC_HTTP_URL")
        .map_err(|_| anyhow::anyhow!("RPC_HTTP_URL не задан в .env"))?;

    let state_file    = env::var("LIQ_STATE_FILE").unwrap_or_else(|_| "liquidator_state.json".into());
    let window_blocks = env_u64("LIQ_WINDOW_BLOCKS", 302_400);
    let deploy_floor  = env_u64("LIQ_DEPLOY_BLOCK", 2_000_000);
    let deep_calls    = env_u64("LIQ_DEEP_CALLS_PER_RUN", 60) as usize;
    let risk_band     = env::var("LIQ_RISK_BAND").ok().and_then(|s| s.parse().ok()).unwrap_or(1.2_f64);
    let min_profit    = env::var("LIQ_MIN_PROFIT_USD").ok().and_then(|s| s.parse().ok()).unwrap_or(20.0_f64);

    info!("🩺 Ликвидатор (Aave V3 / Base) — Фаза 1-2 (read-only + индекс)");

    // ── 1. Адреса Aave из Pool ───────────────────────────────────────────
    let addrs = aave::resolve_addresses(&http).await?;
    info!(
        pool          = %addrs.pool,
        oracle        = %addrs.oracle,
        data_provider = %addrs.data_provider,
        "🏦 Адреса Aave"
    );

    // ── 2. Индекс позиций: догон головы + deep-шаг ───────────────────────
    let client = reqwest::Client::builder().timeout(Duration::from_secs(30)).build()?;
    let mut index = PositionIndex::load(state_file.clone().into(), deploy_floor);
    let head = indexer::chain_head(&http).await?;

    let new_users = index.sync_forward(&client, &http, head, window_blocks).await?;
    index.save()?;
    let deep_done = index.deep_index_step(&client, &http, deep_calls).await;
    index.save()?;

    let (bw, floor) = index.deep_progress();
    info!(
        users      = index.len(),
        new        = new_users,
        head,
        deep_to    = bw,
        deep_floor = floor,
        deep_done,
        "📚 Индекс позиций (сохранён → {})", state_file
    );

    if index.is_empty() {
        info!("Индекс пуст — увеличь LIQ_WINDOW_BLOCKS");
        return Ok(());
    }

    // ── 3. Health Factor по всему индексу ────────────────────────────────
    let users = index.user_addresses();
    info!(count = users.len(), "🧮 Читаем Health Factor (батч)...");
    let mut data = aave::batch_user_account_data(&http, &users).await?;
    data.sort_by(|a, b| a.hf().partial_cmp(&b.hf()).unwrap_or(std::cmp::Ordering::Equal));

    info!("──────────────── ЗОНА РИСКА (HF < {:.2}) ────────────────", risk_band);
    info!("   HF     │  Залог($) │   Долг($) │ Юзер");
    info!("──────────────────────────────────────────────────────────");

    let mut liq_count = 0usize;
    let mut with_debt = 0usize;
    let mut shown     = 0usize;
    for d in &data {
        if d.total_debt_base.is_zero() { continue; }
        with_debt += 1;
        if d.is_liquidatable() { liq_count += 1; }
        if d.hf() < risk_band {
            shown += 1;
            let flag = if d.is_liquidatable() { "🔴 ЛИКВ" } else { "" };
            info!(
                "  {:>7.4} │ {:>9.2} │ {:>9.2} │ {} {}",
                d.hf(), d.collateral_usd(), d.debt_usd(), d.user, flag
            );
        }
    }

    info!("──────────────────────────────────────────────────────────");
    info!(
        indexed      = data.len(),
        with_debt,
        in_risk_band = shown,
        liquidatable = liq_count,
        "📊 HF-снимок"
    );

    // ── 4. Оценка ликвидаций (paper-trading «мозг», Фаза 3) ──────────────
    if addrs.data_provider == Address::ZERO || addrs.oracle == Address::ZERO {
        info!("⚠️ Oracle/DataProvider не резолвнуты — пропускаем расчёт сделок");
        return Ok(());
    }

    let params = LiqParams { min_net_profit_usd: min_profit, ..LiqParams::default() };
    let reserves = aave::fetch_reserves(&http).await?;
    let infos    = aave::fetch_reserve_infos(&http).await?;
    let prices   = aave::fetch_asset_prices(&http, addrs.oracle, &reserves).await?;
    info!(
        reserves = reserves.len(),
        min_profit = format!("${:.0}", min_profit),
        "⚖️ Считаем сделки для ликвидируемых (HF<1)..."
    );

    let liq_users: Vec<_> = data.iter().filter(|d| d.is_liquidatable()).collect();
    let mut targets = 0usize;
    for d in &liq_users {
        let ur = match aave::get_user_reserves(&http, addrs.data_provider, d.user, &reserves).await {
            Ok(v)  => v,
            Err(e) => { info!(user = %d.user, "не прочитал резервы: {}", e); continue; }
        };
        match liquidation::evaluate(d, &ur, &infos, &prices, &params) {
            Some(op) => {
                let target = if op.is_target(&params) { targets += 1; "🎯 ЦЕЛЬ" } else { "· мелочь" };
                info!(
                    "{}  HF={:.4}  долг {} ${:.2} → залог {} (бонус {:.1}%)  | бонус ${:.2} − издержки ${:.2} = НЕТТО ${:.2}  | {}",
                    target, op.hf,
                    aave::token_symbol(op.debt_asset), op.debt_to_cover_usd,
                    aave::token_symbol(op.collateral_asset), op.bonus_pct * 100.0,
                    op.gross_bonus_usd, op.est_costs_usd, op.net_profit_usd,
                    d.user
                );
            }
            None => info!(user = %d.user, "позиция без валидной пары залог/долг — пропуск"),
        }
    }

    info!(
        evaluated = liq_users.len(),
        targets,
        "✅ Готово (Фаза 1-3: paper-trading снимок)"
    );

    Ok(())
}

fn env_u64(key: &str, default: u64) -> u64 {
    env::var(key).ok().and_then(|s| s.parse().ok()).unwrap_or(default)
}
