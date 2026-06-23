//! Ликвидационный DAEMON (Aave V3, Base) — ФАЗА 3c: непрерывный paper-trading наблюдатель.
//!
//! Вечный цикл (поллинг головы цепи, ~2с — ликвидации это гонка в СЕКУНДАХ, WS не нужен):
//!   • forward-индексация новых Borrow + фоновый deep-backfill (бюджет на тик);
//!   • двухуровневый рефреш HF: полный скан раз в N блоков строит «горячую» когорту
//!     (HF<hot_band), которая рефрешится КАЖДЫЙ блок (дёшево);
//!   • при HF<1 и долге ≥ порога → расчёт сделки; 🎯ЦЕЛЬ (нетто≥$20) логируется + Telegram-алерт;
//!   • копит статистику (целей видено, уникальных, потенциальный нетто) → оценка hit-rate.
//!
//! Газ НЕ тратит, приватный ключ НЕ нужен. Рассчитан на БЕСПЛАТНЫЙ RPC (~2-3 запроса/сек).
//!
//! Запуск:  cargo run --bin liq_daemon
//! Env:     RPC_HTTP_URL (обяз.); TELEGRAM_BOT_TOKEN/TELEGRAM_CHAT_ID (опц., алерты);
//!          LIQ_MIN_PROFIT_USD(20) LIQ_HOT_BAND(1.15) LIQ_FULL_SCAN_BLOCKS(30)
//!          LIQ_DEEP_CALLS_PER_TICK(3) LIQ_EVAL_MIN_DEBT_USD(50) LIQ_ALERT_COOLDOWN_SECS(600)
//!          LIQ_WINDOW_BLOCKS(302400) LIQ_DEPLOY_BLOCK(2000000) LIQ_STATE_FILE(liquidator_state.json)

use std::collections::{HashMap, HashSet};
use std::env;
use std::time::{Duration, Instant};

use alloy::primitives::Address;
use mev_arb_bot::indexer::PositionIndex;
use mev_arb_bot::liquidation::LiqParams;
use mev_arb_bot::telegram::TelegramBot;
use mev_arb_bot::{aave, indexer, liquidation};
use tokio::time::sleep;
use tracing::{info, warn};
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
    let http = env::var("RPC_HTTP_URL").map_err(|_| anyhow::anyhow!("RPC_HTTP_URL не задан в .env"))?;

    let state_file       = env::var("LIQ_STATE_FILE").unwrap_or_else(|_| "liquidator_state.json".into());
    let window_blocks    = env_u64("LIQ_WINDOW_BLOCKS", 302_400);
    let deploy_floor     = env_u64("LIQ_DEPLOY_BLOCK", 2_000_000);
    let full_scan_blocks = env_u64("LIQ_FULL_SCAN_BLOCKS", 30);
    let deep_calls       = env_u64("LIQ_DEEP_CALLS_PER_TICK", 3) as usize;
    let min_profit       = env_f64("LIQ_MIN_PROFIT_USD", 20.0);
    let hot_band         = env_f64("LIQ_HOT_BAND", 1.15);
    let eval_min_debt    = env_f64("LIQ_EVAL_MIN_DEBT_USD", 50.0);
    let alert_cooldown   = env_u64("LIQ_ALERT_COOLDOWN_SECS", 600);

    let params = LiqParams { min_net_profit_usd: min_profit, ..LiqParams::default() };

    info!("🩺 Ликвидационный DAEMON (Aave V3 / Base) — Фаза 3c (paper-trading)");

    // ── Стартовые чтения ─────────────────────────────────────────────────
    let addrs = aave::resolve_addresses(&http).await?;
    if addrs.data_provider == Address::ZERO || addrs.oracle == Address::ZERO {
        return Err(anyhow::anyhow!("Не резолвнулись Oracle/DataProvider Aave"));
    }
    let reserves = aave::fetch_reserves(&http).await?;
    let infos    = aave::fetch_reserve_infos(&http).await?;          // decimals/bonus — статичны
    let mut prices = aave::fetch_asset_prices(&http, addrs.oracle, &reserves).await?; // обновляем на полном скане

    let client = reqwest::Client::builder().timeout(Duration::from_secs(30)).build()?;
    let mut index = PositionIndex::load(state_file.clone().into(), deploy_floor);

    info!(
        oracle = %addrs.oracle, reserves = reserves.len(),
        indexed = index.len(), min_profit = format!("${:.0}", min_profit),
        hot_band, "▶️ Daemon запущен"
    );

    let tg: Option<TelegramBot> = match (env::var("TELEGRAM_BOT_TOKEN").ok(), env::var("TELEGRAM_CHAT_ID").ok()) {
        (Some(t), Some(c)) => {
            let bot = TelegramBot::new(t, c);
            bot.send("🩺 <b>Ликвидатор-daemon запущен</b>\nРежим: paper-trading (наблюдение, без газа)").await;
            Some(bot)
        }
        _ => { info!("Telegram отключён (нет TELEGRAM_BOT_TOKEN/CHAT_ID)"); None }
    };

    // ── Состояние цикла ──────────────────────────────────────────────────
    let mut last_block:   u64 = 0;
    let mut full_scan_at: u64 = 0; // 0 → первый тик делает полный скан
    let mut hot: Vec<Address> = Vec::new();
    let mut last_seen:  HashMap<Address, Instant> = HashMap::new(); // троттлинг eval/alert
    let mut unique_targets: HashSet<Address> = HashSet::new();
    let mut targets_seen:  u64 = 0;
    let mut potential_net: f64 = 0.0;
    let started = Instant::now();
    let mut last_heartbeat = Instant::now();
    let mut ticks: u64 = 0;

    loop {
        let head = match indexer::chain_head(&http).await {
            Ok(h)  => h,
            Err(e) => { warn!("chain_head: {} — пауза 3с", e); sleep(Duration::from_secs(3)).await; continue; }
        };
        if head <= last_block {
            sleep(Duration::from_millis(1500)).await;
            continue;
        }
        last_block = head;
        ticks += 1;

        // forward-индекс новых блоков + фоновый deep-backfill
        if let Err(e) = index.sync_forward(&client, &http, head, window_blocks).await {
            warn!("sync_forward: {}", e);
        }
        let _ = index.deep_index_step(&client, &http, deep_calls).await;
        if ticks % 15 == 0 { let _ = index.save(); }

        // ── Выбор когорты для рефреша HF ──
        let do_full = head >= full_scan_at;
        let cohort: Vec<Address> = if do_full {
            full_scan_at = head + full_scan_blocks;
            if let Ok(p) = aave::fetch_asset_prices(&http, addrs.oracle, &reserves).await { prices = p; }
            index.user_addresses()
        } else {
            hot.clone()
        };
        if cohort.is_empty() { sleep(Duration::from_millis(500)).await; continue; }

        let data = match aave::batch_user_account_data(&http, &cohort).await {
            Ok(d)  => d,
            Err(e) => { warn!("batch HF: {}", e); continue; }
        };

        if do_full {
            hot = data.iter()
                .filter(|d| { let hf = d.hf(); hf.is_finite() && hf < hot_band })
                .map(|d| d.user)
                .collect();
            let (bw, floor) = index.deep_progress();
            info!(
                head, indexed = index.len(), scanned = cohort.len(),
                hot = hot.len(), deep_to = bw, deep_floor = floor,
                "🔄 Полный скан HF"
            );
        }

        // ── Оценка ликвидируемых (HF<1) с долгом ≥ порога ──
        for d in data.iter().filter(|d| d.is_liquidatable()) {
            if d.debt_usd() < eval_min_debt { continue; } // отсекаем пыль без RPC
            // троттлинг: не пере-оцениваем одного юзера чаще cooldown
            if last_seen.get(&d.user).map_or(false, |t| t.elapsed().as_secs() < alert_cooldown) {
                continue;
            }
            last_seen.insert(d.user, Instant::now());

            let ur = match aave::get_user_reserves(&http, addrs.data_provider, d.user, &reserves).await {
                Ok(v)  => v,
                Err(_) => continue,
            };
            let op = match liquidation::evaluate(d, &ur, &infos, &prices, &params) {
                Some(op) => op,
                None     => continue,
            };
            if !op.is_target(&params) { continue; }

            targets_seen += 1;
            if unique_targets.insert(op.user) { potential_net += op.net_profit_usd; }
            info!(
                "🎯 ЦЕЛЬ HF={:.4} долг {} ${:.0} → залог {} (бонус {:.1}%) | НЕТТО ${:.2} | {}",
                op.hf, aave::token_symbol(op.debt_asset), op.debt_to_cover_usd,
                aave::token_symbol(op.collateral_asset), op.bonus_pct * 100.0,
                op.net_profit_usd, op.user
            );
            if let Some(bot) = &tg {
                bot.send(&format!(
                    "🎯 <b>Ликвидация-цель</b> (paper)\n\
                     HF: {:.4}\n\
                     Долг: {} ${:.0} → залог {} (бонус {:.1}%)\n\
                     <b>Нетто: ${:.2}</b>\n\
                     <code>{}</code>",
                    op.hf, aave::token_symbol(op.debt_asset), op.debt_to_cover_usd,
                    aave::token_symbol(op.collateral_asset), op.bonus_pct * 100.0,
                    op.net_profit_usd, op.user
                )).await;
            }
        }

        // ── Heartbeat раз в 30 мин ──
        if last_heartbeat.elapsed().as_secs() >= 1800 {
            last_heartbeat = Instant::now();
            let mins = started.elapsed().as_secs() / 60;
            info!(
                uptime_min = mins, ticks, indexed = index.len(),
                targets_seen, unique = unique_targets.len(),
                potential_net = format!("${:.2}", potential_net),
                "💓 Heartbeat"
            );
            if let Some(bot) = &tg {
                let (bw, floor) = index.deep_progress();
                let backfill = if bw <= floor { "✅".to_string() }
                               else { format!("{:.0}%", 100.0 * (head - bw) as f64 / (head - floor).max(1) as f64) };
                bot.send(&format!(
                    "💓 <b>Daemon жив</b>\n\
                     ⏱ Uptime: {} мин\n\
                     📚 Индекс: {} позиций (backfill {})\n\
                     🎯 Целей видено: {} (уникальных {})\n\
                     💵 Потенц. нетто: <b>${:.2}</b>",
                    mins, index.len(), backfill,
                    targets_seen, unique_targets.len(), potential_net
                )).await;
            }
        }
    }
}

fn env_u64(key: &str, default: u64) -> u64 {
    env::var(key).ok().and_then(|s| s.parse().ok()).unwrap_or(default)
}
fn env_f64(key: &str, default: f64) -> f64 {
    env::var(key).ok().and_then(|s| s.parse().ok()).unwrap_or(default)
}
