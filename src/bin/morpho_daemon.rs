//! Morpho paper-daemon (СТАДИЯ 1.5): непрерывно считаем HF позиций Morpho и меряем НАШЕ
//! ПОКРЫТИЕ реальных ликвидаций — и в разрезе РЫНКОВ (Morpho фрагментирован: важно найти
//! рынки, где мы успеваем, а не общий ноль как на Aave).
//!
//! Для каждого события Liquidate: знали ли позицию (в индексе) / держали ли в hot.
//! heartbeat: real_liqs / known / staged + топ-рынки по ликвидациям с нашим покрытием.
//!
//! Read-only, газа/ключа не нужно. Бесплатный RPC (failover по списку из .env).
//!
//! Запуск: cargo run --release --bin morpho_daemon
//! Env: RPC_HTTP_URL(+FLASHBLOCKS_RPC_URL/RPC_HTTP_URL_2/3); TELEGRAM_*;
//!      MORPHO_WINDOW_DAYS(7) MORPHO_SWEEP(300) MORPHO_HOT_CAP(500) MORPHO_HOT_BAND(1.05)
//!      MORPHO_MIN_DEBT(100) MORPHO_POLL_MS(3000)

use std::collections::{HashMap, HashSet};
use std::env;
use std::time::{Duration, Instant};

use alloy::primitives::{Address, B256};
use mev_arb_bot::morpho::{self, MarketParams};
use mev_arb_bot::telegram::TelegramBot;
use mev_arb_bot::{aave, indexer};
use tokio::time::sleep;
use tracing::{info, warn};
use tracing_subscriber::filter::LevelFilter;
use tracing_subscriber::prelude::*;

const BLOCKS_PER_DAY: u64 = 43_200;

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    tracing_subscriber::registry()
        .with(tracing_subscriber::fmt::layer().with_target(false))
        .with(tracing_subscriber::EnvFilter::try_from_default_env()
            .unwrap_or_else(|_| tracing_subscriber::EnvFilter::new("info")))
        .with(LevelFilter::INFO)
        .init();

    dotenvy::dotenv().ok();
    let endpoints = build_endpoints();
    if endpoints.is_empty() { return Err(anyhow::anyhow!("нет HTTP RPC в .env")); }

    // 30 дней: ликвидируются часто СТАРЫЕ заёмщики — 7-дневное окно их не знало (фикс 2026-07-06).
    let window_days = env_u64("MORPHO_WINDOW_DAYS", 30);
    let sweep_n     = env_u64("MORPHO_SWEEP", 300) as usize;
    let hot_cap     = env_u64("MORPHO_HOT_CAP", 500) as usize;
    let poll_ms     = env_u64("MORPHO_POLL_MS", 3_000);
    let hot_band    = env_f64("MORPHO_HOT_BAND", 1.05);
    let min_debt    = env_f64("MORPHO_MIN_DEBT", 100.0);
    // Окно «недавно держали в hot»: позиция могла быть near-risk за миг до ликвидации.
    let staged_window = env_u64("MORPHO_STAGED_WINDOW_SECS", 3600);

    info!("🏗️ Morpho paper-daemon (Стадия 1.5) — покрытие ликвидаций по рынкам");
    info!(rpc = endpoints.len(), sweep_n, hot_cap, hot_band, min_debt, "параметры");

    let tg: Option<TelegramBot> = match (env::var("TELEGRAM_BOT_TOKEN").ok(), env::var("TELEGRAM_CHAT_ID").ok()) {
        (Some(t), Some(c)) => { let b = TelegramBot::new(t, c);
            b.send("🏗️ <b>Morpho paper-daemon запущен</b>\nМеряем покрытие ликвидаций (read-only)").await; Some(b) }
        _ => None,
    };

    // RPC-ротация
    let mut rpc_idx = 0usize; let mut rpc_fail = 0u32; let mut rotations = 0u32; let mut rpc_down = false;

    // AaveOracle (для цен loan-токенов)
    let aave_oracle = loop {
        match aave::resolve_addresses(&endpoints[rpc_idx]).await {
            Ok(a) if a.oracle != Address::ZERO => break a.oracle,
            _ => { rpc_idx = (rpc_idx + 1) % endpoints.len(); rotations += 1;
                   if rotations >= endpoints.len() as u32 { warn!("старт: все RPC молчат — пауза 10с"); sleep(Duration::from_secs(10)).await; rotations = 0; } }
        }
    };
    rotations = 0;

    // ── Bootstrap индекса: (market id, borrower) за окно ──
    let head0 = indexer::chain_head(&endpoints[rpc_idx]).await?;
    let boot_from = head0.saturating_sub(window_days * BLOCKS_PER_DAY);
    info!(from = boot_from, head = head0, "🪟 bootstrap индекса Morpho");
    let mut known: HashSet<(B256, Address)> = morpho::scan_borrowers(&endpoints[rpc_idx], boot_from, head0).await.into_iter().collect();
    info!(positions = known.len(), "📚 индекс собран");

    // Параметры всех рынков в индексе (статические).
    let mut params: HashMap<B256, MarketParams> = HashMap::new();
    refresh_params(&endpoints[rpc_idx], aave_oracle, &known, &mut params).await;

    // Состояние цикла
    let mut last_block = head0;
    let mut last_liq_block = head0;
    let mut all: Vec<(B256, Address)> = Vec::new();
    let mut sweep_cursor = 0usize;
    let mut refresh_all = true;
    let mut hot: Vec<(B256, Address)> = Vec::new();
    // Журнал «когда позиция была в hot» — для корректного staged (событие Liquidate
    // приходит уже ПОСЛЕ ликвидации, текущий hot её не содержит; смотрим недавнее прошлое).
    let mut seen_hot: HashMap<(B256, Address), Instant> = HashMap::new();
    let mut real_liqs = 0u64; let mut cov_known = 0u64; let mut cov_staged = 0u64;
    let mut liqs_sized = 0u64;    // оценены в USD и ≥ min_debt (наш целевой размер)
    let mut liqs_unpriced = 0u64; // экзотика: loan-токен вне AaveOracle / рынок вне params
    let mut per_market: HashMap<B256, (u64, u64)> = HashMap::new(); // (liqs, staged)
    let started = Instant::now();
    let mut last_hb = Instant::now();
    let mut ticks = 0u64;

    loop {
        // ── Heartbeat (по времени) ──
        if last_hb.elapsed().as_secs() >= 1800 {
            last_hb = Instant::now();
            let mins = started.elapsed().as_secs() / 60;
            let status = if rpc_down { "⚠️ RPC DOWN" } else { "🟢 OK" };
            info!(uptime_min = mins, ticks, positions = known.len(), hot = hot.len(),
                  real_liqs, sized = liqs_sized, unpriced = liqs_unpriced,
                  known = cov_known, staged = cov_staged, rpc = status, "💓 Heartbeat");
            // Топ-рынки по ликвидациям + наше покрытие
            let mut mk: Vec<(B256, (u64, u64))> = per_market.iter().map(|(k, v)| (*k, *v)).collect();
            mk.sort_by(|a, b| b.1 .0.cmp(&a.1 .0));
            let mut lines = String::new();
            for (id, (l, s)) in mk.iter().take(6) {
                let loan = params.get(id).map(|p| aave::token_symbol(p.loan)).unwrap_or_else(|| "?".into());
                let ids = format!("{:?}", id); let short = &ids[..10.min(ids.len())];
                info!("  рынок {} ({}) — ликвидаций {}, у нас в hot было {}", short, loan, l, s);
                lines.push_str(&format!("\n{} {}: {} лик / {} наши", short, loan, l, s));
            }
            if let Some(b) = &tg {
                b.send(&format!(
                    "💓 <b>Morpho daemon</b> ({})\n⏱ {} мин | позиций {} | hot {}\n\
                     💥 Ликвидаций: {} (наш размер {}, экзотика {})\n\
                     👁 Знали {} / держали в hot {}\n<b>Топ-рынки:</b>{}",
                    status, mins, known.len(), hot.len(),
                    real_liqs, liqs_sized, liqs_unpriced, cov_known, cov_staged, lines
                )).await;
            }
        }

        let http = endpoints[rpc_idx].clone();

        // ── Голова + failover ──
        let head = match indexer::chain_head(&http).await {
            Ok(h) => { if rpc_down { rpc_down = false; info!("✅ RPC восстановлен"); }
                       rpc_fail = 0; rotations = 0; h }
            Err(e) => {
                rpc_fail += 1; warn!(rpc = %short(&http), "chain_head: {} (fail {})", e, rpc_fail);
                if rpc_fail >= 2 && endpoints.len() > 1 { rpc_idx = (rpc_idx + 1) % endpoints.len(); rpc_fail = 0; rotations += 1; }
                if rotations >= endpoints.len() as u32 && !rpc_down { rpc_down = true;
                    if let Some(b) = &tg { b.send("⚠️ <b>RPC недоступен</b> — ретраю").await; } }
                sleep(Duration::from_secs(3)).await; continue;
            }
        };
        if head <= last_block { sleep(Duration::from_millis(poll_ms)).await; continue; }

        // ── Forward-индекс новых Borrow ──
        let new_pairs = morpho::scan_borrowers(&http, last_block + 1, head).await;
        let mut new_ids: Vec<B256> = Vec::new();
        for (id, u) in new_pairs {
            if known.insert((id, u)) { if !params.contains_key(&id) { new_ids.push(id); } }
        }
        if !new_ids.is_empty() {
            let ids: Vec<B256> = new_ids.into_iter().collect::<HashSet<_>>().into_iter().collect();
            let p = morpho::fetch_market_params(&http, aave_oracle, &ids).await;
            params.extend(p);
        }
        last_block = head;
        ticks += 1;

        // ── Снимок для sweep ──
        if refresh_all || all.is_empty() { all = known.iter().copied().collect(); refresh_all = false;
            if sweep_cursor >= all.len() { sweep_cursor = 0; } }
        if all.is_empty() { sleep(Duration::from_millis(poll_ms)).await; continue; }
        let total = all.len();

        // ── Набор на скан: sweep-чанк + hot ──
        let n = sweep_n.min(total);
        let end = sweep_cursor + n;
        let mut batch: Vec<(B256, Address)> = (sweep_cursor..end).map(|i| all[i % total]).collect();
        if end >= total { sweep_cursor = 0; refresh_all = true; } else { sweep_cursor = end; }
        let mut seen: HashSet<(B256, Address)> = batch.iter().copied().collect();
        for &h in &hot { if seen.insert(h) { batch.push(h); } }

        // ── Свежая динамика рынков батча + позиции ──
        let batch_ids: Vec<B256> = batch.iter().map(|(id, _)| *id).collect::<HashSet<_>>().into_iter().collect();
        let dyn_ = morpho::fetch_market_dyn(&http, &params, &batch_ids).await;
        let positions = morpho::fetch_positions(&http, &batch).await;

        // ── HF + пересборка hot ──
        let mut near: Vec<((B256, Address), f64)> = Vec::new();
        for (id, user, bs, coll) in &positions {
            let (p, d) = match (params.get(id), dyn_.get(id)) { (Some(p), Some(d)) => (p, d), _ => continue };
            let hf = morpho::compute_hf(*bs, *coll, p, d);
            if !hf.is_finite() { continue; }
            // ФИКС 2026-07-06: экзотические рынки (loan вне AaveOracle → loan_usd=0) держим
            // в hot ПО HF — USD-фильтр к ним НЕ применяем, иначе теряем наименее контестную
            // нишу (именно там шли ликвидации в затишье). HF от USD-цены не зависит.
            let priced = p.loan_usd > 0.0;
            let debt_usd = morpho::borrowed_raw(*bs, d) / 10f64.powi(p.loan_dec) * p.loan_usd;
            let size_ok = !priced || debt_usd >= min_debt;
            if hf < hot_band && size_ok { near.push(((*id, *user), hf)); }
        }
        near.sort_by(|a, b| a.1.partial_cmp(&b.1).unwrap_or(std::cmp::Ordering::Equal));
        near.truncate(hot_cap);
        hot = near.into_iter().map(|(p, _)| p).collect();
        // Запоминаем момент, когда позиция была near-risk (для staged в недавнем прошлом).
        let now = Instant::now();
        for &h in &hot { seen_hot.insert(h, now); }
        // Периодически чистим протухшие записи (за пределами окна).
        if ticks % 200 == 0 { seen_hot.retain(|_, t| t.elapsed().as_secs() < staged_window); }

        // ── ИНСТРУМЕНТ: покрытие реальных ликвидаций (по рынкам) ──
        if head > last_liq_block {
            if let Ok(liqs) = morpho::scan_liquidations(&http, last_liq_block + 1, head).await {
                for lq in &liqs {
                    // ФИКС 2026-07-06: считаем ВСЕ события (ground truth), ДО фильтров.
                    // Раньше `if dusd < min_debt { continue }` стоял первым — экзотические
                    // рынки (loan вне AaveOracle → dusd=0) молча выпадали: real_liqs=0
                    // при 16 реальных событиях/день.
                    real_liqs += 1;
                    let dusd = params.get(&lq.id).map(|p| morpho::u256_f64(lq.repaid) / 10f64.powi(p.loan_dec) * p.loan_usd).unwrap_or(0.0);
                    if dusd <= 0.0 { liqs_unpriced += 1; } else if dusd >= min_debt { liqs_sized += 1; }
                    let key = (lq.id, lq.borrower);
                    let kn = known.contains(&key);
                    // staged = держали в hot В НЕДАВНЕМ ПРОШЛОМ (за миг до ликвидации),
                    // а не сейчас (сейчас позиция уже погашена и «здорова»).
                    let st = seen_hot.get(&key).map_or(false, |t| t.elapsed().as_secs() < staged_window);
                    if kn { cov_known += 1; }
                    if st { cov_staged += 1; }
                    let e = per_market.entry(lq.id).or_insert((0, 0));
                    e.0 += 1; if st { e.1 += 1; }
                    let loan = params.get(&lq.id).map(|p| aave::token_symbol(p.loan)).unwrap_or_else(|| "?".into());
                    info!("💥 Morpho-ликвидация {} ${:.0} | знали={} в_hot={} | заёмщик {}",
                          loan, dusd, kn, st, lq.borrower);
                }
            }
            last_liq_block = head;
        }

        if ticks % 120 == 0 {
            info!(head, positions = known.len(), hot = hot.len(), sweep = format!("{}/{}", sweep_cursor, total),
                  scanned = batch.len(), real_liqs, staged = cov_staged, "🔄 скан Morpho");
        }
    }
}

async fn refresh_params(http: &str, aave_oracle: Address, known: &HashSet<(B256, Address)>, params: &mut HashMap<B256, MarketParams>) {
    let ids: Vec<B256> = known.iter().map(|(id, _)| *id).collect::<HashSet<_>>().into_iter().collect();
    let p = morpho::fetch_market_params(http, aave_oracle, &ids).await;
    info!(markets = p.len(), "📐 параметры рынков загружены");
    params.extend(p);
}

fn build_endpoints() -> Vec<String> {
    let mut v: Vec<String> = Vec::new();
    for key in ["RPC_HTTP_URL", "FLASHBLOCKS_RPC_URL", "RPC_HTTP_URL_2", "RPC_HTTP_URL_3"] {
        if let Ok(u) = env::var(key) { let u = u.trim().to_string();
            if u.starts_with("http") && !v.contains(&u) { v.push(u); } }
    }
    v
}
fn short(url: &str) -> String { url.split("://").nth(1).and_then(|s| s.split('/').next()).unwrap_or(url).to_string() }
fn env_u64(k: &str, d: u64) -> u64 { env::var(k).ok().and_then(|s| s.parse().ok()).unwrap_or(d) }
fn env_f64(k: &str, d: f64) -> f64 { env::var(k).ok().and_then(|s| s.parse().ok()).unwrap_or(d) }
