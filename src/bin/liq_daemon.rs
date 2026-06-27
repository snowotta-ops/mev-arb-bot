//! Ликвидационный DAEMON (Aave V3, Base) — ФАЗА 3c: непрерывный paper-trading наблюдатель.
//!
//! Цикл (поллинг головы цепи, ~3с — ликвидации это гонка в СЕКУНДАХ, WS не нужен):
//!   • forward-индексация новых Borrow + фоновый deep-backfill (бюджет на тик);
//!   • ОГРАНИЧЕННЫЙ скан HF: rotating-sweep по индексу (чанк за тик) + «горячая» когорта
//!     (ближайшие к HF=1), оба с жёстким лимитом вызовов на тик → RPC ровный, без залпов;
//!   • при HF<1 и долге ≥ порога → расчёт сделки; 🎯ЦЕЛЬ (нетто≥$20) лог + Telegram;
//!   • статистика (целей видено, уникальных, потенц. нетто) = оценка hit-rate.
//!
//! ВАЖНО (урок 2026-06-26): индекс может быть огромным (200k+). НЕЛЬЗЯ сканировать всех
//! разом — getUserAccountData по 200k = тысячи RPC-вызовов залпом, free-RPC их режет и
//! скан не доходит до конца → 0 целей. Поэтому работа на тик ОГРАНИЧЕНА (sweep+hot).
//!
//! ОТКАЗОУСТОЙЧИВОСТЬ: список HTTP-RPC из .env; ротация при сбое; Telegram-алерт RPC down/up;
//! heartbeat по времени (идёт даже при сбоях RPC). Газ НЕ тратит, ключ НЕ нужен.
//!
//! Env: RPC_HTTP_URL(+FLASHBLOCKS_RPC_URL/RPC_HTTP_URL_2/3); TELEGRAM_*;
//!      LIQ_MIN_PROFIT_USD(20) LIQ_HOT_BAND(1.04) LIQ_HOT_CAP(600) LIQ_SWEEP_PER_TICK(500)
//!      LIQ_EVAL_MIN_DEBT_USD(50) LIQ_ALERT_COOLDOWN_SECS(600) LIQ_POLL_MS(3000)
//!      LIQ_DEEP_CALLS_PER_TICK(2) LIQ_WINDOW_BLOCKS(302400) LIQ_DEPLOY_BLOCK(2000000)

use std::collections::{HashMap, HashSet};
use std::env;
use std::time::{Duration, Instant};

use alloy::primitives::{Address, U256};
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

    let endpoints = build_endpoints();
    if endpoints.is_empty() {
        return Err(anyhow::anyhow!("нет HTTP RPC эндпойнтов в .env (RPC_HTTP_URL/FLASHBLOCKS_RPC_URL)"));
    }

    let state_file     = env::var("LIQ_STATE_FILE").unwrap_or_else(|_| "liquidator_state.json".into());
    let window_blocks  = env_u64("LIQ_WINDOW_BLOCKS", 302_400);
    let deploy_floor   = env_u64("LIQ_DEPLOY_BLOCK", 2_000_000);
    let deep_calls     = env_u64("LIQ_DEEP_CALLS_PER_TICK", 2) as usize;
    let sweep_per_tick = env_u64("LIQ_SWEEP_PER_TICK", 500) as usize;
    let hot_cap        = env_u64("LIQ_HOT_CAP", 600) as usize;
    let poll_ms        = env_u64("LIQ_POLL_MS", 3_000);
    let min_profit     = env_f64("LIQ_MIN_PROFIT_USD", 20.0);
    // Полоса «горячих»: шире 1.04 — чтобы заранее держать позиции, которые на обновлении
    // оракула могут разом упасть под 1. Инструмент live-трекинга покажет, достаточно ли.
    let hot_band       = env_f64("LIQ_HOT_BAND", 1.08);
    // Порог долга: ниже него ликвидация не может дать нетто $20 даже при 10% бонусе и
    // 100% close-factor → не трекаем (иначе пыль под HF=1 забивает hot и жрёт RPC).
    let eval_min_debt  = env_f64("LIQ_EVAL_MIN_DEBT_USD", 200.0);
    let alert_cooldown = env_u64("LIQ_ALERT_COOLDOWN_SECS", 600);
    // Потолок оценок (get_user_reserves) за тик — против всплеска RPC, если много
    // ликвидируемых сразу. Остаток оценится на следующих тиках.
    let max_evals_tick = env_u64("LIQ_MAX_EVALS_PER_TICK", 25) as usize;

    let params = LiqParams { min_net_profit_usd: min_profit, ..LiqParams::default() };

    info!("🩺 Ликвидационный DAEMON (Aave V3 / Base) — Фаза 3c (paper-trading)");
    info!(rpc_count = endpoints.len(), first = %short(&endpoints[0]),
          sweep_per_tick, hot_cap, hot_band, "🔌 RPC + параметры скана");

    let tg: Option<TelegramBot> = match (env::var("TELEGRAM_BOT_TOKEN").ok(), env::var("TELEGRAM_CHAT_ID").ok()) {
        (Some(t), Some(c)) => {
            let bot = TelegramBot::new(t, c);
            bot.send("🩺 <b>Ликвидатор-daemon запущен</b>\nРежим: paper-trading (наблюдение, без газа)").await;
            Some(bot)
        }
        _ => { info!("Telegram отключён (нет TELEGRAM_BOT_TOKEN/CHAT_ID)"); None }
    };

    // ── RPC-ротация ──────────────────────────────────────────────────────
    let mut rpc_idx:   usize = 0;
    let mut rpc_fail:  u32   = 0;
    let mut rotations: u32   = 0;
    let mut rpc_down:  bool  = false;

    // ── Стартовые чтения на первом живом эндпойнте ───────────────────────
    let (addrs, reserves, infos) = loop {
        let http = &endpoints[rpc_idx];
        match bootstrap(http).await {
            Ok(v) => break v,
            Err(e) => {
                warn!(rpc = %short(http), "старт: {} — пробую следующий RPC", e);
                rpc_idx = (rpc_idx + 1) % endpoints.len();
                rotations += 1;
                if rotations >= endpoints.len() as u32 {
                    warn!("все RPC недоступны на старте — пауза 10с");
                    sleep(Duration::from_secs(10)).await;
                    rotations = 0;
                }
            }
        }
    };
    rotations = 0;

    let client = reqwest::Client::builder().timeout(Duration::from_secs(30)).build()?;
    let mut prices = aave::fetch_asset_prices(&endpoints[rpc_idx], addrs.oracle, &reserves).await.unwrap_or_default();
    let mut index = PositionIndex::load(state_file.into(), deploy_floor);

    info!(oracle = %addrs.oracle, reserves = reserves.len(), indexed = index.len(),
          min_profit = format!("${:.0}", min_profit), "▶️ Daemon запущен");

    // ── Состояние цикла ──────────────────────────────────────────────────
    let mut last_block:   u64 = 0;
    let mut hot: Vec<Address> = Vec::new();
    let mut all: Vec<Address> = Vec::new(); // снимок индекса для sweep (обновляется раз в проход)
    let mut sweep_cursor: usize = 0;
    let mut refresh_all = true;
    let mut last_seen:  HashMap<Address, Instant> = HashMap::new();
    let mut unique_targets: HashSet<Address> = HashSet::new();
    let mut targets_seen:  u64 = 0;
    let mut potential_net: f64 = 0.0;
    // Инструмент сверки с реальностью: сколько РЕАЛЬНЫХ ликвидаций случилось в сети и какое
    // наше покрытие (знали позицию / держали в hot / успели пометить целью ДО ликвидации).
    let mut last_liq_block: u64 = 0;
    let mut real_liqs:    u64 = 0; // всего ликвидаций в сети (значимого размера) за наблюдение
    let mut liqs_known:   u64 = 0; // из них были в нашем индексе
    let mut liqs_staged:  u64 = 0; // из них были в hot (мы их «вели»)
    let mut liqs_flagged: u64 = 0; // из них мы успели пометить целью до ликвидации
    let started = Instant::now();
    let mut last_heartbeat   = Instant::now();
    let mut last_price_fetch = Instant::now();
    let mut ticks: u64 = 0;

    loop {
        // ── Heartbeat ПО ВРЕМЕНИ (независимо от RPC) ──
        if last_heartbeat.elapsed().as_secs() >= 1800 {
            last_heartbeat = Instant::now();
            let mins = started.elapsed().as_secs() / 60;
            let (bw, floor) = index.deep_progress();
            let status = if rpc_down { "⚠️ RPC DOWN" } else { "🟢 OK" };
            info!(uptime_min = mins, ticks, indexed = index.len(), hot = hot.len(),
                  sweep = format!("{}/{}", sweep_cursor, all.len()),
                  targets_seen, unique = unique_targets.len(),
                  potential_net = format!("${:.2}", potential_net),
                  real_liqs, known = liqs_known, staged = liqs_staged, flagged = liqs_flagged,
                  rpc = status, "💓 Heartbeat");
            if let Some(bot) = &tg {
                let backfill = if bw <= floor { "✅".to_string() }
                    else { format!("{:.0}%", 100.0 * (last_block.max(bw) - bw) as f64 / (last_block.max(bw) - floor).max(1) as f64) };
                bot.send(&format!(
                    "💓 <b>Daemon жив</b> ({})\n⏱ Uptime: {} мин\n📚 Индекс: {} (backfill {}, hot {})\n\
                     🎯 Целей: {} (уник. {}), потенц. <b>${:.2}</b>\n\
                     💥 Реальных ликвидаций: {} | знали {} / в hot {} / видели целью {}",
                    status, mins, index.len(), backfill, hot.len(),
                    targets_seen, unique_targets.len(), potential_net,
                    real_liqs, liqs_known, liqs_staged, liqs_flagged
                )).await;
            }
        }

        let http = endpoints[rpc_idx].clone();

        // ── Голова цепи + ротация при сбое ──
        let head = match indexer::chain_head(&http).await {
            Ok(h) => {
                if rpc_down {
                    rpc_down = false;
                    info!(rpc = %short(&http), "✅ RPC восстановлен");
                    if let Some(b) = &tg { b.send(&format!("✅ <b>RPC восстановлен</b> ({})", short(&http))).await; }
                }
                rpc_fail = 0; rotations = 0;
                h
            }
            Err(e) => {
                rpc_fail += 1;
                warn!(rpc = %short(&http), "chain_head: {} (fail {})", e, rpc_fail);
                if rpc_fail >= 2 && endpoints.len() > 1 {
                    rpc_idx = (rpc_idx + 1) % endpoints.len();
                    rpc_fail = 0;
                    rotations += 1;
                    info!(next = %short(&endpoints[rpc_idx]), "↻ переключаюсь на следующий RPC");
                }
                if rotations >= endpoints.len() as u32 && !rpc_down {
                    rpc_down = true;
                    warn!("все {} RPC недоступны", endpoints.len());
                    if let Some(b) = &tg {
                        b.send(&format!("⚠️ <b>RPC недоступен</b>\nВсе {} эндпойнта молчат. Daemon ретраит, газ не тратится.", endpoints.len())).await;
                    }
                }
                sleep(Duration::from_secs(3)).await;
                continue;
            }
        };

        if head <= last_block {
            sleep(Duration::from_millis(poll_ms)).await;
            continue;
        }
        last_block = head;
        ticks += 1;

        // ── Индексация: forward + фоновый deep-backfill ──
        if let Err(e) = index.sync_forward(&client, &http, head, window_blocks).await {
            warn!("sync_forward: {}", e);
        }
        let _ = index.deep_index_step(&client, &http, deep_calls).await;
        if ticks % 20 == 0 { let _ = index.save(); }

        // ── Цены: рефреш по таймеру (раз в 60с) ──
        if last_price_fetch.elapsed().as_secs() >= 60 {
            last_price_fetch = Instant::now();
            if let Ok(p) = aave::fetch_asset_prices(&http, addrs.oracle, &reserves).await { prices = p; }
        }

        // ── Снимок индекса для sweep (обновляем в начале каждого прохода) ──
        if refresh_all || all.is_empty() {
            all = index.user_addresses();
            refresh_all = false;
            if sweep_cursor >= all.len() { sweep_cursor = 0; }
        }
        if all.is_empty() { sleep(Duration::from_millis(poll_ms)).await; continue; }
        let total = all.len();

        // ── Набор на скан: чанк sweep + горячая когорта (дедуп, ОГРАНИЧЕНО) ──
        let n   = sweep_per_tick.min(total);
        let end = sweep_cursor + n;
        let mut scan_set: Vec<Address> = (sweep_cursor..end).map(|i| all[i % total]).collect();
        if end >= total { sweep_cursor = 0; refresh_all = true; } else { sweep_cursor = end; }

        let mut seen: HashSet<Address> = scan_set.iter().copied().collect();
        for &h in &hot { if seen.insert(h) { scan_set.push(h); } }

        let data = match aave::batch_user_account_data(&http, &scan_set).await {
            Ok(d)  => d,
            Err(e) => { warn!(users = scan_set.len(), "batch HF: {}", e); continue; }
        };

        // ── Пересборка горячей когорты: ближайшие к HF=1 ЗНАЧИМОГО размера (≥ порога),
        //    до cap. Фильтр по размеру критичен: иначе пыль под HF=1 (сотни брошенных
        //    мини-позиций) вытесняет реальные крупные позиции на грани. ──
        let mut near: Vec<(Address, f64)> = data.iter().filter_map(|d| {
            let hf = d.hf();
            if hf.is_finite() && hf < hot_band && d.debt_usd() >= eval_min_debt { Some((d.user, hf)) } else { None }
        }).collect();
        near.sort_by(|a, b| a.1.partial_cmp(&b.1).unwrap_or(std::cmp::Ordering::Equal));
        near.truncate(hot_cap);
        hot = near.into_iter().map(|(a, _)| a).collect();

        // ── Оценка ликвидируемых (HF<1, долг ≥ порога), с потолком на тик ──
        let mut evals = 0usize;
        for d in data.iter().filter(|d| d.is_liquidatable()) {
            if d.debt_usd() < eval_min_debt { continue; }
            if last_seen.get(&d.user).map_or(false, |t| t.elapsed().as_secs() < alert_cooldown) { continue; }
            if evals >= max_evals_tick { break; } // остаток — на следующих тиках
            evals += 1;
            last_seen.insert(d.user, Instant::now());

            let ur = match aave::get_user_reserves(&http, addrs.data_provider, d.user, &reserves).await {
                Ok(v)  => v,
                Err(_) => continue,
            };
            let op = match liquidation::evaluate(d, &ur, &infos, &prices, &params) {
                Some(op) if op.is_target(&params) => op,
                _ => continue,
            };

            targets_seen += 1;
            if unique_targets.insert(op.user) { potential_net += op.net_profit_usd; }
            info!(
                "🎯 ЦЕЛЬ HF={:.4} долг {} ${:.0} → залог {} (бонус {:.1}%) | НЕТТО ${:.2} | {}",
                op.hf, aave::token_symbol(op.debt_asset), op.debt_to_cover_usd,
                aave::token_symbol(op.collateral_asset), op.bonus_pct * 100.0, op.net_profit_usd, op.user
            );
            if let Some(bot) = &tg {
                bot.send(&format!(
                    "🎯 <b>Ликвидация-цель</b> (paper)\nHF: {:.4}\nДолг: {} ${:.0} → залог {} (бонус {:.1}%)\n<b>Нетто: ${:.2}</b>\n<code>{}</code>",
                    op.hf, aave::token_symbol(op.debt_asset), op.debt_to_cover_usd,
                    aave::token_symbol(op.collateral_asset), op.bonus_pct * 100.0, op.net_profit_usd, op.user
                )).await;
            }
        }

        // ── ИНСТРУМЕНТ: сверка с реальностью (live LiquidationCall) ──
        // Для каждой реальной ликвидации в новых блоках логируем НАШЕ покрытие:
        // знали ли позицию, держали ли в hot, успели ли пометить целью ДО ликвидации.
        // Это отвечает на «0 целей — рынок тихий, или мы видим но медленные, или вне полосы».
        if last_liq_block == 0 {
            last_liq_block = head; // стартуем с текущей головы, историю не тянем
        } else if head > last_liq_block {
            if let Ok(liqs) = indexer::fetch_liquidations_range(&http, last_liq_block + 1, head).await {
                for ev in &liqs {
                    let dusd = liq_usd(ev.debt, ev.debt_to_cover_raw, &infos, &prices);
                    if dusd < eval_min_debt { continue; } // мелочь нам не интересна
                    real_liqs += 1;
                    let known   = index.contains(&ev.user);
                    let staged  = hot.contains(&ev.user);
                    let flagged = last_seen.contains_key(&ev.user);
                    if known   { liqs_known   += 1; }
                    if staged  { liqs_staged  += 1; }
                    if flagged { liqs_flagged += 1; }
                    info!(
                        "💥 Ликвидация долг {} ${:.0} → залог {} | знали={} в_hot={} видели_целью={} | by {} | {}",
                        aave::token_symbol(ev.debt), dusd, aave::token_symbol(ev.collateral),
                        known, staged, flagged, aave::token_symbol(ev.liquidator), ev.user
                    );
                }
            }
            last_liq_block = head;
        }

        // ── Периодический статус скана (раз в ~120 тиков ≈ 6 мин) ──
        if ticks % 120 == 0 {
            info!(head, indexed = index.len(), hot = hot.len(),
                  sweep = format!("{}/{}", sweep_cursor, total), scanned = scan_set.len(),
                  liq = data.iter().filter(|d| d.is_liquidatable()).count(),
                  "🔄 Скан HF (sweep+hot)");
        }
    }
}

/// Стартовые read-only чтения (адреса + резервы + параметры). Err → вызывающий перебирает RPC.
async fn bootstrap(http: &str) -> anyhow::Result<(aave::AaveAddresses, Vec<Address>, HashMap<Address, aave::ReserveInfo>)> {
    let addrs = aave::resolve_addresses(http).await?;
    if addrs.data_provider == Address::ZERO || addrs.oracle == Address::ZERO {
        return Err(anyhow::anyhow!("Oracle/DataProvider не резолвнулись"));
    }
    let reserves = aave::fetch_reserves(http).await?;
    if reserves.is_empty() { return Err(anyhow::anyhow!("пустой список резервов")); }
    let infos = aave::fetch_reserve_infos(http).await?;
    Ok((addrs, reserves, infos))
}

/// Список HTTP-RPC из .env (дедуп, только http(s)) для failover.
fn build_endpoints() -> Vec<String> {
    let mut v: Vec<String> = Vec::new();
    for key in ["RPC_HTTP_URL", "FLASHBLOCKS_RPC_URL", "RPC_HTTP_URL_2", "RPC_HTTP_URL_3"] {
        if let Ok(u) = env::var(key) {
            let u = u.trim().to_string();
            if u.starts_with("http") && !v.contains(&u) { v.push(u); }
        }
    }
    v
}

/// USD-стоимость суммы токена (raw/10^dec × цена/1e8) для логов ликвидаций.
fn liq_usd(
    asset: Address, raw: U256,
    infos: &HashMap<Address, aave::ReserveInfo>,
    prices: &HashMap<Address, U256>,
) -> f64 {
    let dec   = infos.get(&asset).map(|i| i.decimals).unwrap_or(18);
    let price = prices.get(&asset).copied().unwrap_or(U256::ZERO);
    u256_f64(raw) / 10f64.powi(dec) * u256_f64(price) / 1e8
}

fn u256_f64(x: U256) -> f64 {
    let max = U256::from(u128::MAX);
    if x > max { f64::MAX } else { x.to::<u128>() as f64 }
}

/// Хост RPC без токена/пути — для безопасных логов.
fn short(url: &str) -> String {
    url.split("://").nth(1).and_then(|s| s.split('/').next()).unwrap_or(url).to_string()
}

fn env_u64(key: &str, default: u64) -> u64 {
    env::var(key).ok().and_then(|s| s.parse().ok()).unwrap_or(default)
}
fn env_f64(key: &str, default: f64) -> f64 {
    env::var(key).ok().and_then(|s| s.parse().ok()).unwrap_or(default)
}
