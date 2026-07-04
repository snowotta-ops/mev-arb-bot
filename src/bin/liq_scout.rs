//! Разведка «тихих» лендингов Base — мерим КОНЦЕНТРАЦИЮ ликвидаторов.
//!
//! Вопрос: на Aave-Base 1 бот (0xD128) выгребает почти всё → соло не влезть. А есть ли
//! площадка, где ликвидации размазаны по многим (нет доминирующего профи) = незанятое место?
//!
//! Считает по истории событий ликвидаций: всего, в день, уникальных ликвидаторов, топ-10
//! по числу сделок и долю топ-3. Высокая доля топ-3 = занято профи; низкая + много уник = открыто.
//!
//! Read-only, газа/ключа не нужно. Цены не считаем — для «занято/открыто» важна доля, не USD.
//!
//! Запуск:  cargo run --release --bin liq_scout
//! Env:     RPC_HTTP_URL (обяз.); SCOUT_PROTOCOL=morpho|moonwell (дефолт morpho); SCOUT_DAYS(30)

use std::collections::HashMap;
use std::env;

use alloy::primitives::Address;
use alloy::sol;
use alloy::sol_types::SolEvent;
use mev_arb_bot::indexer;
use tracing::{info, warn};
use tracing_subscriber::filter::LevelFilter;
use tracing_subscriber::prelude::*;

const BLOCKS_PER_DAY: u64 = 43_200; // Base ~2с/блок
/// Morpho Blue (singleton) на Base — включает и мигрировавший Seamless.
const MORPHO: &str = "0xBBBBBbbBBb9cC5e90e3b3Af64bdAF62C37EEFFCb";

sol! {
    // Morpho Blue: caller (ликвидатор) — indexed topic[2], borrower — topic[3].
    event Liquidate(
        bytes32 indexed id,
        address indexed caller,
        address indexed borrower,
        uint256 repaidAssets,
        uint256 repaidShares,
        uint256 seizedAssets,
        uint256 badDebtAssets,
        uint256 badDebtShares
    );
    // Moonwell/Compound V2: НЕ indexed — liquidator в data[0]. Событие эмитит mToken (любой адрес).
    event LiquidateBorrow(
        address liquidator,
        address borrower,
        uint256 repayAmount,
        address mTokenCollateral,
        uint256 seizeTokens
    );
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    tracing_subscriber::registry()
        .with(tracing_subscriber::fmt::layer().with_target(false))
        .with(tracing_subscriber::EnvFilter::try_from_default_env()
            .unwrap_or_else(|_| tracing_subscriber::EnvFilter::new("info")))
        .with(LevelFilter::INFO)
        .init();

    dotenvy::dotenv().ok();
    let http = env::var("RPC_HTTP_URL").map_err(|_| anyhow::anyhow!("RPC_HTTP_URL не задан"))?;
    let proto = env::var("SCOUT_PROTOCOL").unwrap_or_else(|_| "morpho".into()).to_lowercase();
    let days: u64 = env::var("SCOUT_DAYS").ok().and_then(|s| s.parse().ok()).unwrap_or(30);

    // (адрес-фильтр, topic0, ликвидатор-из-topic[2]?)
    let (address, topic0, liq_in_topic2, name) = match proto.as_str() {
        "morpho" => (Some(MORPHO), format!("0x{}", hex::encode(Liquidate::SIGNATURE_HASH)), true, "Morpho Blue (+Seamless)"),
        "moonwell" => (None, format!("0x{}", hex::encode(LiquidateBorrow::SIGNATURE_HASH)), false, "Moonwell (Compound-форк Base)"),
        _ => return Err(anyhow::anyhow!("SCOUT_PROTOCOL: morpho | moonwell")),
    };

    info!("🕵️ Разведка ликвидаторов: {} — окно {} дней", name, days);

    let head  = indexer::chain_head(&http).await?;
    let start = head.saturating_sub(days * BLOCKS_PER_DAY);

    let mut counts: HashMap<Address, u64> = HashMap::new();
    let mut total: u64 = 0;
    let mut chunk: u64 = 5_000;
    let mut to = head;

    loop {
        if to < start { break; }
        let from = to.saturating_sub(chunk - 1).max(start);
        match indexer::fetch_logs_range(&http, address, &topic0, from, to).await {
            Ok(logs) => {
                for log in &logs {
                    let liq = if liq_in_topic2 {
                        log.get("topics").and_then(|t| t.as_array())
                            .and_then(|t| t.get(2)).and_then(|v| v.as_str()).and_then(topic_addr)
                    } else {
                        log.get("data").and_then(|d| d.as_str()).and_then(data0_addr)
                    };
                    if let Some(a) = liq { *counts.entry(a).or_default() += 1; total += 1; }
                }
                info!(from, to, total, "🔎 скан");
                if from == start { break; }
                to = from - 1;
                chunk = 5_000;
            }
            Err(e) => {
                if chunk > 500 { chunk = (chunk / 2).max(500); continue; }
                warn!(from, to, "getLogs пропущен: {}", e);
                if from == start { break; }
                to = from - 1;
            }
        }
    }

    if total == 0 {
        info!("Ликвидаций не найдено за окно (проверь адрес/сигнатуру или увеличь SCOUT_DAYS)");
        return Ok(());
    }

    let mut v: Vec<(Address, u64)> = counts.into_iter().collect();
    v.sort_by(|a, b| b.1.cmp(&a.1));
    let unique = v.len();
    let top3: u64 = v.iter().take(3).map(|(_, c)| *c).sum();
    let top1: u64 = v.first().map(|(_, c)| *c).unwrap_or(0);
    let share = |c: u64| c as f64 / total as f64 * 100.0;

    info!("═══════════════ ИТОГ: {} ({} дней) ═══════════════", name, days);
    info!("Всего ликвидаций       : {} (~{:.1}/день)", total, total as f64 / days as f64);
    info!("Уникальных ликвидаторов: {}", unique);
    info!("Доля топ-1 / топ-3     : {:.0}% / {:.0}%", share(top1), share(top3));
    info!("─────────── топ-10 ликвидаторов ───────────");
    for (addr, c) in v.iter().take(10) {
        info!("  {} — {} ({:.0}%)", addr, c, share(*c));
    }
    // Подсказка-вердикт по концентрации.
    let verdict = if share(top3) >= 70.0 {
        "🔴 ЗАНЯТО профи (топ-3 забирают почти всё — как Aave)"
    } else if share(top3) >= 45.0 {
        "🟡 частично занято (есть доминирование, но и хвост живой)"
    } else {
        "🟢 РАЗМАЗАНО (нет доминирующего — потенциально есть место для нас)"
    };
    info!("Вердикт по концентрации: {}", verdict);

    Ok(())
}

/// 32-байтный indexed topic → Address (последние 20 байт).
fn topic_addr(t: &str) -> Option<Address> {
    let h = t.trim_start_matches("0x");
    if h.len() != 64 { return None; }
    format!("0x{}", &h[24..]).parse().ok()
}

/// Первое 32-байтное слово data → Address (последние 20 байт слова).
fn data0_addr(d: &str) -> Option<Address> {
    let h = d.trim_start_matches("0x");
    if h.len() < 64 { return None; }
    format!("0x{}", &h[24..64]).parse().ok()
}
