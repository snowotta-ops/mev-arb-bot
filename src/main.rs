use std::collections::HashMap;
use std::env;
use std::sync::Arc;
use std::time::Instant;
use tokio::sync::{broadcast, RwLock};
use tokio::time::{sleep, Duration};
use alloy::primitives::{address, Address};
use alloy::providers::{Provider, ProviderBuilder};
use alloy::rpc::types::BlockNumberOrTag;
use tracing_subscriber::prelude::*;
use tracing_subscriber::filter::LevelFilter;

use mev_arb_bot::{
    config::Config,
    rpc_rotator::RpcRotator,
    streams::{
        block::BlockStream,
        price::{PriceStream, PoolConfig, static_pool_list, validate_pools_onchain},
        pool_discovery::PoolDiscovery,
        factory::FactoryWatcher,
        flashblock::FlashblockStream,
    },
    pricer::{detector::{ArbDetector, ETH_PRICE_FALLBACK}, honeypot::HoneypotChecker},
    executor::bundle::BundleExecutor,
    telegram::TelegramBot,
};
use anyhow::Result;
use tracing::{info, error, warn};

#[tokio::main]
async fn main() {
    let (tg_log_tx, tg_log_rx) = tokio::sync::mpsc::channel::<String>(64);

    tracing_subscriber::registry()
        .with(
            tracing_subscriber::fmt::layer()
                .with_target(false)
        )
        .with(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| tracing_subscriber::EnvFilter::new("info"))
        )
        .with(
            mev_arb_bot::telegram_layer::TelegramLogLayer::new(tg_log_tx)
                .with_filter(LevelFilter::WARN)
        )
        .init();

    if let Ok(config) = mev_arb_bot::config::Config::load() {
        if let (Some(token), Some(chat_id)) =
            (&config.telegram_bot_token, &config.telegram_chat_id)
        {
            let bot = mev_arb_bot::telegram::TelegramBot::new(
                token.clone(),
                chat_id.clone(),
            );
            tokio::spawn(mev_arb_bot::telegram_layer::run_log_forwarder(tg_log_rx, bot));
        }
    }

    // ── Rotator создаётся ОДИН РАЗ — переживает все рестарты run() ──
    // Без этого каждый рестарт сбрасывает current=0 и мы всегда используем первый ключ.
    dotenvy::dotenv().ok();
    // Передаём полный URL из RPC_WS_URL (не только ключ).
    // RpcRotator::new() поддерживает как полные URL (wss://..., https://...),
    // так и просто Alchemy ключи (строки без "://").
    let primary = env::var("RPC_WS_URL").unwrap_or_default();
    let mut endpoints = vec![primary];
    // Additional full-URL endpoints (any provider, not Alchemy-specific)
    if let Ok(k) = env::var("RPC_WS_URL_2") { endpoints.push(k); }
    if let Ok(k) = env::var("RPC_WS_URL_3") { endpoints.push(k); }
    if let Ok(k) = env::var("RPC_WS_URL_4") { endpoints.push(k); }
    // Legacy Alchemy key slots kept for compatibility
    if let Ok(k) = env::var("ALCHEMY_KEY_2") { endpoints.push(k); }
    if let Ok(k) = env::var("ALCHEMY_KEY_3") { endpoints.push(k); }
    let rotator: Arc<RpcRotator> = Arc::new(RpcRotator::new(endpoints));

    // ── Pool list создаётся ОДИН РАЗ — не перефетчиваем при каждом рестарте ──
    let pool_list: Arc<RwLock<Vec<PoolConfig>>> = Arc::new(RwLock::new(Vec::new()));

    // ── FactoryWatcher спавнится ОДИН РАЗ — без накопления задач ──
    // Если спавнить в run(), то после N рестартов работает N параллельных задач
    // и все долбят API одновременно.
    tokio::spawn({
        let r  = rotator.clone();
        let pl = pool_list.clone();
        async move { FactoryWatcher::run(r, pl).await; }
    });

    let mut overflow_cache: HashMap<(Address, Address), (Instant, u32)> = HashMap::new();
    let mut sim_reject_cache: HashMap<(Address, Address), Instant> = HashMap::new();
    let mut honeypot = HoneypotChecker::new();
    let mut restart_count: u32 = 0;

    // Счётчики трат живут ВНЕ run() — не сбрасываются при рестарте.
    // Раньше total_gas_spent_usd/failed_tx_count были внутри run(), и после каждого
    // рестарта обнулялись → дневной лимит $3 никогда не работал по-настоящему.
    let mut total_gas_spent_usd: f64 = 0.0;
    let mut failed_tx_count:     u32 = 0;

    // Дневной лимит ПОТЕРЬ (только газ ревертов) с 24-часовым окном.
    // Живёт снаружи run() — переживает рестарты. daily_loss_usd считает ТОЛЬКО газ
    // ревертнутых tx (не газ успешных сделок), окно сбрасывается раз в 24ч.
    let mut daily_loss_usd:    f64 = 0.0;
    let mut loss_window_start: Instant = Instant::now();

    loop {
        if restart_count > 0 {
            warn!("♻️  Перезапуск #{} через 10 секунд...", restart_count);
            sleep(Duration::from_secs(10)).await;
        }

        match run(
            &mut overflow_cache,
            &mut sim_reject_cache,
            &mut total_gas_spent_usd,
            &mut failed_tx_count,
            &mut daily_loss_usd,
            &mut loss_window_start,
            &mut honeypot,
            rotator.clone(),
            pool_list.clone(),
        ).await {
            Ok(()) => {
                info!("Бот завершил работу нормально — перезапуск...");
            }
            Err(e) => {
                let s = e.to_string().to_lowercase();
                if s.contains("429") || s.contains("capacity limit") || s.contains("monthly")
                    || s.contains("exceeded") || s.contains("rate limit")
                {
                    warn!("⚠️ Rate-limit при выходе run() — переключаем Alchemy ключ");
                    rotator.on_rate_limit();
                }
                error!("❌ Критическая ошибка: {} — перезапуск...", e);
            }
        }

        restart_count += 1;
    }
}

async fn run(
    overflow_cache:       &mut HashMap<(Address, Address), (Instant, u32)>,
    sim_reject_cache:     &mut HashMap<(Address, Address), Instant>,
    total_gas_spent_usd:  &mut f64,
    failed_tx_count:      &mut u32,
    daily_loss_usd:       &mut f64,
    loss_window_start:    &mut Instant,
    honeypot:             &mut HoneypotChecker,
    rotator:    Arc<RpcRotator>,
    pool_list:  Arc<RwLock<Vec<PoolConfig>>>,
) -> Result<()> {
    let config = Config::load()?;

    info!("🤖 MEV Arb Bot запущен");
    info!("📋 Contract   : {}", config.contract_address);
    info!("⛽ Chain ID   : {}", config.chain_id);
    info!("🔒 Flashbots  : {}", config.flashbots_rpc_url.is_some());

    let tg: Option<TelegramBot> = match (&config.telegram_bot_token, &config.telegram_chat_id) {
        (Some(token), Some(chat_id)) => {
            info!("📱 Telegram уведомления: включены");
            let bot = TelegramBot::new(token.clone(), chat_id.clone());
            bot.notify_started(
                &config.contract_address,
                config.chain_id,
                config.flashbots_rpc_url.is_some(),
            ).await;
            Some(bot)
        }
        _ => {
            info!("📱 Telegram уведомления: отключены (TELEGRAM_BOT_TOKEN не задан)");
            None
        }
    };

    info!("🔑 Ключей Alchemy: {}", rotator.key_count());

    // ── Загружаем пулы только при первом старте (pool_list пустой) ──
    // При рестартах пулы уже есть из предыдущего прогона — не тратим quota.
    if pool_list.read().await.is_empty() {
        let mut discovery = PoolDiscovery::new(&config.rpc_http_url);
        let raw_pools = match discovery.discover_pools().await {
            Ok(pools) if !pools.is_empty() => {
                info!("📋 Загружено {} арб-пулов при старте", pools.len());
                pools
            }
            _ => {
                warn!("GeckoTerminal недоступен — статический список");
                static_pool_list()
            }
        };
        // ── On-chain валидация пулов (FIX: мёртвые пулы + неверные fee) ──
        // Дропаем адреса без кода (источник ревертов «Insufficient for repay») и
        // перезаписываем fee/tickSpacing реальными on-chain значениями. Fail-safe:
        // при сбое RPC список остаётся как был — пулы не теряются.
        let validated = validate_pools_onchain(&config.rpc_http_url, raw_pools).await;
        *pool_list.write().await = validated;
        // Фоновое обновление раз в час (спавним только при первом старте)
        let pool_list_bg = pool_list.clone();
        tokio::spawn(async move { discovery.run(pool_list_bg).await; });
    } else {
        info!("📋 Пулы из предыдущего запуска: {}", pool_list.read().await.len());
    }

    // ── Executor ──────────────────────────────────────────────────
    let executor = BundleExecutor::new(
        rotator.ws(),
        rotator.http(),
        config.private_key.clone(),
        config.contract_address.clone(),
        config.chain_id,
        config.flashbots_rpc_url.clone(),
        config.mev_blocker_url.clone(),
        config.merkle_rpc_url.clone(),
        config.flashblocks_rpc_url.clone(), // freshness-recheck → flashblocks pending
    ).await?;

    // ⚡ Flashblocks-триггер: публичный WS Base шлёт мини-блок каждые ~200мс.
    // PriceStream по нему делает pending-рефреш топ-пулов → детект на 200мс-свежих ценах.
    // Fail-safe: если WS недоступен, бот работает на блоках + Swap-событиях как раньше.
    let (flash_tx, flash_rx) = broadcast::channel::<u64>(64);
    tokio::spawn(FlashblockStream::run(flash_tx));

    // ── Streams ───────────────────────────────────────────────────
    let block_stream = BlockStream::new(rotator.clone());
    let block_rx     = block_stream.subscribe().await?;

    let price_stream = PriceStream::new(
        rotator.clone(),
        config.chain_id,
        pool_list.clone(),
        config.flashblocks_rpc_url.clone(), // flash-рефреш → flashblocks-эндпойнт (QuickNode)
    );
    let mut price_rx = price_stream.subscribe(block_rx.resubscribe(), flash_rx).await?;

    // ── Детектор ──────────────────────────────────────────────────
    // Flash-loanable токены тянем динамически из Aave V3 getReservesList()
    // (было 6 захардкоженных → теперь весь актуальный набор резервов).
    let flash_tokens = mev_arb_bot::aave::fetch_flash_tokens(&config.rpc_http_url).await;
    // min_diff_pct=0.15%: верхняя граница порога. Для ультранизких fee-пар
    // (стейблы/LST) детектор применяет более низкий порог по break-even (см. find_direct_arb).
    let detector = ArbDetector::new(0.15, config.flashloan_fee_bps, flash_tokens, config.triangle_enabled, config.direct_arb_enabled);
    info!("🔺 Треугольный арб: {}", if config.triangle_enabled { "ВКЛЮЧЁН" } else { "выключен" });
    info!("➡️  Прямой арб:      {}", if config.direct_arb_enabled { "ВКЛЮЧЁН" } else { "ВЫКЛЮЧЕН (газ резервируется под триангл)" });

    let gas_provider = ProviderBuilder::new()
        .on_http(rotator.http().parse()?);

    info!("📊 Мониторинг активен (блоки + мемпул)...");

    let weth = address!("4200000000000000000000000000000000000006");
    let usdc = address!("833589fCD6eDb6E08f4c7C32D4f71b54bdA02913");

    let mut blocks_checked:   u64 = 0;
    let mut arb_found_total:  u64 = 0;
    let mut sim_passed_total: u64 = 0;
    let bot_started_at   = Instant::now();
    let mut last_heartbeat   = Instant::now();
    let mut gas_price_gwei: f64 = 0.1;
    let mut base_fee_wei:  u128 = 1_000_000_000;
    // Рыночная ставка priority fee (p90 недавних блоков) — конкурентный ориентир для бида.
    // Обновляется вместе с base_fee каждые ~10с. Стартовое 0.1 gwei → бид упадёт на пол 30% прибыли.
    let mut competitive_priority_wei: u128 = 100_000_000;
    let mut last_gas_update  = Instant::now();

    // ── P&L трекинг ───────────────────────────────────────────────────
    let mut total_profit_usd: f64 = 0.0; // сумма прибыли успешных арбов
    let mut executed_count:   u32 = 0;   // кол-во успешных исполнений

    // Дневной лимит ПОТЕРЬ: $40 (было $10). Для триангл-теста: кошелёк держит ~$30, и один
    // триангл-реверт стоит ~$8-12. При лимите $10 бот вставал бы на паузу после ПЕРВОГО
    // реверта — тест умирал бы, не набрав данных. $40 > $30 → естественный стоп это опустевший
    // кошелёк (insufficient funds), а не лимит. Даёт несколько попыток для чёткого сигнала.
    const DAILY_SPEND_LIMIT_USD: f64 = 40.0;

    // ── Основной цикл ─────────────────────────────────────────────
    loop {
        // Ждём новый блок. Если за 35 сек ничего нет — price stream завис.
        let prices = match tokio::time::timeout(
            Duration::from_secs(35),
            price_rx.recv(),
        ).await {
            Ok(Ok(p)) => p,
            Ok(Err(tokio::sync::broadcast::error::RecvError::Lagged(n))) => {
                tracing::debug!("Пропущено {} обновлений цен (бот занят симуляцией)", n);
                continue;
            }
            Ok(Err(_)) => {
                warn!("⚠️ Price channel закрылся — перезапуск");
                return Err(anyhow::anyhow!("Price channel closed"));
            }
            Err(_) => {
                warn!("⚠️ Данные цен не обновлялись >35 сек — price stream завис");
                continue;
            }
        };

        {
                blocks_checked += 1;

                if last_gas_update.elapsed().as_secs() >= 10 {
                    // 5 блоков + перцентиль p90 reward → рыночная ставка priority fee.
                    // p90 (а не медиана) ловит агрессивный хвост, где сидят арб-боты-конкуренты.
                    match tokio::time::timeout(
                        Duration::from_secs(5),
                        gas_provider.get_fee_history(5, BlockNumberOrTag::Latest, &[90.0]),
                    ).await {
                        Ok(Ok(fh)) => {
                            if let Some(&bf) = fh.base_fee_per_gas.last() {
                                base_fee_wei   = bf;
                                gas_price_gwei = (bf as f64 + 1_000_000_000.0) / 1e9;
                            }
                            // reward: Vec<Vec<u128>> — по блоку × по перцентилю. Берём p90 (индекс 0)
                            // каждого блока и усредняем → сглаженная рыночная ставка.
                            if let Some(rewards) = fh.reward.as_ref() {
                                let p90s: Vec<u128> = rewards.iter()
                                    .filter_map(|r| r.first().copied())
                                    .filter(|&w| w > 0)
                                    .collect();
                                if !p90s.is_empty() {
                                    competitive_priority_wei = p90s.iter().sum::<u128>() / p90s.len() as u128;
                                }
                            }
                        }
                        Ok(Err(e)) => warn!("gas fee RPC error: {}", e),
                        Err(_)     => warn!("gas fee RPC timeout (>5s) — используем прежнее значение"),
                    }
                    last_gas_update = Instant::now();
                }

                let eth_price = prices.iter()
                    .find(|p| (p.token0 == weth && p.token1 == usdc)
                           || (p.token0 == usdc && p.token1 == weth))
                    .map(|p| if p.token0 == weth { p.price } else { 1.0 / p.price.max(1e-18) })
                    .unwrap_or(ETH_PRICE_FALLBACK);

                if last_heartbeat.elapsed().as_secs() >= 1800 {
                    last_heartbeat = Instant::now();
                    let best_spread_str = best_spread_for_display(&prices);
                    if let Some(ref bot) = tg {
                        bot.notify_heartbeat(
                            bot_started_at.elapsed().as_secs() / 60,
                            blocks_checked,
                            arb_found_total,
                            sim_passed_total,
                            eth_price,
                            &best_spread_str,
                            total_profit_usd,
                            *total_gas_spent_usd,
                            executed_count,
                        ).await;
                    }
                }

                if blocks_checked % 10 == 0 {
                    info!(
                        iterations   = blocks_checked,
                        arb_seen     = arb_found_total,
                        sim_ok       = sim_passed_total,
                        eth          = format!("${:.0}", eth_price),
                        best_spread  = best_spread_for_display(&prices),
                        "📈 Статистика"
                    );
                }

                if let Some(arb) = detector.find_arb(&prices, gas_price_gwei) {

                    // Для прямого арба проверяем "другой" токен.
                    // Для треугольного арба проверяем оба промежуточных токена (token_b и token_c).
                    let other_token = if arb.flash_loan_is_token0 {
                        arb.pool_buy.token1
                    } else {
                        arb.pool_buy.token0
                    };
                    if !honeypot.check(other_token, &gas_provider).await {
                        warn!(token = %other_token, "🚫 Honeypot детектирован — пропускаем пару");
                        continue;
                    }
                    // Дополнительная проверка token_c для треугольного арба
                    if let mev_arb_bot::pricer::detector::ArbRoute::Triangle { token_c, .. } = &arb.route {
                        if !honeypot.check(*token_c, &gas_provider).await {
                            warn!(token = %token_c, "🚫 Honeypot (token_c) — пропускаем треугольник");
                            continue;
                        }
                    }

                    // For triangle arb, cache key includes the middle pool (p2) which
                    // was previously missing — same p1/p3 with different p2 would bypass cache.
                    let pair_key = match &arb.route {
                        mev_arb_bot::pricer::detector::ArbRoute::Direct { .. } => {
                            (arb.pool_buy.pool_address, arb.pool_sell.pool_address)
                        }
                        mev_arb_bot::pricer::detector::ArbRoute::Triangle { pool2, .. } => {
                            (arb.pool_buy.pool_address, pool2.pool_address)
                        }
                    };

                    // Быстрый пропуск: если эта пара недавно отклонена симулятором —
                    // не делаем RPC вызовы. 600 секунд = 10 минут cooldown.
                    if let Some(last_reject) = sim_reject_cache.get(&pair_key) {
                        if last_reject.elapsed().as_secs() < 600 {
                            continue;
                        }
                        sim_reject_cache.remove(&pair_key);
                    }

                    if let Some((last_fail, fail_count)) = overflow_cache.get(&pair_key) {
                        let cooldown = (300u64 * 2u64.saturating_pow(*fail_count - 1)).min(43200);
                        if last_fail.elapsed().as_secs() < cooldown {
                            continue;
                        }
                    }

                    // Счётчик здесь — после всех кешей, только реально обрабатываемые арбы
                    arb_found_total += 1;

                    let arb_type = match &arb.route {
                        mev_arb_bot::pricer::detector::ArbRoute::Direct { .. } => "ПРЯМОЙ",
                        mev_arb_bot::pricer::detector::ArbRoute::Triangle { .. } => "ТРЕУГОЛЬНЫЙ",
                    };
                    let loan_display = if arb.flash_loan_decimals == 18 {
                        format!("{:.4} ETH", arb.optimal_loan_eth)
                    } else if arb.flash_loan_decimals == 6 {
                        format!("{:.2} USDC", arb.optimal_loan_eth)
                    } else {
                        format!("{:.6} (dec={})", arb.optimal_loan_eth, arb.flash_loan_decimals)
                    };
                    info!(
                        kind       = arb_type,
                        buy        = %arb.pool_buy.label,
                        sell       = %arb.pool_sell.label,
                        diff       = format!("{:.4}%", arb.price_diff),
                        profit_usd = format!("${:.2}", arb.estimated_profit_usd),
                        loan       = loan_display,
                        "🔥 АРБ НАЙДЕН"
                    );

                    // ── Прямое исполнение без REVM ───────────────────────
                    // REVM добавлял 100-200ms на каждый арб и использовал те же
                    // устаревшие данные что и детектор → не давал реальной защиты
                    // от движения цены. Скорость критична на Base (flashblocks 200ms).
                    //
                    // Защита без REVM:
                    //   • by_pair группировка → только совпадающие токены сравниваются
                    //   • validate_pool_tokens → on-chain верификация при старте
                    //   • min profit $3/$6 → достаточный буфер на slippage
                    //   • контракт проверяет balanceAfter >= totalDebt сам
                    sim_passed_total += 1;
                    info!("⚡ Исполняем немедленно");
                    // NB: НЕ шлём Telegram-уведомление здесь. Раньше notify_arb_found вызывался
                    // на каждом детекте — при фантомных спредах это сотни сообщений/мин → HTTP 429.
                    // О реальных сделках сообщает notify_executed ниже (только при успехе on-chain).
                    match executor.execute(&arb, base_fee_wei, competitive_priority_wei).await {
                        Ok((tx, real_profit_usd)) => {
                            total_profit_usd += real_profit_usd;
                            executed_count   += 1;
                            let gas_units = match &arb.route {
                                mev_arb_bot::pricer::detector::ArbRoute::Direct { .. }   => 360_000.0,
                                mev_arb_bot::pricer::detector::ArbRoute::Triangle { .. } => 504_000.0,
                            };
                            let gas_cost = gas_units * gas_price_gwei * 1e-9 * eth_price;
                            *total_gas_spent_usd += gas_cost;
                            let net = total_profit_usd - *total_gas_spent_usd;
                            info!(
                                tx_hash    = %tx,
                                profit_usd = format!("${:.4}", real_profit_usd),
                                net_pnl    = format!("${:.4}", net),
                                "💰 ВЫПОЛНЕНО"
                            );
                            if let Some(ref bot) = tg {
                                bot.notify_executed(&tx, real_profit_usd).await;
                            }
                        }
                        Err(e) => {
                            let err_str = e.to_string();
                            let err_low = err_str.to_lowercase();

                            // Price freshness check fired — spread was gone before submission.
                            // No gas was spent, but we MUST cooldown this pair: the detector
                            // re-finds the same phantom spread on every price tick, which
                            // otherwise busy-loops (thousands of re-detections), floods Telegram
                            // with 429s, and burns free-tier RPC quota on the slot0 recheck.
                            if err_str.starts_with("PRICES_MOVED") {
                                sim_reject_cache.insert(pair_key, Instant::now());
                                continue;
                            }

                            // Проверяем все варианты "нет денег":
                            //   "insufficient_funds"  — старый wrapping INSUFFICIENT_FUNDS:
                            //   "insufficient funds"  — наш pre-flight check и raw node error
                            //   "-32003"              — Alchemy/Base sequencer code
                            let is_no_funds = err_low.contains("insufficient_funds")
                                || err_low.contains("insufficient funds")
                                || err_low.contains("-32003");

                            if is_no_funds {
                                // Добавляем пару в cooldown — не ломимся снова немедленно.
                                sim_reject_cache.insert(pair_key, Instant::now());
                                // Пауза 5 мин (было 30): триангли редки (~1/день), 30-мин сон
                                // заставлял ПРОПУСКАТЬ следующий триангл. 5 мин — не спамим, но
                                // не теряем целый час наблюдения при разовом скачке газа.
                                error!("💸 Не хватило газа на этот арб — пауза 5 минут. Пополни ETH на {}",
                                    "0x9e2d4Db8A60317226df784259D12bCA9EB3474EB");
                                if let Some(ref bot) = tg {
                                    bot.send(
                                        "⛽ <b>Не хватило газа на арб</b>\n\
                                         Пауза 5 мин. Пополни кошелёк: <code>0x9e2d4Db8A60317226df784259D12bCA9EB3474EB</code>\n\
                                         Рекомендую: 0.02-0.05 ETH запаса"
                                    ).await;
                                }
                                sleep(Duration::from_secs(300)).await;
                                // Сбрасываем накопившиеся в канале устаревшие апдейты цен.
                                // Без этого после паузы бот мгновенно обработает буфер
                                // и попытается исполнить те же арбы снова.
                                loop {
                                    match price_rx.try_recv() {
                                        Ok(_) | Err(tokio::sync::broadcast::error::TryRecvError::Lagged(_)) => continue,
                                        Err(_) => break,
                                    }
                                }
                            } else if err_low.contains("reverted") {
                                // ── Экспоненциальный backoff повторных ревертов (FIX overflow_cache) ──
                                // Пишем в overflow_cache: каждый последующий revert той же пары
                                // удваивает кулдаун (300с→600с→1200с… до 12ч). Раньше кэш только
                                // ЧИТАЛСЯ и никогда не писался → backoff не работал, бот долбил
                                // одну и ту же револьверную пару каждые 10 минут.
                                let entry = overflow_cache.entry(pair_key).or_insert((Instant::now(), 0));
                                entry.0 = Instant::now();
                                entry.1 = entry.1.saturating_add(1);

                                // Реальная стоимость реверта из receipt (FIX): bundle.rs прокидывает
                                // её в текст ошибки как «|revert_cost_usd=X» (gas_used × eff_gas_price).
                                // Fallback на оценку по actual_gas, если поле отсутствует.
                                let revert_cost_usd = err_str
                                    .split("revert_cost_usd=")
                                    .nth(1)
                                    .and_then(|s| s.trim().parse::<f64>().ok())
                                    .unwrap_or_else(|| {
                                        let g = match &arb.route {
                                            mev_arb_bot::pricer::detector::ArbRoute::Direct { .. }   => 200_000.0,
                                            mev_arb_bot::pricer::detector::ArbRoute::Triangle { .. } => 280_000.0,
                                        };
                                        g * gas_price_gwei * 1e-9 * eth_price
                                    });

                                // 24-часовое окно потерь: сбрасываем счётчик, если окно истекло.
                                if loss_window_start.elapsed().as_secs() >= 86_400 {
                                    *daily_loss_usd    = 0.0;
                                    *loss_window_start = Instant::now();
                                }
                                *daily_loss_usd      += revert_cost_usd;
                                *total_gas_spent_usd += revert_cost_usd; // для P&L (net)
                                *failed_tx_count     += 1;
                                warn!(
                                    cost_usd   = format!("${:.4}", revert_cost_usd),
                                    daily_loss = format!("${:.4}", *daily_loss_usd),
                                    fails      = entry.1,
                                    "⏭️ On-chain revert — экспоненциальный backoff пары"
                                );
                                if *daily_loss_usd >= DAILY_SPEND_LIMIT_USD {
                                    error!(
                                        spent  = format!("${:.2}", *daily_loss_usd),
                                        limit  = format!("${:.2}", DAILY_SPEND_LIMIT_USD),
                                        failed = *failed_tx_count,
                                        "🛑 Дневной лимит ПОТЕРЬ — пауза 1 час"
                                    );
                                    if let Some(ref bot) = tg {
                                        bot.send(&format!(
                                            "🛑 <b>Дневной лимит потерь ${:.2} исчерпан</b>\n\
                                             Reverts: {}\nПауза: 1 час",
                                            DAILY_SPEND_LIMIT_USD, *failed_tx_count
                                        )).await;
                                    }
                                    sleep(Duration::from_secs(3600)).await; // 1 час (было 6) — не душим тест
                                    *daily_loss_usd    = 0.0;
                                    *loss_window_start = Instant::now();
                                    *failed_tx_count   = 0;
                                }
                            } else {
                                error!(error = %e, "❌ Ошибка отправки транзакции");
                                if let Some(ref bot) = tg {
                                    bot.notify_exec_error(&e.to_string()).await;
                                }
                            }
                        }
                    }
                }
        }
    }
}

/// Возвращает строку с лучшим спредом для отображения в логах.
/// Использует HashMap группировку — O(n) вместо O(n²).
fn best_spread_for_display(prices: &[mev_arb_bot::streams::price::PoolPrice]) -> String {
    use std::collections::HashMap;
    use alloy::primitives::Address;

    let mut by_pair: HashMap<(Address, Address), Vec<usize>> = HashMap::new();
    for (i, p) in prices.iter().enumerate() {
        if p.price > 0.0 && (!p.is_v3 || p.liquidity > 0) {
            by_pair.entry((p.token0, p.token1)).or_default().push(i);
        }
    }

    let mut best: f64 = 0.0;
    let mut best_str = "нет данных".to_string();

    for (_, indices) in &by_pair {
        for &i in indices {
            for &j in indices {
                if i >= j { continue; }
                let p1 = &prices[i];
                let p2 = &prices[j];
                // Тот же same-block guard, что и в детекторе: не показываем фантомные
                // спреды от рассинхрона свежести (иначе heartbeat пугает цифрами вроде 12%).
                if p1.updated_at_block == 0 || p1.updated_at_block != p2.updated_at_block {
                    continue;
                }
                let d = (p1.price - p2.price).abs() / p1.price.min(p2.price) * 100.0;
                if d > best {
                    best = d;
                    best_str = format!("{:.3}% ({} vs {})", d, p1.label, p2.label);
                }
            }
        }
    }
    best_str
}
