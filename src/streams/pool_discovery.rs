// Pool discovery via GeckoTerminal API (free, no API key required).
// Fee tiers fetched on-chain via batch eth_call — id-based matching (not positional).
// Replaces TheGraph subgraph which had documented desync bugs since June 2024.

use alloy::primitives::{Address, Bytes};
use alloy::sol;
use alloy::sol_types::SolCall;
use anyhow::Result;
use serde::Deserialize;
use std::collections::{HashSet, HashMap};
use std::sync::Arc;
use tokio::sync::RwLock;
use tokio::time::{sleep, Duration};
use tracing::{info, warn, error, debug};

use crate::streams::price::PoolConfig;

// GeckoTerminal DEX IDs on Base — verified from geckoterminal.com/base/<dex_id>/pools
// (bool = is_aerodrome_cl: use tickSpacing() selector instead of fee())
const GECKO_DEXES: &[(&str, &str, bool)] = &[
    ("uniswap-v3-base",      "[UNI]",   false),
    ("aerodrome-slipstream", "[AERO]",  true),
    ("pancakeswap-v3-base",  "[CAKE]",  false),
    ("sushiswap-v3-base",    "[SUSHI]", false),
];

const GECKO_API:          &str  = "https://api.geckoterminal.com/api/v2";
const GECKO_PAGES:        usize = 5;    // 5 pages × ~20 pools = ~100 per DEX
// 3000ms между запросами = ~20 req/min, безопасно под лимитом 30/min GeckoTerminal free.
// Раньше 2200ms (~27/min) ловило 429 и каждый раз вставало на 61с-пенальти (скан ~5 мин).
// 3s даёт запас → скан ~90с без пенальти. Discovery идёт раз в час, скорость некритична.
const GECKO_PAGE_DELAY_MS: u64  = 3000;

const MIN_TVL_USD:    f64   = 8_000.0;  // снижено 10k→8k: глубже в хвост (2026-06-19)
const MAX_TVL_USD:    f64   = 500_000_000.0;
const MIN_VOLUME_USD: f64   = 12_000.0; // снижено 20k→12k: ловим хвостовые кросс-DEX пары
                                        // (Aerodrome-глубокий vs Uniswap-мелкий). Качество держит
                                        // фильтр маржи 0.10% в детекторе → фантомы отсекаются.
const MAX_POOLS:      usize = 170;      // 150→170: больше слотов под хвост. RPC: блок-путь = 1
                                        // Multicall3/блок на Ankr, потянет; flash-путь capped 15.

const TOKEN_BLACKLIST: &[&str] = &["VVV", "VIRTUAL", "ZORA", "uXRP", "CLANKER"];

const MAJOR_TOKENS: &[&str] = &[
    "0x4200000000000000000000000000000000000006", // WETH
    "0x833589fcd6edb6e08f4c7c32d4f71b54bda02913", // USDC
    "0xcbb7c0000ab88b473b1f5afd9ef808440eed33bf", // cbBTC
    "0x2ae3f1ec7f1f5012cfeab0185bfc7aa3cf0dec22", // cbETH
    "0xc1cba3fcea344f92d9239c08c0568f6f2f0ee452", // wstETH
    "0x04c0599ae5a44757c0af6f9ec3b93da8976c150a", // weETH
    "0xd9aaec86b65d86f6a7b5b1b0c42ffa531710b6ca", // USDbC
    "0x50c5725949a6f0c72e6c4a641f24049a917db0cb", // DAI
    "0x940181a94a35a4569e4529a3cdfb74e38fd98631", // AERO
    "0x60a3e35cc302bfa44cb288bc5a4f316fdb1adb42", // EURC
    "0xb6fe221fe9eef5aba221c348ba20a1bf5e73624c", // rETH
    "0x532f27101965dd16442e59d40670faf5ebb142e4", // BRETT
    "0x4ed4e862860bed51a9570b96d89af5e1b0efefed", // DEGEN
    // ── Доп. резервы Aave V3 Base (flash-loanable) ──
    "0x2416092f143378750bb29b79ed961ab195cceea5", // ezETH
    "0x6bb7a212910682dcfdbd5bcbb3e28fb4e8da10ee", // GHO
    "0xedfa23602d0ec14714057867a78d01e94176bea0", // wrsETH
    "0xecac9c5f704e954931349da37f60e39f515c11c1", // LBTC
    "0x63706e401c06ac8513145b7687a14804d17f814b", // AAVE
    "0x236aa50979d5f3de3bd1eeb40e81137f22ab794b", // tBTC
    "0x660975730059246a68521a3e2fbd4740173100f5", // Aave reserve (доп.)
];

// Aave-flashloanable токены (для скоринга/бейджа в логах). Совпадает с резервами
// Aave V3 Base; функциональный выбор flash-актива идёт по динамическому списку в детекторе.
const AAVE_TOKENS: &[&str] = &[
    "0x4200000000000000000000000000000000000006", // WETH
    "0x833589fcd6edb6e08f4c7c32d4f71b54bda02913", // USDC
    "0xcbb7c0000ab88b473b1f5afd9ef808440eed33bf", // cbBTC
    "0x2ae3f1ec7f1f5012cfeab0185bfc7aa3cf0dec22", // cbETH
    "0xc1cba3fcea344f92d9239c08c0568f6f2f0ee452", // wstETH
    "0xd9aaec86b65d86f6a7b5b1b0c42ffa531710b6ca", // USDbC
    "0x04c0599ae5a44757c0af6f9ec3b93da8976c150a", // weETH
    "0x2416092f143378750bb29b79ed961ab195cceea5", // ezETH
    "0x6bb7a212910682dcfdbd5bcbb3e28fb4e8da10ee", // GHO
    "0xedfa23602d0ec14714057867a78d01e94176bea0", // wrsETH
    "0xecac9c5f704e954931349da37f60e39f515c11c1", // LBTC
    "0x60a3e35cc302bfa44cb288bc5a4f316fdb1adb42", // EURC
    "0x63706e401c06ac8513145b7687a14804d17f814b", // AAVE
    "0x236aa50979d5f3de3bd1eeb40e81137f22ab794b", // tBTC
    "0x660975730059246a68521a3e2fbd4740173100f5", // Aave reserve (доп.)
];

// Intermediate pool data from GeckoTerminal, before fee tier is known.
struct PrePool {
    address:      Address,
    token0:       Address,
    token1:       Address,
    sym0:         String,
    sym1:         String,
    dec0:         i32,
    dec1:         i32,
    tvl:          f64,
    volume_24h:   f64,
    dex_tag:      &'static str,
    is_aerodrome: bool,
}

#[derive(Default)]
struct FilterStats {
    total:       usize,
    tvl_low:     usize,
    tvl_high:    usize,
    volume_low:  usize,
    no_major:    usize,
    blacklisted: usize,
    parse_err:   usize,
    accepted:    usize,
}

impl FilterStats {
    fn log(&self, dex: &str) {
        info!("📊 [{dex}] {total} пулов получено → {acc} прошли фильтры",
            dex = dex, total = self.total, acc = self.accepted);
        if self.tvl_low    > 0 { info!("   ❌ TVL < ${:.0}k:           {}", MIN_TVL_USD / 1000.0,       self.tvl_low);    }
        if self.tvl_high   > 0 { info!("   ❌ TVL > ${:.0}M (whale):  {}", MAX_TVL_USD / 1_000_000.0,   self.tvl_high);   }
        if self.volume_low > 0 { info!("   ❌ Объём < ${:.0}k/день:    {}", MIN_VOLUME_USD / 1000.0,     self.volume_low); }
        if self.no_major   > 0 { info!("   ❌ Нет токена из whitelist: {}", self.no_major);   }
        if self.blacklisted > 0 { info!("   ❌ Blacklist:               {}", self.blacklisted); }
        if self.parse_err  > 0 { info!("   ❌ Ошибка парсинга:         {}", self.parse_err);  }
    }
}

pub struct PoolDiscovery {
    http_rpc_url: String,
}

impl PoolDiscovery {
    /// No API key needed — GeckoTerminal is completely free.
    pub fn new(http_rpc_url: &str) -> Self {
        Self { http_rpc_url: http_rpc_url.to_string() }
    }

    pub async fn discover_pools(&mut self) -> Result<Vec<PoolConfig>> {
        info!("━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━");
        info!("🔍 СКАНИРОВАНИЕ ПУЛОВ — GeckoTerminal API (бесплатно)");
        info!("   Критерии: TVL ${:.0}k–${:.0}M | Объём ≥ ${:.0}k/день | Fee ≤ 0.30%",
            MIN_TVL_USD / 1000.0, MAX_TVL_USD / 1_000_000.0, MIN_VOLUME_USD / 1000.0);
        info!("   Источник: {} DEXes × {} страниц | MAX {} пулов",
            GECKO_DEXES.len(), GECKO_PAGES, MAX_POOLS);
        info!("   Мемкоин-пары (TOSHI/WETH, MOCHI/WETH и т.д.) — уже покрыты через WETH/USDC в whitelist");
        info!("━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━");

        let http = reqwest::Client::builder()
            .timeout(Duration::from_secs(15))
            .user_agent("mev-arb-bot/1.0")
            .build()?;

        let mut pre_pools: Vec<PrePool> = Vec::new();

        for (dex_id, tag, is_aero) in GECKO_DEXES {
            let pools = self.fetch_gecko_dex(&http, dex_id, tag, *is_aero).await;
            pre_pools.extend(pools);
            // Delay between DEX fetches to stay within 30 req/min rate limit
            sleep(Duration::from_millis(GECKO_PAGE_DELAY_MS)).await;
        }

        if pre_pools.is_empty() {
            warn!("⚠️ GeckoTerminal вернул 0 пулов — переходим на статический список");
            return Ok(crate::streams::price::static_pool_list());
        }

        info!("━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━");
        info!("🔗 ON-CHAIN FEE — получаем fee/tickSpacing для {} пулов (batch eth_call)",
            pre_pools.len());

        let addrs:   Vec<Address> = pre_pools.iter().map(|p| p.address).collect();
        let is_aero: Vec<bool>    = pre_pools.iter().map(|p| p.is_aerodrome).collect();
        let fees = batch_get_fee(&self.http_rpc_url, &addrs, &is_aero).await;

        // On-chain decimals для всех уникальных токенов (FIX: не угадываем 18 по умолчанию).
        let unique_tokens: Vec<Address> = {
            let mut seen = HashSet::new();
            let mut v = Vec::new();
            for pp in &pre_pools {
                for t in [pp.token0, pp.token1] {
                    if seen.insert(t) { v.push(t); }
                }
            }
            v
        };
        let dec_map = batch_get_decimals(&self.http_rpc_url, &unique_tokens).await;

        let mut all_pools: Vec<(PoolConfig, f64)> = Vec::new();
        let mut fee_ok = 0usize;
        let mut fee_fail = 0usize;
        let mut fee_skip = 0usize; // fee=0 or fee>0.30%

        for (i, pp) in pre_pools.into_iter().enumerate() {
            let fee_tier = match fees.get(i).copied().flatten() {
                Some(f) => f,
                None    => { fee_fail += 1; continue; }
            };

            if fee_tier == 0.0 || fee_tier > 0.0031 {
                debug!("{} {}/{} fee={:.2}% → пропускаем",
                    pp.dex_tag, pp.sym0, pp.sym1, fee_tier * 100.0);
                fee_skip += 1;
                continue;
            }

            let t0 = format!("{:?}", pp.token0).to_lowercase();
            let t1 = format!("{:?}", pp.token1).to_lowercase();

            let aave_count = AAVE_TOKENS.iter().filter(|&&m| m == t0 || m == t1).count();
            let score      = pp.volume_24h * pp.tvl.sqrt() * if aave_count >= 2 { 2.0 } else { 1.0 };

            let flash = match aave_count {
                2 => "Aave✓✓",
                1 => "Aave✓ ",
                _ => "Aave✗ ",
            };
            debug!("✅ {} {}/{} {:.2}% | TVL ${:.0}k | Vol ${:.0}k | {} | score={:.0}",
                pp.dex_tag, pp.sym0, pp.sym1,
                fee_tier * 100.0,
                pp.tvl / 1000.0,
                pp.volume_24h / 1000.0,
                flash, score,
            );

            let tick_spacing = fee_to_tick_spacing(fee_tier, pp.is_aerodrome);
            let label        = format!("{} {}/{} {:.2}%", pp.dex_tag, pp.sym0, pp.sym1, fee_tier * 100.0);

            // On-chain decimals имеют приоритет над угаданными (pp.dec0/1).
            let dec0 = dec_map.get(&pp.token0).copied().unwrap_or(pp.dec0);
            let dec1 = dec_map.get(&pp.token1).copied().unwrap_or(pp.dec1);

            fee_ok += 1;
            all_pools.push((
                PoolConfig {
                    address:   pp.address,
                    token0:    pp.token0,
                    token1:    pp.token1,
                    label,
                    decimals0: dec0,
                    decimals1: dec1,
                    fee_tier,
                    tick_spacing,
                },
                score,
            ));
        }

        info!("   ✅ Fee получен: {} пулов | ⏭️ пропущено (fee>0.30%/=0): {} | ❌ ошибка RPC: {}",
            fee_ok, fee_skip, fee_fail);

        // ── Static pools always first ─────────────────────────────────────────
        let static_pools = crate::streams::price::static_pool_list();
        let static_addrs: HashSet<Address> = static_pools.iter().map(|p| p.address).collect();
        let remaining    = MAX_POOLS.saturating_sub(static_pools.len());

        // ── Cross-DEX pair count (учитываем И статические пулы) ─────────────────
        // Прямой арб = одна пара на ≥2 площадках. Считаем по (token0,token1) вместе
        // со статикой, чтобы найденный пул, совпадающий со static-парой, тоже считался
        // кросс-DEX целью.
        let mut pair_count: HashMap<(Address, Address), usize> = HashMap::new();
        for p in &static_pools {
            *pair_count.entry((p.token0, p.token1)).or_insert(0) += 1;
        }
        for (pool, _) in &all_pools {
            *pair_count.entry((pool.token0, pool.token1)).or_insert(0) += 1;
        }
        let cross_dex = pair_count.values().filter(|&&c| c >= 2).count();

        // ×3 бонус кросс-DEX парам
        let all_pools: Vec<(PoolConfig, f64)> = all_pools.into_iter().map(|(pool, score)| {
            let n     = pair_count.get(&(pool.token0, pool.token1)).copied().unwrap_or(1);
            let bonus = if n >= 2 { 3.0 } else { 1.0 };
            (pool, score * bonus)
        }).collect();

        // ── Dedup + сортировка по скору ─────────────────────────────────────────
        let mut seen: HashSet<Address> = HashSet::new();
        let mut all_pools: Vec<(PoolConfig, f64)> = all_pools
            .into_iter()
            .filter(|(p, _)| seen.insert(p.address))
            .collect();
        all_pools.sort_by(|a, b| b.1.partial_cmp(&a.1).unwrap_or(std::cmp::Ordering::Equal));

        // ── Отбор (D3): сначала арбабельные пары (есть на ≥2 площадках) — чтобы
        // обрезка top-N не разрывала ноги пары; затем одиночные как наполнитель
        // (полезны для треугольного арба и оценки цены).
        let is_arbable = |p: &PoolConfig|
            pair_count.get(&(p.token0, p.token1)).copied().unwrap_or(0) >= 2;

        let mut discovered: Vec<PoolConfig> = Vec::with_capacity(remaining);
        for (p, _) in all_pools.iter() {
            if discovered.len() >= remaining { break; }
            if static_addrs.contains(&p.address) { continue; }
            if is_arbable(p) { discovered.push(p.clone()); }
        }
        for (p, _) in all_pools.iter() {
            if discovered.len() >= remaining { break; }
            if static_addrs.contains(&p.address) { continue; }
            if !is_arbable(p) { discovered.push(p.clone()); }
        }

        // ── Summary ───────────────────────────────────────────────────────────
        info!("━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━");
        info!("📈 РЕЗУЛЬТАТЫ СКАНИРОВАНИЯ:");
        info!("   Кросс-DEX пары (арб-цели ×3): {}", cross_dex);
        info!("   Статических пулов:             {}", static_addrs.len());
        info!("   Из GeckoTerminal:              {}", discovered.len());
        info!("   ИТОГО в мониторинге:           {}", static_addrs.len() + discovered.len());

        info!("🏆 ТОП-10 пулов по скору:");
        for (i, (pool, score)) in all_pools.iter()
            .filter(|(p, _)| !static_addrs.contains(&p.address))
            .take(10)
            .enumerate()
        {
            let t0    = format!("{:?}", pool.token0).to_lowercase();
            let t1    = format!("{:?}", pool.token1).to_lowercase();
            let aave  = AAVE_TOKENS.iter().filter(|&&m| m == t0 || m == t1).count();
            let flash = if aave == 2 { "Aave✓✓" } else if aave == 1 { "Aave✓ " } else { "Aave✗ " };
            let n     = pair_count.get(&(pool.token0, pool.token1)).copied().unwrap_or(1);
            let cross = if n >= 2 { format!("cross×{n}") } else { "single".to_string() };
            info!("   {:2}. {} | {flash} | {cross} | score={score:.0}",
                i + 1, pool.label, flash = flash, cross = cross, score = score);
        }
        info!("━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━");

        let mut result = static_pools;
        result.extend(discovered);
        Ok(result)
    }

    async fn fetch_gecko_dex(
        &self,
        client:       &reqwest::Client,
        dex_id:       &str,
        tag:          &'static str,
        is_aerodrome: bool,
    ) -> Vec<PrePool> {
        let mut result = Vec::new();
        let mut stats  = FilterStats::default();

        for page in 1..=GECKO_PAGES {
            let url = format!(
                "{}/networks/base/dexes/{}/pools?include=base_token,quote_token&page={}&sort=h24_volume_usd_desc",
                GECKO_API, dex_id, page
            );

            debug!("[{tag}] запрос страницы {page}: {url}");

            let text = match client.get(&url)
                .header("Accept", "application/json")
                .send()
                .await
            {
                Ok(r) => {
                    let status = r.status();
                    if status.as_u16() == 429 {
                        warn!("[{tag}] p{page}: 429 Rate Limit — пауза 61с и retry");
                        sleep(Duration::from_secs(61)).await;
                        match client.get(&url).header("Accept", "application/json").send().await {
                            Ok(r2) if r2.status().is_success() => r2.text().await.unwrap_or_default(),
                            _ => { warn!("[{tag}] p{page}: повторная попытка провалилась"); break; }
                        }
                    } else if !status.is_success() {
                        warn!("[{tag}] p{page}: HTTP {} — прекращаем", status);
                        break;
                    } else {
                        match r.text().await {
                            Ok(t) => t,
                            Err(e) => { warn!("[{tag}] p{page}: ошибка чтения: {e}"); break; }
                        }
                    }
                }
                Err(e) => { warn!("[{tag}] p{page}: запрос провалился: {e}"); break; }
            };

            let resp: GeckoResponse = match serde_json::from_str(&text) {
                Ok(r) => r,
                Err(e) => { warn!("[{tag}] p{page}: JSON парсинг: {e}"); break; }
            };

            if resp.data.is_empty() {
                debug!("[{tag}] p{page}: пустая страница — завершаем");
                break;
            }

            // Token lookup by GeckoTerminal id ("base_0x...")
            let token_map: HashMap<&str, &GeckoIncluded> = resp.included.iter()
                .filter(|t| t.type_ == "token")
                .map(|t| (t.id.as_str(), t))
                .collect();

            let page_len = resp.data.len();

            for pool in &resp.data {
                stats.total += 1;

                let tvl: f64 = pool.attributes.reserve_in_usd.as_deref()
                    .unwrap_or("0").parse().unwrap_or(0.0);
                let vol: f64 = pool.attributes.volume_usd.as_ref()
                    .and_then(|v| v.h24.as_deref())
                    .unwrap_or("0").parse().unwrap_or(0.0);

                if tvl < MIN_TVL_USD      { stats.tvl_low    += 1; continue; }
                if tvl > MAX_TVL_USD      { stats.tvl_high   += 1; continue; }
                if vol < MIN_VOLUME_USD   { stats.volume_low += 1; continue; }

                let pool_addr: Address = match pool.attributes.address.as_deref()
                    .unwrap_or("").parse()
                {
                    Ok(a) => a,
                    Err(_) => { stats.parse_err += 1; continue; }
                };

                let base_id  = &pool.relationships.base_token.data.id;
                let quote_id = &pool.relationships.quote_token.data.id;

                // GeckoTerminal IDs are "base_0x<addr>" — strip the network prefix
                let base_str  = base_id.strip_prefix("base_").unwrap_or(base_id);
                let quote_str = quote_id.strip_prefix("base_").unwrap_or(quote_id);

                let base_addr: Address = match base_str.parse() {
                    Ok(a) => a, Err(_) => { stats.parse_err += 1; continue; }
                };
                let quote_addr: Address = match quote_str.parse() {
                    Ok(a) => a, Err(_) => { stats.parse_err += 1; continue; }
                };

                // FIX (критический баг): пул на цепочке всегда хранит token0 < token1 по адресу.
                // GeckoTerminal base_token/quote_token — это порядок ОТОБРАЖЕНИЯ цены, НЕ адресный.
                // Без канонизации decimals0/decimals1 и цена инвертируются → детектор либо
                // считает мусор, либо вообще не матчит пару (она попадает в другую группу).
                let ((token0, t0_id), (token1, t1_id)) = if base_addr < quote_addr {
                    ((base_addr, base_id), (quote_addr, quote_id))
                } else {
                    ((quote_addr, quote_id), (base_addr, base_id))
                };

                let t0_lc = format!("{:?}", token0).to_lowercase();
                let t1_lc = format!("{:?}", token1).to_lowercase();

                if !MAJOR_TOKENS.iter().any(|&m| m == t0_lc || m == t1_lc) {
                    stats.no_major += 1;
                    continue;
                }

                // decimals здесь — fallback (known/gecko); ниже перекрываются ончейн-значением.
                let (sym0, dec0) = token_info(token_map.get(t0_id.as_str()), &t0_lc);
                let (sym1, dec1) = token_info(token_map.get(t1_id.as_str()), &t1_lc);

                if TOKEN_BLACKLIST.contains(&sym0.as_str()) || TOKEN_BLACKLIST.contains(&sym1.as_str()) {
                    stats.blacklisted += 1;
                    continue;
                }

                stats.accepted += 1;
                result.push(PrePool {
                    address: pool_addr,
                    token0, token1,
                    sym0, sym1,
                    dec0, dec1,
                    tvl, volume_24h: vol,
                    dex_tag: tag,
                    is_aerodrome,
                });
            }

            debug!("[{tag}] p{page}: {page_len} в ответе, принято {}", stats.accepted);

            if page_len < 20 { break; } // reached last page
            if page < GECKO_PAGES {
                sleep(Duration::from_millis(GECKO_PAGE_DELAY_MS)).await;
            }
        }

        stats.log(tag);
        result
    }

    pub async fn run(mut self, pool_list: Arc<RwLock<Vec<PoolConfig>>>) {
        sleep(Duration::from_secs(3600)).await;

        loop {
            info!("🔄 Плановое обновление пулов (каждые 60 мин)...");
            match self.discover_pools().await {
                Ok(new_pools) if !new_pools.is_empty() => {
                    // On-chain валидация ДО взятия лока (FIX): часовое обновление теперь тоже
                    // дропает мёртвые пулы и освежает динамические fee (Aerodrome). Раньше
                    // валидация была только при первом старте → через час мёртвые пулы могли
                    // вернуться, а fee протухали. Сетевые вызовы вне лока — не блокируем читателей.
                    let new_pools = crate::streams::price::validate_pools_onchain(
                        &self.http_rpc_url, new_pools,
                    ).await;
                    if new_pools.is_empty() {
                        warn!("Обновление: после валидации не осталось живых пулов — оставляем прежний список");
                        sleep(Duration::from_secs(3600)).await;
                        continue;
                    }

                    let mut list = pool_list.write().await;

                    // Preserve NEW pools from FactoryWatcher (not yet indexed by GeckoTerminal)
                    let factory_pools: Vec<PoolConfig> = list.iter()
                        .filter(|p| p.label.starts_with("NEW"))
                        .cloned()
                        .collect();

                    *list = new_pools;

                    let mut kept = 0usize;
                    for fp in factory_pools {
                        if list.len() < MAX_POOLS && !list.iter().any(|p| p.address == fp.address) {
                            list.push(fp);
                            kept += 1;
                        }
                    }
                    if kept > 0 {
                        info!("   ♻️  Сохранено {} NEW-пулов от FactoryWatcher", kept);
                    }
                    info!("📋 Пулов в мониторинге: {}", list.len());
                }
                Ok(_)  => info!("Обновление: новых пулов не найдено"),
                Err(e) => error!("Ошибка обновления пулов: {}", e),
            }

            sleep(Duration::from_secs(3600)).await;
        }
    }
}

// Resolve token symbol and decimals from GeckoTerminal included data,
// falling back to hardcoded known values (subgraph/GeckoTerminal can be wrong).
fn token_info(included: Option<&&GeckoIncluded>, addr_lower: &str) -> (String, i32) {
    let symbol = known_symbol(addr_lower)
        .map(|s| s.to_string())
        .unwrap_or_else(|| {
            included
                .and_then(|t| t.attributes.symbol.as_deref())
                .unwrap_or("???")
                .to_string()
        });

    let decimals = known_decimals(addr_lower).unwrap_or_else(|| {
        included
            .and_then(|t| t.attributes.decimals.as_ref())
            .and_then(|d| match d {
                serde_json::Value::Number(n) => n.as_i64().map(|v| v as i32),
                serde_json::Value::String(s) => s.parse().ok(),
                _ => None,
            })
            .unwrap_or(18)
    });

    (symbol, decimals)
}

// ── Multicall3: fee / tickSpacing / decimals одним вызовом ──────────────────
// Раньше слали JSON-RPC batch по 50 eth_call → бесплатные RPC резали батч / слали 429,
// и весь чанк падал разом (видели «ошибка RPC: 91/117»). Multicall3.aggregate3 делает
// ОДИН eth_call на ~80 пулов через 0xcA11... — надёжно, без 429, allowFailure изолирует сбои.
const MULTICALL3: &str = "0xcA11bde05977b3631167028862bE2a173976CA11";

sol! {
    #[allow(missing_docs)]
    interface IMulticall3 {
        struct Call3 { address target; bool allowFailure; bytes callData; }
        struct AggResult { bool success; bytes returnData; }
        function aggregate3(Call3[] calldata calls) external payable returns (AggResult[] memory returnData);
    }
}

/// Один aggregate3 через HTTP eth_call. None при сетевой/декод-ошибке.
async fn multicall3_call(
    http_rpc: &str,
    calls:    Vec<IMulticall3::Call3>,
) -> Option<Vec<IMulticall3::AggResult>> {
    if calls.is_empty() { return Some(vec![]); }

    let client = reqwest::Client::builder()
        .timeout(Duration::from_secs(20))
        .build()
        .ok()?;

    let calldata = IMulticall3::aggregate3Call { calls }.abi_encode();
    let data_hex = format!("0x{}", hex::encode(&calldata));

    let body = serde_json::json!({
        "jsonrpc": "2.0", "id": 1, "method": "eth_call",
        "params": [{ "to": MULTICALL3, "data": data_hex }, "latest"]
    });

    let resp: serde_json::Value =
        client.post(http_rpc).json(&body).send().await.ok()?.json().await.ok()?;

    if let Some(err) = resp.get("error") {
        warn!("multicall3 eth_call error: {}", err);
        return None;
    }

    let result = resp["result"].as_str()?;
    let bytes  = hex::decode(result.trim_start_matches("0x")).ok()?;
    match IMulticall3::aggregate3Call::abi_decode_returns(&bytes, false) {
        Ok(r)  => Some(r.returnData),
        Err(e) => { warn!("multicall3 decode: {}", e); None }
    }
}

// fee() → uint24 (0xddca3f43) для Uniswap / Pancake / Sushi V3;
// tickSpacing() → int24 (0xd0c93a7c) для Aerodrome Slipstream (CL).
async fn batch_get_fee(
    http_rpc: &str,
    addrs:    &[Address],
    is_aero:  &[bool],
) -> Vec<Option<f64>> {
    let mut results = vec![None::<f64>; addrs.len()];
    if addrs.is_empty() { return results; }

    let fee_sel: Bytes = Bytes::from(vec![0xdd, 0xca, 0x3f, 0x43]); // fee()
    let ts_sel:  Bytes = Bytes::from(vec![0xd0, 0xc9, 0x3a, 0x7c]); // tickSpacing()

    const CHUNK: usize = 80;
    for (ci, chunk) in addrs.chunks(CHUNK).enumerate() {
        let offset = ci * CHUNK;
        let calls: Vec<IMulticall3::Call3> = chunk.iter().enumerate().map(|(i, addr)| {
            let sel = if is_aero[offset + i] { ts_sel.clone() } else { fee_sel.clone() };
            IMulticall3::Call3 { target: *addr, allowFailure: true, callData: sel }
        }).collect();

        let res = match multicall3_call(http_rpc, calls).await {
            Some(r) => r,
            None    => { warn!("batch_get_fee: multicall чанк {ci} не удался"); continue; }
        };

        for (i, item) in res.iter().enumerate() {
            let gi = offset + i;
            if gi >= addrs.len() { break; }
            let rd = item.returnData.as_ref();
            if !item.success || rd.len() < 32 { continue; }
            // uint24/int24 → последние 3 байта 32-байтного слова
            let raw_val = ((rd[rd.len() - 3] as u32) << 16)
                        | ((rd[rd.len() - 2] as u32) << 8)
                        |  (rd[rd.len() - 1] as u32);
            results[gi] = Some(if is_aero[gi] {
                aero_fee_from_tick_spacing(raw_val as i32)
            } else if raw_val > 0 {
                raw_val as f64 / 1_000_000.0
            } else {
                0.0
            });
        }

        sleep(Duration::from_millis(200)).await;
    }

    results
}

// decimals() → uint8 (0x313ce567) для всех уникальных токенов через Multicall3.
// Токены без decimals() просто отсутствуют в map (fallback на known_* / 18 выше).
async fn batch_get_decimals(http_rpc: &str, tokens: &[Address]) -> HashMap<Address, i32> {
    let mut out: HashMap<Address, i32> = HashMap::new();
    if tokens.is_empty() { return out; }

    let dec_sel: Bytes = Bytes::from(vec![0x31, 0x3c, 0xe5, 0x67]); // decimals()

    const CHUNK: usize = 80;
    for chunk in tokens.chunks(CHUNK) {
        let calls: Vec<IMulticall3::Call3> = chunk.iter().map(|addr| {
            IMulticall3::Call3 { target: *addr, allowFailure: true, callData: dec_sel.clone() }
        }).collect();

        let res = match multicall3_call(http_rpc, calls).await {
            Some(r) => r,
            None    => { warn!("batch_get_decimals: multicall не удался"); continue; }
        };

        for (i, item) in res.iter().enumerate() {
            if i >= chunk.len() { break; }
            let rd = item.returnData.as_ref();
            if !item.success || rd.len() < 32 { continue; }
            let d = rd[rd.len() - 1] as i32; // uint8 в последнем байте
            if d > 0 && d <= 36 {
                out.insert(chunk[i], d);
            }
        }

        sleep(Duration::from_millis(200)).await;
    }

    out
}

fn aero_fee_from_tick_spacing(ts: i32) -> f64 {
    match ts.abs() {
        1    => 0.0001,
        50   => 0.0005,
        100  => 0.0005, // Aerodrome 0.05% uses tickSpacing=100 (not 10 like Uniswap)
        200  => 0.003,
        2000 => 0.01,
        _    => 0.003,
    }
}

// Derive tick spacing from fee tier for price simulation.
// Aerodrome 0.05% pools use tickSpacing=100, NOT 10 (Uniswap default).
fn fee_to_tick_spacing(fee: f64, is_aerodrome: bool) -> i32 {
    let fee_bps = (fee * 1_000_000.0).round() as u32;
    if is_aerodrome {
        match fee_bps {
            100  => 1,
            500  => 100, // Aerodrome 0.05%
            3000 => 200,
            _    => 0,
        }
    } else {
        match fee_bps {
            100  => 1,
            500  => 10,
            3000 => 60,
            _    => 0,
        }
    }
}

fn known_symbol(addr: &str) -> Option<&'static str> {
    match addr {
        "0x4200000000000000000000000000000000000006" => Some("WETH"),
        "0x833589fcd6edb6e08f4c7c32d4f71b54bda02913" => Some("USDC"),
        "0xd9aaec86b65d86f6a7b5b1b0c42ffa531710b6ca" => Some("USDbC"),
        "0xcbb7c0000ab88b473b1f5afd9ef808440eed33bf" => Some("cbBTC"),
        "0x2ae3f1ec7f1f5012cfeab0185bfc7aa3cf0dec22" => Some("cbETH"),
        "0xc1cba3fcea344f92d9239c08c0568f6f2f0ee452" => Some("wstETH"),
        "0x940181a94a35a4569e4529a3cdfb74e38fd98631" => Some("AERO"),
        "0x50c5725949a6f0c72e6c4a641f24049a917db0cb" => Some("DAI"),
        "0xb6fe221fe9eef5aba221c348ba20a1bf5e73624c" => Some("rETH"),
        "0x04c0599ae5a44757c0af6f9ec3b93da8976c150a" => Some("weETH"),
        "0x60a3e35cc302bfa44cb288bc5a4f316fdb1adb42" => Some("EURC"),
        "0x532f27101965dd16442e59d40670faf5ebb142e4" => Some("BRETT"),
        "0x4ed4e862860bed51a9570b96d89af5e1b0efefed" => Some("DEGEN"),
        "0x2416092f143378750bb29b79ed961ab195cceea5" => Some("ezETH"),
        "0x6bb7a212910682dcfdbd5bcbb3e28fb4e8da10ee" => Some("GHO"),
        "0xedfa23602d0ec14714057867a78d01e94176bea0" => Some("wrsETH"),
        "0xecac9c5f704e954931349da37f60e39f515c11c1" => Some("LBTC"),
        "0x63706e401c06ac8513145b7687a14804d17f814b" => Some("AAVE"),
        "0x236aa50979d5f3de3bd1eeb40e81137f22ab794b" => Some("tBTC"),
        _ => None,
    }
}

fn known_decimals(addr: &str) -> Option<i32> {
    match addr {
        "0x833589fcd6edb6e08f4c7c32d4f71b54bda02913" => Some(6),  // USDC
        "0xd9aaec86b65d86f6a7b5b1b0c42ffa531710b6ca" => Some(6),  // USDbC
        "0xcbb7c0000ab88b473b1f5afd9ef808440eed33bf" => Some(8),  // cbBTC
        "0x60a3e35cc302bfa44cb288bc5a4f316fdb1adb42" => Some(6),  // EURC
        "0xecac9c5f704e954931349da37f60e39f515c11c1" => Some(8),  // LBTC
        _ => None,
    }
}

// ── GeckoTerminal API types ───────────────────────────────────────────────────

#[derive(Deserialize)]
struct GeckoResponse {
    #[serde(default)]
    data: Vec<GeckoPool>,
    #[serde(default)]
    included: Vec<GeckoIncluded>,
}

#[derive(Deserialize)]
struct GeckoPool {
    attributes:    GeckoPoolAttrs,
    relationships: GeckoRelationships,
}

#[derive(Deserialize)]
struct GeckoPoolAttrs {
    address:        Option<String>,
    reserve_in_usd: Option<String>,
    volume_usd:     Option<GeckoVolume>,
}

#[derive(Deserialize)]
struct GeckoVolume {
    h24: Option<String>,
}

#[derive(Deserialize)]
struct GeckoRelationships {
    base_token:  GeckoTokenRef,
    quote_token: GeckoTokenRef,
}

#[derive(Deserialize)]
struct GeckoTokenRef {
    data: GeckoRef,
}

#[derive(Deserialize)]
struct GeckoRef {
    id: String,
}

#[derive(Deserialize)]
struct GeckoIncluded {
    id:         String,
    #[serde(rename = "type")]
    type_:      String,
    attributes: GeckoTokenAttrs,
}

#[derive(Deserialize)]
struct GeckoTokenAttrs {
    symbol:   Option<String>,
    decimals: Option<serde_json::Value>, // GeckoTerminal returns int or string
}
