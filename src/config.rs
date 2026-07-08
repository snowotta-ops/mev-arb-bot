use anyhow::{Context, Result};
use std::env;

#[derive(Clone)]
pub struct Config {
    pub rpc_ws_url:        String,
    pub rpc_http_url:      String,
    /// Flashblocks-aware HTTP-эндпойнт (читаем `pending` = живой мини-блок).
    /// Используется ТОЛЬКО для flash-рефреша цен и freshness-recheck.
    /// По умолчанию публичный base.org; рекомендуется QuickNode (выше лимиты).
    pub flashblocks_rpc_url: String,
    pub private_key:       String,
    pub contract_address:  String,
    pub subgraph_api_key:  String,
    pub flashbots_rpc_url:    Option<String>,
    pub mev_blocker_url:      Option<String>,
    pub merkle_rpc_url:       Option<String>,
    pub telegram_bot_token:   Option<String>,
    pub telegram_chat_id:     Option<String>,
    pub min_profit_wei:       u128,
    pub flashloan_fee_bps: u32,
    pub chain_id:          u64,
    /// Включён ли треугольный арб. env TRIANGLE_ENABLED (default true). Kill-switch: =false.
    pub triangle_enabled:  bool,
    /// Включён ли ПРЯМОЙ арб. env DIRECT_ARB_ENABLED (default true). Поставь false, чтобы
    /// не жечь газ на проигрышных по латентности мажорах и зарезервировать газ под триангл.
    pub direct_arb_enabled: bool,
}

impl Config {
    pub fn load() -> Result<Self> {
        dotenvy::dotenv().ok();

        Ok(Self {
            rpc_ws_url: env::var("RPC_WS_URL")
                .context("RPC_WS_URL не задан в .env")?,

            rpc_http_url: env::var("RPC_HTTP_URL")
                .context("RPC_HTTP_URL не задан в .env")?,

            // Flashblocks-эндпойнт. Если не задан — публичный base.org (но у него низкие лимиты;
            // лучше QuickNode/dRPC с поддержкой flashblocks).
            flashblocks_rpc_url: env::var("FLASHBLOCKS_RPC_URL")
                .unwrap_or_else(|_| "https://mainnet.base.org".to_string()),

            private_key: env::var("PRIVATE_KEY")
                .context("PRIVATE_KEY не задан в .env")?,

            contract_address: env::var("CONTRACT_ADDRESS")
                .context("CONTRACT_ADDRESS не задан в .env")?,

            // No longer required — pool discovery uses GeckoTerminal (free, no key needed).
            subgraph_api_key: env::var("SUBGRAPH_API_KEY").unwrap_or_default(),

            flashbots_rpc_url:  env::var("FLASHBOTS_RPC_URL").ok(),
            mev_blocker_url:    env::var("MEV_BLOCKER_URL").ok(),
            merkle_rpc_url:     env::var("MERKLE_RPC_URL").ok(),
            telegram_bot_token: env::var("TELEGRAM_BOT_TOKEN").ok(),
            telegram_chat_id:   env::var("TELEGRAM_CHAT_ID").ok(),

            min_profit_wei: env::var("MIN_PROFIT_WEI")
                .unwrap_or_else(|_| "1000000000000000".to_string())
                .parse()
                .context("MIN_PROFIT_WEI должен быть числом")?,

            flashloan_fee_bps: env::var("FLASHLOAN_FEE_BPS")
                .unwrap_or_else(|_| "5".to_string()) // Aave V3: 5 bps (0.05%)
                .parse()
                .context("FLASHLOAN_FEE_BPS должен быть числом")?,

            chain_id: env::var("CHAIN_ID")
                .unwrap_or_else(|_| "8453".to_string())
                .parse()
                .context("CHAIN_ID должен быть числом")?,

            // Треугольный арб включён по умолчанию; выключается TRIANGLE_ENABLED=false.
            // Принимаем "false"/"0"/"no" (без учёта регистра) как выключение.
            triangle_enabled: match env::var("TRIANGLE_ENABLED")
                .unwrap_or_else(|_| "true".to_string())
                .trim()
                .to_lowercase()
                .as_str()
            {
                "false" | "0" | "no" | "off" => false,
                _ => true,
            },

            // Прямой арб включён по умолчанию; выключается DIRECT_ARB_ENABLED=false
            // (режим «только треугольники» — резервирует газ под триангл).
            direct_arb_enabled: match env::var("DIRECT_ARB_ENABLED")
                .unwrap_or_else(|_| "true".to_string())
                .trim()
                .to_lowercase()
                .as_str()
            {
                "false" | "0" | "no" | "off" => false,
                _ => true,
            },
        })
    }
}

/// Адреса ключевых контрактов на Base mainnet
pub struct BaseAddresses;

impl BaseAddresses {
    /// Aave V3 Pool — для flashloan
    pub const AAVE_POOL: &'static str =
        "0xA238Dd80C259a72e81d7e4664a9801593F98d1c5";

    /// Uniswap V3 Router
    pub const UNISWAP_V3_ROUTER: &'static str =
        "0x2626664c2603336E57B271c5C0b26F421741e481";

    /// Uniswap V2 Router (BaseSwap форк)
    pub const BASESWAP_ROUTER: &'static str =
        "0x327Df1E6de05895d2ab08513aaDD9313Fe505d86";

    /// Aerodrome Router (крупнейший DEX на Base)
    pub const AERODROME_ROUTER: &'static str =
        "0xcF77a3Ba9A5CA399B7c97c74d54e5b1Beb874E43";

    /// WETH на Base
    pub const WETH: &'static str =
        "0x4200000000000000000000000000000000000006";

    /// USDC на Base
    pub const USDC: &'static str =
        "0x833589fCD6eDb6E08f4c7C32D4f71b54bdA02913";

    /// DAI на Base  
    pub const DAI: &'static str =
        "0x50c5725949A6F0c72E6C4a641F24049A917DB0Cb";

    pub const SUBGRAPH_URL: &str = 
    "https://api.thegraph.com/subgraphs/name/uniswap/uniswap-v3";

    pub const POOL_DISCOVERY_ENABLED: bool = true;
    pub const POOL_DISCOVERY_INTERVAL_SECS: u64 = 3600; // 1 час
}