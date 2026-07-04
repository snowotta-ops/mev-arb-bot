//! Self-indexed позиции Aave V3 (Фаза 2): персистентный индекс заёмщиков.
//!
//! Стратегия (выбор пользователя): СНАЧАЛА ОКНО, ПОТОМ ФОНОМ ПОЛНАЯ.
//!   • window-bootstrap — при первом запуске сканируем последние N блоков → сразу рабочий список;
//!   • forward — инкрементально догоняем голову цепи;
//!   • deep-index — бюджетно сканируем ВНИЗ к деплою Aave чанками, чекпойнт на диск;
//!     резюмируется между запусками (в Фазе 3 станет фоновым tokio-таском).
//!
//! Индекс хранит лишь МНОЖЕСТВО кандидатов (onBehalfOf из Borrow). Балансы/HF берём
//! ЖИВЫМИ из getUserAccountData (см. aave.rs) — события дают «кого проверять», а не «сколько».
//!
//! Без субграфа/внешних ключей — только наши RPC (под ротацию).

use alloy::primitives::{Address, U256};
use alloy::sol;
use alloy::sol_types::SolEvent;
use serde::{Deserialize, Serialize};
use std::collections::HashSet;
use std::path::PathBuf;
use std::time::Duration;
use tracing::{info, warn};

use crate::aave::AAVE_POOL;

sol! {
    // Aave V3 Pool. Владелец долга (= цель ликвидации) — indexed onBehalfOf (topic[2]).
    // `user` НЕ indexed (лежит в data). interestRateMode (enum) кодируется как uint8.
    event Borrow(
        address indexed reserve,
        address user,
        address indexed onBehalfOf,
        uint256 amount,
        uint8   interestRateMode,
        uint256 borrowRate,
        uint16  indexed referralCode
    );

    // Запись о СОСТОЯВШЕЙСЯ ликвидации. topics: [1]=collateral, [2]=debt, [3]=user.
    // data: debtToCover, liquidatedCollateralAmount, liquidator, receiveAToken.
    event LiquidationCall(
        address indexed collateralAsset,
        address indexed debtAsset,
        address indexed user,
        uint256 debtToCover,
        uint256 liquidatedCollateralAmount,
        address liquidator,
        bool    receiveAToken
    );
}

/// Состоявшаяся ликвидация (распарсенное событие LiquidationCall).
#[derive(Debug, Clone)]
pub struct LiquidationEvent {
    pub block:                u64,
    pub collateral:           Address,
    pub debt:                 Address,
    pub user:                 Address,
    pub debt_to_cover_raw:    U256,  // в единицах debt-актива
    pub collateral_seized_raw: U256, // в единицах collateral-актива
    pub liquidator:           Address,
}

/// Стартовый размер чанка getLogs (блоков). При ошибке провайдера делится пополам до MIN_CHUNK.
const DEFAULT_CHUNK: u64 = 5_000;
const MIN_CHUNK:     u64 = 500;

/// Состояние индекса, сериализуемое на диск (JSON). Резюмируется между запусками.
#[derive(Serialize, Deserialize, Default, Clone)]
pub struct IndexState {
    /// Нижняя граница deep-скана (≈ блок деплоя Aave V3 Base). Ниже не идём.
    pub deploy_floor:    u64,
    /// Самый НИЗКИЙ просканированный блок (deep-курсор). == deploy_floor → история пройдена.
    pub backward_cursor: u64,
    /// Самый ВЫСОКИЙ просканированный блок (forward-курсор). 0 → индекс ещё не инициализирован.
    pub forward_cursor:  u64,
    /// Уникальные заёмщики (onBehalfOf), 0x-hex. Источник истины — HashSet в памяти.
    pub users:           Vec<String>,
}

/// Персистентный индекс позиций. `users` (HashSet) — рантайм-зеркало `state.users`.
pub struct PositionIndex {
    path:  PathBuf,
    state: IndexState,
    users: HashSet<Address>,
}

impl PositionIndex {
    /// Загружает индекс с диска (или пустой). `deploy_floor` всегда берётся из аргумента
    /// (env-переопределение), даже если в файле было другое значение.
    pub fn load(path: PathBuf, deploy_floor: u64) -> Self {
        let state: IndexState = std::fs::read_to_string(&path).ok()
            .and_then(|s| serde_json::from_str(&s).ok())
            .unwrap_or_default();

        let mut users = HashSet::new();
        for s in &state.users {
            if let Ok(a) = s.parse::<Address>() { users.insert(a); }
        }

        let mut idx = Self { path, state, users };
        idx.state.deploy_floor = deploy_floor;
        idx
    }

    /// Пишет состояние на диск (pretty JSON).
    pub fn save(&self) -> anyhow::Result<()> {
        let json = serde_json::to_string_pretty(&self.state)?;
        std::fs::write(&self.path, json)?;
        Ok(())
    }

    pub fn len(&self) -> usize { self.users.len() }
    pub fn is_empty(&self) -> bool { self.users.is_empty() }
    pub fn user_addresses(&self) -> Vec<Address> { self.users.iter().copied().collect() }
    /// Знаем ли мы этого юзера (есть ли в индексе).
    pub fn contains(&self, a: &Address) -> bool { self.users.contains(a) }
    /// (backward_cursor, deploy_floor) — прогресс deep-индексации.
    pub fn deep_progress(&self) -> (u64, u64) { (self.state.backward_cursor, self.state.deploy_floor) }
    pub fn deep_done(&self) -> bool { self.state.backward_cursor <= self.state.deploy_floor }

    fn insert(&mut self, a: Address) {
        if self.users.insert(a) {
            self.state.users.push(a.to_string());
        }
    }

    /// Window-bootstrap (первый запуск) или инкрементальный догон головы.
    /// Возвращает число НОВЫХ заёмщиков, добавленных этим вызовом.
    pub async fn sync_forward(
        &mut self,
        client: &reqwest::Client,
        http_rpc: &str,
        head: u64,
        window_blocks: u64,
    ) -> anyhow::Result<usize> {
        let topic0 = borrow_topic0();
        let before = self.users.len();

        if self.state.forward_cursor == 0 {
            // Первый запуск: сканируем окно последних window_blocks.
            let window_start = head.saturating_sub(window_blocks);
            info!(window_start, head, "🪟 Window-bootstrap");
            let addrs = scan_range(client, http_rpc, window_start, head, &topic0).await;
            for a in addrs { self.insert(a); }
            self.state.forward_cursor  = head;
            self.state.backward_cursor = window_start;
        } else if head > self.state.forward_cursor {
            // Инкрементальный догон: [forward_cursor+1, head].
            let from = self.state.forward_cursor + 1;
            info!(from, head, "⏩ Догон головы");
            let addrs = scan_range(client, http_rpc, from, head, &topic0).await;
            for a in addrs { self.insert(a); }
            self.state.forward_cursor = head;
        }

        Ok(self.users.len() - before)
    }

    /// Бюджетный шаг deep-индексации ВНИЗ от backward_cursor к deploy_floor.
    /// `max_calls` ограничивает число getLogs за вызов (RPC-дружелюбно, чекпойнт-резюм).
    /// Возвращает true, если история пройдена до deploy_floor.
    pub async fn deep_index_step(
        &mut self,
        client: &reqwest::Client,
        http_rpc: &str,
        max_calls: usize,
    ) -> bool {
        if self.deep_done() { return true; }

        let topic0 = borrow_topic0();
        let floor  = self.state.deploy_floor;
        let mut to    = self.state.backward_cursor.saturating_sub(1);
        let mut calls = 0usize;
        let mut chunk = DEFAULT_CHUNK;

        while calls < max_calls && to >= floor {
            let from = to.saturating_sub(chunk - 1).max(floor);
            match borrowers_in_window(client, http_rpc, from, to, &topic0).await {
                Ok(addrs) => {
                    for a in addrs { self.insert(a); }
                    calls += 1;
                    self.state.backward_cursor = from;
                    if from == floor { break; }
                    to = from - 1;
                    chunk = DEFAULT_CHUNK; // восстанавливаем чанк после успеха
                }
                Err(e) => {
                    if chunk > MIN_CHUNK { chunk = (chunk / 2).max(MIN_CHUNK); continue; }
                    warn!(from, to, "deep getLogs пропущен: {}", e);
                    calls += 1;
                    self.state.backward_cursor = from;
                    if from == floor { break; }
                    to = from - 1;
                }
            }
        }
        self.deep_done()
    }
}

/// Текущая высота цепи.
pub async fn chain_head(http_rpc: &str) -> anyhow::Result<u64> {
    let client = reqwest::Client::builder().timeout(Duration::from_secs(20)).build()?;
    eth_block_number(&client, http_rpc).await
}

/// Универсальный getLogs [from,to] с опциональным фильтром адреса и одним topic0.
/// Для разведки других протоколов (Morpho/Moonwell) с их событиями ликвидаций.
pub async fn fetch_logs_range(
    http_rpc: &str, address: Option<&str>, topic0: &str, from: u64, to: u64,
) -> anyhow::Result<Vec<serde_json::Value>> {
    if from > to { return Ok(vec![]); }
    let client = reqwest::Client::builder().timeout(Duration::from_secs(25)).build()?;
    let mut filter = serde_json::json!({
        "fromBlock": format!("0x{:x}", from),
        "toBlock":   format!("0x{:x}", to),
        "topics":    [topic0]
    });
    if let Some(a) = address { filter["address"] = serde_json::json!(a); }
    let body = serde_json::json!({ "jsonrpc": "2.0", "id": 1, "method": "eth_getLogs", "params": [filter] });
    let resp: serde_json::Value = client.post(http_rpc).json(&body).send().await?.json().await?;
    if let Some(err) = resp.get("error") {
        return Err(anyhow::anyhow!("getLogs error: {}", err));
    }
    Ok(resp["result"].as_array().cloned().unwrap_or_default())
}

/// Сканирует историю состоявшихся ликвидаций (LiquidationCall) за последние `lookback_blocks`.
/// Read-only: отвечает на вопрос «есть ли на Base реальные ликвидации, как часто и какого размера».
pub async fn fetch_liquidations(
    http_rpc: &str, lookback_blocks: u64,
) -> anyhow::Result<Vec<LiquidationEvent>> {
    let client = reqwest::Client::builder().timeout(Duration::from_secs(30)).build()?;
    let head   = eth_block_number(&client, http_rpc).await?;
    let start  = head.saturating_sub(lookback_blocks);
    let topic0 = format!("0x{}", hex::encode(LiquidationCall::SIGNATURE_HASH));

    let mut events = Vec::new();
    let mut chunk  = DEFAULT_CHUNK;
    let mut to     = head;

    loop {
        if to < start { break; }
        let from = to.saturating_sub(chunk - 1).max(start);
        match eth_get_logs(&client, http_rpc, AAVE_POOL, from, to, &topic0).await {
            Ok(logs) => {
                for log in &logs {
                    if let Some(ev) = parse_liquidation(log) { events.push(ev); }
                }
                info!(from, to, total = events.len(), "🔎 Скан LiquidationCall");
                if from == start { break; }
                to = from - 1;
                chunk = DEFAULT_CHUNK;
            }
            Err(e) => {
                if chunk > MIN_CHUNK { chunk = (chunk / 2).max(MIN_CHUNK); continue; }
                warn!(from, to, "liquidations getLogs пропущен: {}", e);
                if from == start { break; }
                to = from - 1;
            }
        }
    }
    Ok(events)
}

/// Ликвидации (LiquidationCall) в диапазоне [from, to] — для инкрементального live-трекинга
/// в daemon (диапазон маленький, один getLogs). При ошибке RPC возвращает Err.
pub async fn fetch_liquidations_range(
    http_rpc: &str, from: u64, to: u64,
) -> anyhow::Result<Vec<LiquidationEvent>> {
    if from > to { return Ok(vec![]); }
    let client = reqwest::Client::builder().timeout(Duration::from_secs(20)).build()?;
    let topic0 = format!("0x{}", hex::encode(LiquidationCall::SIGNATURE_HASH));
    let logs = eth_get_logs(&client, http_rpc, AAVE_POOL, from, to, &topic0).await?;
    Ok(logs.iter().filter_map(parse_liquidation).collect())
}

fn parse_liquidation(log: &serde_json::Value) -> Option<LiquidationEvent> {
    let topics = log.get("topics")?.as_array()?;
    if topics.len() < 4 { return None; }
    let collateral = topic_to_address(topics.get(1)?.as_str()?)?;
    let debt       = topic_to_address(topics.get(2)?.as_str()?)?;
    let user       = topic_to_address(topics.get(3)?.as_str()?)?;

    let data = hex::decode(log.get("data")?.as_str()?.trim_start_matches("0x")).ok()?;
    if data.len() < 96 { return None; }
    let debt_to_cover_raw     = U256::from_be_slice(&data[0..32]);
    let collateral_seized_raw = U256::from_be_slice(&data[32..64]);
    let liquidator            = Address::from_slice(&data[76..96]); // слово 2, последние 20 байт

    let block = log.get("blockNumber").and_then(|h| h.as_str())
        .and_then(|h| u64::from_str_radix(h.trim_start_matches("0x"), 16).ok())
        .unwrap_or(0);

    Some(LiquidationEvent {
        block, collateral, debt, user, debt_to_cover_raw, collateral_seized_raw, liquidator,
    })
}

/// Сканирует [from, to] полностью (адаптивный чанк) → заёмщики (с повторами).
async fn scan_range(
    client: &reqwest::Client, http_rpc: &str, from: u64, to: u64, topic0: &str,
) -> Vec<Address> {
    let mut found: Vec<Address> = Vec::new();
    let mut chunk  = DEFAULT_CHUNK;
    let mut cur_to = to;

    while cur_to >= from {
        let cur_from = cur_to.saturating_sub(chunk - 1).max(from);
        match borrowers_in_window(client, http_rpc, cur_from, cur_to, topic0).await {
            Ok(a) => {
                found.extend(a);
                if cur_from == from { break; }
                cur_to = cur_from - 1;
                chunk  = DEFAULT_CHUNK;
            }
            Err(e) => {
                if chunk > MIN_CHUNK { chunk = (chunk / 2).max(MIN_CHUNK); continue; }
                warn!(cur_from, cur_to, "getLogs пропущен: {}", e);
                if cur_from == from { break; }
                cur_to = cur_from - 1;
            }
        }
    }
    found
}

/// Заёмщики (onBehalfOf) из одного окна [from, to].
async fn borrowers_in_window(
    client: &reqwest::Client, http_rpc: &str, from: u64, to: u64, topic0: &str,
) -> anyhow::Result<Vec<Address>> {
    let logs = eth_get_logs(client, http_rpc, AAVE_POOL, from, to, topic0).await?;
    let mut v = Vec::new();
    for log in &logs {
        if let Some(addr) = log.get("topics").and_then(|t| t.as_array())
            .and_then(|t| t.get(2)).and_then(|x| x.as_str()).and_then(topic_to_address)
        {
            v.push(addr);
        }
    }
    Ok(v)
}

fn borrow_topic0() -> String {
    format!("0x{}", hex::encode(Borrow::SIGNATURE_HASH))
}

async fn eth_block_number(client: &reqwest::Client, http_rpc: &str) -> anyhow::Result<u64> {
    let body = serde_json::json!({ "jsonrpc": "2.0", "id": 1, "method": "eth_blockNumber", "params": [] });
    let resp: serde_json::Value = client.post(http_rpc).json(&body).send().await?.json().await?;
    // Поверхностно показываем тело ошибки (например «API key disabled»), а не глухое «нет result».
    if let Some(err) = resp.get("error") {
        return Err(anyhow::anyhow!("eth_blockNumber RPC error: {}", err));
    }
    let h = resp["result"].as_str().ok_or_else(|| anyhow::anyhow!("eth_blockNumber: нет result ({})", resp))?;
    Ok(u64::from_str_radix(h.trim_start_matches("0x"), 16)?)
}

async fn eth_get_logs(
    client: &reqwest::Client,
    http_rpc: &str,
    address: &str,
    from: u64,
    to: u64,
    topic0: &str,
) -> anyhow::Result<Vec<serde_json::Value>> {
    let body = serde_json::json!({
        "jsonrpc": "2.0", "id": 1, "method": "eth_getLogs",
        "params": [{
            "address":   address,
            "fromBlock": format!("0x{:x}", from),
            "toBlock":   format!("0x{:x}", to),
            "topics":    [topic0]
        }]
    });
    let resp: serde_json::Value = client.post(http_rpc).json(&body).send().await?.json().await?;
    if let Some(err) = resp.get("error") {
        return Err(anyhow::anyhow!("getLogs error: {}", err));
    }
    Ok(resp["result"].as_array().cloned().unwrap_or_default())
}

/// 32-байтный indexed topic (hex) → Address (последние 20 байт).
fn topic_to_address(topic: &str) -> Option<Address> {
    let h = topic.trim_start_matches("0x");
    if h.len() != 64 { return None; }
    format!("0x{}", &h[24..]).parse::<Address>().ok()
}
