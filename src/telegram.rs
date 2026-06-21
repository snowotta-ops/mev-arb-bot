// Telegram уведомления — отправляются когда бот находит/исполняет арб.
// Все ошибки отправки молча логируются — Telegram никогда не блокирует бота.

use reqwest::Client;
use std::time::Duration;
use tokio::time::timeout;
use tracing::warn;

#[derive(Clone)]
pub struct TelegramBot {
    client:  Client,
    token:   String,
    chat_id: String,
}

impl TelegramBot {
    pub fn new(token: String, chat_id: String) -> Self {
        Self {
            client: Client::builder()
                .timeout(Duration::from_secs(15))
                .connect_timeout(Duration::from_secs(10))
                .build()
                .unwrap_or_default(),
            token,
            chat_id,
        }
    }

    /// Отправить HTML-сообщение. Fire-and-forget — не блокирует основной цикл.
    pub async fn send(&self, text: &str) {
        let url = format!("https://api.telegram.org/bot{}/sendMessage", self.token);
        let body = serde_json::json!({
            "chat_id":    self.chat_id,
            "text":       text,
            "parse_mode": "HTML"
        });

        let result = timeout(
            Duration::from_secs(5),
            self.client.post(&url).json(&body).send(),
        ).await;

        match result {
            Ok(Ok(resp)) if resp.status().is_success() => {}
            Ok(Ok(resp)) => warn!("Telegram: HTTP {}", resp.status()),
            Ok(Err(e))   => warn!("Telegram: send error: {}", e),
            Err(_)       => warn!("Telegram: timeout"),
        }
    }

    // ── Готовые шаблоны сообщений ─────────────────────────────────

    pub async fn notify_started(&self, contract: &str, chain_id: u64, flashbots: bool) {
        self.send(&format!(
            "🤖 <b>MEV Arb Bot запущен</b>\n\
             📋 Contract: <code>{}</code>\n\
             ⛽ Chain: Base ({})\n\
             🔒 Flashbots: {}",
            contract, chain_id,
            if flashbots { "✅ Включён" } else { "❌ Отключён" }
        )).await;
    }

    pub async fn notify_arb_found(
        &self,
        buy_label:  &str,
        sell_label: &str,
        spread_pct: f64,
        loan_eth:   f64,
        profit_usd: f64,
    ) {
        self.send(&format!(
            "🔥 <b>АРБ НАЙДЕН + СИМУЛЯЦИЯ ОК</b>\n\
             📉 Покупаем: <code>{}</code>\n\
             📈 Продаём:  <code>{}</code>\n\
             📊 Спред: {:.3}%\n\
             💰 Займ: {:.3} ETH\n\
             💵 Ожидаемая прибыль: <b>${:.2}</b>",
            buy_label, sell_label, spread_pct, loan_eth, profit_usd
        )).await;
    }

    pub async fn notify_executed(&self, tx_hash: &str, profit_usd: f64) {
        self.send(&format!(
            "💰 <b>ВЫПОЛНЕНО УСПЕШНО!</b>\n\
             🔗 TX: <a href=\"https://basescan.org/tx/{}\">{}</a>\n\
             💵 Прибыль: <b>${:.4}</b>",
            tx_hash, &tx_hash[..20], profit_usd
        )).await;
    }

    pub async fn notify_exec_error(&self, error: &str) {
        self.send(&format!(
            "❌ <b>Ошибка исполнения</b>\n\
             <code>{}</code>",
            &error[..error.len().min(300)]
        )).await;
    }

    pub async fn notify_heartbeat(
        &self,
        uptime_mins:        u64,
        iterations:         u64,
        arb_seen:           u64,
        sim_ok:             u64,
        eth_price:          f64,
        best_spread:        &str,
        total_profit_usd:   f64,
        total_gas_usd:      f64,
        executed_count:     u32,
    ) {
        let net_pnl = total_profit_usd - total_gas_usd;
        let pnl_emoji = if net_pnl >= 0.0 { "🟢" } else { "🔴" };
        self.send(&format!(
            "💓 <b>Heartbeat — бот жив</b>\n\
             ⏱ Uptime: {} мин\n\
             🔁 Итераций: {}\n\
             🔍 Арб найдено: {}\n\
             ✅ Симуляций ОК: {}\n\
             💰 Исполнено: {}\n\
             {} P&amp;L: <b>${:.3}</b> (прибыль ${:.3} − газ ${:.3})\n\
             💲 ETH: ${:.0}\n\
             📊 Лучший спред: {}",
            uptime_mins, iterations, arb_seen, sim_ok, executed_count,
            pnl_emoji, net_pnl, total_profit_usd, total_gas_usd,
            eth_price, best_spread
        )).await;
    }
}
