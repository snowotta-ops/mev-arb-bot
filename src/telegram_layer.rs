// Кастомный tracing Layer — перехватывает WARN и ERROR логи и пересылает в Telegram.
// Работает параллельно со стандартным выводом в консоль.
// Используется для удалённого мониторинга бота на VPS.

use tokio::sync::mpsc;
use tracing::{Event, Level, Subscriber};
use tracing_subscriber::{layer::Context, Layer};

pub struct TelegramLogLayer {
    tx: mpsc::Sender<String>,
}

impl TelegramLogLayer {
    pub fn new(tx: mpsc::Sender<String>) -> Self {
        Self { tx }
    }
}

struct MsgVisitor {
    parts: Vec<String>,
}

impl tracing::field::Visit for MsgVisitor {
    fn record_debug(&mut self, field: &tracing::field::Field, value: &dyn std::fmt::Debug) {
        let s = format!("{:?}", value);
        let s = s.trim_matches('"');
        if field.name() == "message" {
            self.parts.insert(0, s.to_string());
        } else {
            self.parts.push(format!("{}={}", field.name(), s));
        }
    }

    fn record_str(&mut self, field: &tracing::field::Field, value: &str) {
        if field.name() == "message" {
            self.parts.insert(0, value.to_string());
        } else {
            self.parts.push(format!("{}={}", field.name(), value));
        }
    }
}

impl<S: Subscriber> Layer<S> for TelegramLogLayer {
    fn on_event(&self, event: &Event<'_>, _ctx: Context<'_, S>) {
        let level = *event.metadata().level();
        // Пропускаем INFO и DEBUG — только предупреждения и ошибки
        if level > Level::WARN {
            return;
        }

        let mut visitor = MsgVisitor { parts: Vec::new() };
        event.record(&mut visitor);
        if visitor.parts.is_empty() {
            return;
        }

        let emoji = if level == Level::ERROR { "🔴" } else { "⚠️" };
        let msg = format!("{} {}", emoji, visitor.parts.join("  "));

        // try_send: если буфер полон — молча дропаем, не блокируем основной поток
        let _ = self.tx.try_send(msg);
    }
}

/// Фоновая задача: читает из канала и отправляет в Telegram.
/// Rate limit: 1 сообщение в 5 секунд, чтобы не спамить.
pub async fn run_log_forwarder(
    mut rx:  mpsc::Receiver<String>,
    bot:     crate::telegram::TelegramBot,
) {
    let mut last_msg = String::new();

    while let Some(msg) = rx.recv().await {
        // Пропускаем дубликаты подряд (одна и та же ошибка N раз)
        if msg == last_msg {
            continue;
        }
        last_msg = msg.clone();

        // HTML-escape для Telegram
        let safe = msg
            .replace('&', "&amp;")
            .replace('<', "&lt;")
            .replace('>', "&gt;");

        let text = format!(
            "📋 <b>Bot Log</b>\n<code>{}</code>",
            &safe[..safe.len().min(900)]
        );

        bot.send(&text).await;

        // Rate limit — не более 1 сообщения в 5 секунд
        tokio::time::sleep(tokio::time::Duration::from_secs(5)).await;
    }
}
