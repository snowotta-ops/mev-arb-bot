// Flashblocks — публичный стрим пре-блоков Base (~200мс) как ТРИГГЕР обновления цен.
//
// wss://mainnet.flashblocks.base.org/ws шлёт payload каждого мини-блока. Содержимое нам
// не нужно (с v0.8.0 там нет логов) — нужен лишь сигнал «состояние продвинулось». На каждый
// мини-блок шлём растущий счётчик-epoch в trigger_tx; PriceStream по нему делает pending-рефреш
// топ-пулов на 200мс-свежих ценах.
//
// Полностью FAIL-SAFE и аддитивно: если WS недоступен/упал — бот продолжает работать на обычных
// путях (блоки + Swap-события), просто без 200мс-ускорения. Ничего не ломается.

use tokio::sync::broadcast;
use tokio::time::{sleep, Duration};
use tracing::{info, warn};
use futures::StreamExt;
use tokio_tungstenite::connect_async;
use tokio_tungstenite::tungstenite::Message;

const FLASHBLOCKS_WS: &str = "wss://mainnet.flashblocks.base.org/ws";

pub struct FlashblockStream;

impl FlashblockStream {
    /// Подключается к публичному flashblocks-WS и на каждый мини-блок шлёт epoch в trigger_tx.
    /// epoch начинается с 1e9 — заведомо выше реальных номеров блоков Base (~47M), чтобы
    /// flash-стампы НИКОГДА не совпадали с block-path стампами (детектор сравнивает только
    /// пулы с одинаковым updated_at_block; flash-обновления сравниваются между собой).
    pub async fn run(trigger_tx: broadcast::Sender<u64>) {
        let mut epoch: u64 = 1_000_000_000;

        loop {
            match connect_async(FLASHBLOCKS_WS).await {
                Ok((ws_stream, _)) => {
                    info!("⚡ Flashblocks WS подключён — 200мс-триггер активен");
                    let (_write, mut read) = ws_stream.split();

                    while let Some(msg) = read.next().await {
                        match msg {
                            Ok(Message::Text(_)) | Ok(Message::Binary(_)) => {
                                epoch = epoch.wrapping_add(1);
                                // broadcast: если получателей нет/лаг — просто игнор, не блокируемся.
                                let _ = trigger_tx.send(epoch);
                            }
                            Ok(Message::Close(_)) => {
                                warn!("Flashblocks WS закрыт сервером — реконнект");
                                break;
                            }
                            Ok(_) => {} // Ping/Pong/Frame — tungstenite авто-pong
                            Err(e) => {
                                warn!("Flashblocks WS ошибка чтения: {} — реконнект", e);
                                break;
                            }
                        }
                    }
                }
                Err(e) => {
                    warn!("Flashblocks WS не подключился: {} — повтор через 10с", e);
                    sleep(Duration::from_secs(10)).await;
                    continue;
                }
            }

            // Реконнект с небольшой паузой (поток жив, просто без ускорения в это время).
            sleep(Duration::from_secs(5)).await;
        }
    }
}
