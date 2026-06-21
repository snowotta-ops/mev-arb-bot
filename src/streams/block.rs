use alloy::providers::{Provider, ProviderBuilder, WsConnect};
use anyhow::Result;
use futures::StreamExt;
use std::sync::Arc;
use tokio::sync::broadcast;
use tokio::time::{sleep, Duration};
use tracing::{info, warn, error};

use crate::rpc_rotator::RpcRotator;

pub struct BlockStream {
    rotator: Arc<RpcRotator>,
}

impl BlockStream {
    pub fn new(rotator: Arc<RpcRotator>) -> Self {
        Self { rotator }
    }

    pub async fn subscribe(&self) -> Result<broadcast::Receiver<u64>> {
        let rotator = self.rotator.clone();
        let (tx, rx) = broadcast::channel::<u64>(256);

        tokio::spawn(async move {
            let mut backoff = Duration::from_secs(1);
            loop {
                let ws = WsConnect::new(rotator.ws());
                match ProviderBuilder::new().on_ws(ws).await {
                    Ok(provider) => {
                        match provider.subscribe_blocks().await {
                            Ok(subscription) => {
                                info!("BlockStream подписан на новые блоки");
                                backoff = Duration::from_secs(1); // сбрасываем при успехе
                                let mut stream = subscription.into_stream();
                                while let Some(block) = stream.next().await {
                                    let num = block.inner.number;
                                    let _ = tx.send(num);
                                }
                                warn!("BlockStream: поток прервался, переподключение через {:?}...", backoff);
                            }
                            Err(e) => error!("subscribe_blocks: {}", e),
                        }
                    }
                    Err(e) => error!("BlockStream WS connect: {}", e),
                }
                sleep(backoff).await;
                backoff = (backoff * 2).min(Duration::from_secs(30));
            }
        });

        Ok(rx)
    }
}