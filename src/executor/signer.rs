// src/executor/signer.rs
use alloy::primitives::Address;
use alloy::signers::local::PrivateKeySigner;
use anyhow::Result;
use tracing::debug;

pub struct Signer {
    private_key: PrivateKeySigner,
    address: Address,
}

impl Signer {
    pub fn new(private_key_hex: &str) -> Result<Self> {
        let pk_str = private_key_hex.trim_start_matches("0x");
        let private_key: PrivateKeySigner = pk_str.parse()?;
        let address = private_key.address();

        debug!("Signer инициализирован для адреса: {}", address);

        Ok(Self {
            private_key,
            address,
        })
    }

    pub fn address(&self) -> Address {
        self.address
    }
}