use anyhow::Result;
use std::io::{Read, Write};

pub mod feedback;
pub mod kcp;
pub mod protocol;
pub mod updater;

#[cfg(feature = "clipboard")]
pub mod clipboard;

pub struct Connection {
    pub reader: Box<dyn Read + Send>,
    pub writer: Box<dyn Write + Send>,
}

pub type Incoming = Box<dyn Iterator<Item = Result<Connection>> + Send>;

pub trait Transport: Send + Sync {
    fn connect(&self, address: &str) -> Result<Connection>;
    fn incoming(&self, address: &str) -> Result<Incoming>;
}
