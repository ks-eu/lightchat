//! routing and conversion for message units.
//!
//! extra notes for implementation:
//!
//! order is
//! receive message -> get message_id -> convert -> try_send -> send to database handler
//! if there is failure at these steps (except database handler send), then send ServerMessageFail
//! (needs to be implmeneted)
//!

use std::error::Error;

use tokio::sync::{mpsc, oneshot};

use flpc::unit::{
    Message,
    ServerMessage,
    PrivateMessage,
    ServerPrivateMessage,
};

use crate::limid::LimId;


// Requests an ID from the generator.
async fn get_limid(
    limid_tx: &mpsc::Sender<oneshot::Sender<LimId>>,
) -> Result<LimId, Box<dyn Error + Send + Sync>> {
    let (reply, response) = oneshot::channel();
    limid_tx.send(reply).await?;
    response.await.map_err(Into::into)
}

pub trait ToServer{
    type Output;

    async fn to_server(
        self,
        id: u16,
        limid_tx: &mpsc::Sender<oneshot::Sender<LimId>>
    ) -> Result<Self::Output, Box<dyn Error + Send + Sync>>;
}

impl ToServer for Message {
    type Output = ServerMessage;

    async fn to_server(
        self,
        id: u16,
        limid_tx: &mpsc::Sender<oneshot::Sender<LimId>>,
    ) -> Result<Self::Output, Box<dyn Error + Send + Sync>> {
        let limid = u64::from_be_bytes(get_limid(limid_tx).await?.to_be_bytes());
        Ok(ServerMessage::new(id, limid, self.message().clone()))
    }
}

impl ToServer for PrivateMessage {
    type Output = ServerPrivateMessage;

    async fn to_server(
        self,
        id: u16,
        limid_tx: &mpsc::Sender<oneshot::Sender<LimId>>,
    ) -> Result<Self::Output, Box<dyn Error + Send + Sync>> {
        let limid = u64::from_be_bytes(get_limid(limid_tx).await?.to_be_bytes());
        Ok(ServerPrivateMessage::new(id, *self.target(), limid, self.message().clone()))
    }
}
        
#[cfg(test)]
#[path = "../../../tests/orchestration/get_limid.rs"]
mod get_limid_tests;
