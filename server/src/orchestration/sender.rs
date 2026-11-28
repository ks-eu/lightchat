//! contains the sender part of the main orchestrator. Recieves flpcunits, sends them to where they
//! need to go.


use tokio::sync::{
    mpsc,
};

use flpc::unit::{
    FlpcUnit,
    ServerMessage,
    ServerPrivateMessage,
    UserJoined,
    UserLeft,
    UserRegistered,
    UserRemoved,
    ChangedUsername,
    ServerMessageFail,
    Ping,
    UserNotOnline,
};

use crate::database::messages::{
    MessageRequest,
};

pub trait Broadcastable: Into<FlpcUnit> {}

impl Broadcastable for ServerMessage {}
impl Broadcastable for UserJoined {}
impl Broadcastable for UserLeft {}
impl Broadcastable for UserRegistered {}
impl Broadcastable for UserRemoved {}
impl Broadcastable for ChangedUsername {}

pub trait SingleSender: Into<FlpcUnit> {}

impl SingleSender for Ping {}
impl SingleSender for UserNotOnline {}
impl SingleSender for ServerPrivateMessage {}
impl SingleSender for ServerMessageFail {}

pub enum InsertError {
    InvalidId,
    Occupied,
}

pub enum RemoveError {
    InvalidId,
    UserNotFound,
    AlreadyRemoved,
}

pub struct ClientSender {
    writers: Vec<Option<mpsc::Sender<FlpcUnit>>>,
    online_users: Vec<u16>,
    messages_tx: mpsc::Sender<MessageRequest>,
}

impl ClientSender {
    pub fn new(messages_tx: mpsc::Sender<MessageRequest>) -> Self {
        Self {
            writers: vec![None; usize::from(u16::MAX) + 1],
            online_users: Vec::new(),
            messages_tx,
        }
    }
    
    pub fn insert_user(
        &mut self,
        id: u16,
        tx: mpsc::Sender<FlpcUnit>,
    ) -> Result<(), InsertError> {
        let slot = self.writers
            .get_mut(id as usize)
            .ok_or(InsertError::InvalidId)?;

        if slot.is_some() {
            return Err(InsertError::Occupied);
        }

        *slot = Some(tx);
        self.online_users.push(id);

        Ok(())
    }

    pub fn remove_user(
        &mut self,
        id: u16,
    ) -> Result<(), RemoveError> {
        let slot = self.writers
            .get_mut(id as usize)
            .ok_or(RemoveError::InvalidId)?;

        if slot.is_none() {
            return Err(RemoveError::UserNotFound)
        }

        *slot = None;

        if let Some(index) = self.online_users
            .iter()
            .position(|&x| x == id)
        {
            self.online_users.swap_remove(index);
        } else {
            return Err(RemoveError::AlreadyRemoved)
        }
        Ok(())
    }
     

    pub async fn single_sender(
        &self,
        id: u16,
        unit: impl SingleSender,
    ) -> Option<Result<(), mpsc::error::SendError<FlpcUnit>>> {
        if let Some(Some(tx)) = self.writers.get(id as usize) {
            Some(tx.send(unit.into()).await)
        } else {
            None
        }
    }

    pub fn try_broadcast<T: Broadcastable + Clone>(
        &self,
        unit: T,
    ) {
        for id in &self.online_users {
            if let Some(Some(tx)) = self.writers.get(*id as usize) {
                if tx.try_send(unit.clone().into()).is_err() {
                    continue;
                }
            }
        }
    }

    pub async fn send_private_message(
        &self,
        unit: ServerPrivateMessage,
    ) -> Option<ServerPrivateMessage> {
        match self.single_sender(*unit.target(), unit.clone()).await {
            Some(Ok(())) => {
                match self.single_sender(*unit.id(), unit.clone()).await {
                    Some(Ok(())) => return Some(unit),
                    _ => return None,
                }
            }
            Some(Err(_)) => {
                match self.single_sender(*unit.id(), ServerMessageFail::new(0)).await {
                    _ => return None,
                }
            }
            None => {
                match self.single_sender(*unit.id(), UserNotOnline::new()).await {
                    _ => return None,
                }
            }
        }
    }

    pub async fn send_to_messages(
        &self,
        unit: impl Into<MessageRequest>,
    ) {
        let _ = self.messages_tx.send(unit.into()).await;
    }
}
            
#[cfg(test)]
#[path = "../../tests/orchestration/client_sender.rs"]
mod client_sender_tests;
