//! contains the sender part of the main orchestrator. Recieves flpcunits, sends them to where they
//! need to go.


use tokio::sync::{
    mpsc,
};

use flpc::unit::{
    FlpcUnit,
    ServerMessage,
    UserJoined,
    UserLeft,
    UserRegistered,
    UserRemoved,
    ChangedUsername,
    Ping,
    UserNotOnline,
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
}

impl ClientSender {
    pub fn new() -> Self {
        Self {
            writers: vec![None; usize::from(u16::MAX) + 1],
            online_users: Vec::new(),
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
}
            
#[cfg(test)]
#[path = "../../tests/orchestration/client_sender.rs"]
mod client_sender_tests;
