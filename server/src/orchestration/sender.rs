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
    ServerChangedUsername,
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
impl SingleSender for ServerMessageFail {}
impl SingleSender for ServerChangedUsername {}

pub enum SenderRequest {
    // message types
    ServerMessage(ServerMessage),
    ServerPrivateMessage(ServerPrivateMessage),

    // changes state
    UserJoined(UserJoined, mpsc::Sender<FlpcUnit>),
    UserLeft(UserLeft),

    // implements broadcast
    UserRegistered(UserRegistered),
    UserRemoved(UserRemoved),
    ChangedUsername(ChangedUsername),

    // implements single sender
    Ping(Ping, u16),
    ServerMessageFail(ServerMessageFail, u16),
    ServerChangedUsername(ServerChangedUsername, u16),
}

pub async fn run_main_sender(
    messages_tx: mpsc::Sender<MessageRequest>,
    mut sender_rx: mpsc::Receiver<SenderRequest>,
) {
    let mut main_sender = ClientSender::new();
    while let Some(unit) = sender_rx.recv().await {
        let current_tx = messages_tx.clone();
        match unit {
            // message sending
            SenderRequest::ServerMessage(unit) => {
                main_sender.try_broadcast(&unit);
                send_to_messages(current_tx, unit);
            }
            SenderRequest::ServerPrivateMessage(unit) => {
                if let Ok(()) =  main_sender.send_private_message(&unit).await {
                    send_to_messages(current_tx, unit);
                }
            }

            // this might need some explicit error management here
            SenderRequest::UserJoined(unit, tx) => {
                if let Ok(()) = main_sender.insert_user(*unit.id(), tx) {
                    main_sender.try_broadcast(&unit);
                }
            }
            SenderRequest::UserLeft(unit) => {
                if let Ok(()) = main_sender.remove_user(*unit.id()) {
                    main_sender.try_broadcast(&unit);
                }
            }

            // simple broadcasts
            SenderRequest::UserRegistered(unit) => {
                main_sender.try_broadcast(&unit)
            }
            SenderRequest::UserRemoved(unit) => {
                main_sender.try_broadcast(&unit)
            }
            SenderRequest::ChangedUsername(unit) => {
                main_sender.try_broadcast(&unit)
            }

            // simple single sends
            SenderRequest::Ping(unit, id) => {
                let _ = main_sender.single_sender(id, unit).await;
            }
            SenderRequest::ServerMessageFail(unit, id) => {
                let _ = main_sender.single_sender(id, unit).await;
            }
            SenderRequest::ServerChangedUsername(unit, id) => {
                let _ = main_sender.single_sender(id, unit).await;
            }
        }
    }
}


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
        unit: &T,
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
        unit: &ServerPrivateMessage,
    ) -> Result<(), ()> {
        match self.writers.get(*unit.target() as usize) {
            Some(Some(tx)) => {
                if tx.send(unit.clone().into()).await.is_err() {
                    let _ = self.single_sender(
                        *unit.id(),
                        ServerMessageFail::new(0)
                    ).await;
                    return Err(())
                }
            }
            _ => {
                let _ = self.single_sender(*unit.id(), UserNotOnline::new()).await;
                return Err(())
            }
        };

        if let Some(Some(tx)) = self.writers.get(*unit.id() as usize) {
            let _ = tx.send(unit.clone().into()).await;
        };

        Ok(())
    } 
}

pub async fn send_to_messages(
    messages_tx: mpsc::Sender<MessageRequest>,
    unit: impl Into<MessageRequest>,
) {
    let _ = messages_tx.send(unit.into()).await;
}





            
#[cfg(test)]
#[path = "../../tests/orchestration/client_sender.rs"]
mod client_sender_tests;
