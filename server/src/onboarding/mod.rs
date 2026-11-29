//! module handles onboarding, which is the process that sits between a client being verified to
//! log in and actually joining the server. This is particularly important for this protocol, as
//! users are identified by a unique 2 byte id.
//!
//! when someone joins for the first time, they need to receive a list of the registered users
//! on the server.
//!
//! every time they login, they need to be sent a list of all the users logged in to the server at
//! that time.
//!
//! we store the time that a user last left, so that we can compare it to the time they joined so
//! that they can get an up to date list of any changes during that time (user registration and
//! user removes). this means that we need to add a table that tracks these events.
//!
//! this means that client apps are able to correctly render received messages with the username
//! of the sender.
//!
use tokio::sync::{mpsc};
use flpc::unit::{
    FlpcUnit,
    UserRegistered,
    UserRemoved,
    UserJoined,
    UserLeft,
};

use crate::database::events::EventRequest;

pub enum OnboardingEnum {
    OnboardingRequest(OnboardingRequest),
    UserRegistered(UserRegistered),
    UserRemoved(UserRemoved),
    UserJoined(UserJoined),
    UserLeft(UserLeft),
}

pub struct OnboardingRequest {
    timestamp: u64,
    sync_tx: mpsc::Sender<FlpcUnit>,
}

impl OnboardingRequest {
    fn new(timestamp: u64, sync_tx: mpsc::Sender<FlpcUnit>) -> Self {
        Self {
            timestamp,
            sync_tx,
        }
    }
    
    fn timestamp(&self) -> u64 {
        self.timestamp
    }

    async fn send(&self, unit: FlpcUnit) -> Result<(), mpsc::error::SendError<FlpcUnit>> {
        self.sync_tx.send(unit).await
    }

    async fn send_stream(
        &self,
        stream: Vec<FlpcUnit>,
    ) -> Result<(), mpsc::error::SendError<FlpcUnit>> {
        for unit in stream {
            self.send(unit).await?
        }
        Ok(())
    }
}
 
pub struct Onboarder {
    online_users: Vec<u16>,
    usernames: Vec<Option<String>>,
    registered_users: Vec<u16>,
    events_tx: mpsc::Sender<EventRequest>,
    rx: mpsc::Receiver<OnboardingEnum>,
}


