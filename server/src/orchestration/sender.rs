use tokio::sync::mpsc;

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

trait Broadcastable: Into<FlpcUnit> {}

impl Broadcastable for ServerMessage {}
impl Broadcastable for UserJoined {}
impl Broadcastable for UserLeft {}
impl Broadcastable for UserRegistered {}
impl Broadcastable for UserRemoved {}
impl Broadcastable for ChangedUsername {}

trait SingleSender: Into<FlpcUnit> {}

impl SingleSender for Ping {}
impl SingleSender for UserNotOnline {}

fn broadcast(
    unit: impl Broadcastable,
) {
}

fn single_sender(
    unit: impl SingleSender,
    id: u16,
) {
}
