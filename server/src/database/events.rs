use tokio::sync::oneshot;
use flpc::unit::FlpcUnit;

pub enum EventRequest {
    EventsBetween(u64, u64, oneshot::Sender<Vec<FlpcUnit>>),
}



