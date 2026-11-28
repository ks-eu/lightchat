use std::{
    collections::{HashMap, hash_map::Entry},
    future::Future,
    time::Instant,
};

use flpc::unit::{FlpcUnit, Ping, UserNotOnline};
use futures_util::poll;
use tokio::{sync::mpsc, time::timeout};

use super::super::{Broadcastable, ClientSender, InsertError, RemoveError, SingleSender};
use super::{
    SAMPLE_COUNT, SHORT_TIMEOUT, message, report_timings, stress_broadcast_over_tcp_for,
    time_broadcast_for, time_single_sender_for, user_slots,
};

pub(super) trait SenderBackend: Sized {
    const NAME: &str;

    fn new() -> Self;
    fn active_users(&self) -> usize;
    fn insert_user(&mut self, id: u16, tx: mpsc::Sender<FlpcUnit>) -> Result<(), InsertError>;
    fn remove_user(&mut self, id: u16) -> Result<(), RemoveError>;
    fn single_sender(
        &self,
        id: u16,
        unit: impl SingleSender,
    ) -> impl Future<Output = Option<Result<(), mpsc::error::SendError<FlpcUnit>>>>;
    fn try_broadcast(&self, unit: impl Broadcastable + Clone);
}

impl SenderBackend for ClientSender {
    const NAME: &str = "Vectors";

    fn new() -> Self {
        ClientSender::new()
    }

    fn active_users(&self) -> usize {
        self.online_users.len()
    }

    #[inline(always)]
    fn insert_user(&mut self, id: u16, tx: mpsc::Sender<FlpcUnit>) -> Result<(), InsertError> {
        ClientSender::insert_user(self, id, tx)
    }

    #[inline(always)]
    fn remove_user(&mut self, id: u16) -> Result<(), RemoveError> {
        ClientSender::remove_user(self, id)
    }

    #[inline(always)]
    fn single_sender(
        &self,
        id: u16,
        unit: impl SingleSender,
    ) -> impl Future<Output = Option<Result<(), mpsc::error::SendError<FlpcUnit>>>> {
        ClientSender::single_sender(self, id, unit)
    }

    #[inline(always)]
    fn try_broadcast(&self, unit: impl Broadcastable + Clone) {
        ClientSender::try_broadcast(self, unit);
    }
}

struct HashMapSender {
    writers: HashMap<u16, mpsc::Sender<FlpcUnit>>,
}

impl SenderBackend for HashMapSender {
    const NAME: &str = "HashMap";

    fn new() -> Self {
        Self {
            writers: HashMap::new(),
        }
    }

    fn active_users(&self) -> usize {
        self.writers.len()
    }

    fn insert_user(&mut self, id: u16, tx: mpsc::Sender<FlpcUnit>) -> Result<(), InsertError> {
        match self.writers.entry(id) {
            Entry::Vacant(slot) => {
                slot.insert(tx);
                Ok(())
            }
            Entry::Occupied(_) => Err(InsertError::Occupied),
        }
    }

    fn remove_user(&mut self, id: u16) -> Result<(), RemoveError> {
        self.writers
            .remove(&id)
            .map(drop)
            .ok_or(RemoveError::UserNotFound)
    }

    async fn single_sender(
        &self,
        id: u16,
        unit: impl SingleSender,
    ) -> Option<Result<(), mpsc::error::SendError<FlpcUnit>>> {
        Some(self.writers.get(&id)?.send(unit.into()).await)
    }

    fn try_broadcast(&self, unit: impl Broadcastable + Clone) {
        for tx in self.writers.values() {
            let _ = tx.try_send(unit.clone().into());
        }
    }
}

pub(super) fn insert_online_writer(
    sender: &mut impl SenderBackend,
    id: u16,
    capacity: usize,
) -> mpsc::Receiver<FlpcUnit> {
    let (tx, rx) = mpsc::channel(capacity);
    assert!(sender.insert_user(id, tx).is_ok(), "insert user {id}");
    rx
}

async fn check_routing_and_lifecycle<S: SenderBackend>() {
    let mut sender = S::new();
    sender.try_broadcast(message(0));
    assert!(sender.single_sender(0, Ping::new()).await.is_none());
    assert!(matches!(
        sender.remove_user(0),
        Err(RemoveError::UserNotFound)
    ));

    let mut first = insert_online_writer(&mut sender, 0, 1);
    let mut last = insert_online_writer(&mut sender, u16::MAX, 1);
    drop(insert_online_writer(&mut sender, 1, 1));
    let (duplicate, duplicate_rx) = mpsc::channel(1);
    assert!(matches!(
        sender.insert_user(0, duplicate),
        Err(InsertError::Occupied)
    ));
    assert!(duplicate_rx.is_closed());
    assert_eq!(sender.active_users(), 3);

    sender.single_sender(0, Ping::new()).await.unwrap().unwrap();
    assert_eq!(last.try_recv(), Err(mpsc::error::TryRecvError::Empty));
    let error = sender
        .single_sender(1, UserNotOnline::new())
        .await
        .unwrap()
        .unwrap_err();
    assert_eq!(error.0, UserNotOnline::new().into());

    sender.try_broadcast(message(1));
    assert_eq!(last.try_recv(), Ok(message(1).into()));
    assert_eq!(last.try_recv(), Err(mpsc::error::TryRecvError::Empty));

    {
        let pending = sender.single_sender(0, UserNotOnline::new());
        tokio::pin!(pending);
        assert!(poll!(pending.as_mut()).is_pending());
        assert_eq!(first.try_recv(), Ok(Ping::new().into()));
        timeout(SHORT_TIMEOUT, pending)
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        assert_eq!(first.try_recv(), Ok(UserNotOnline::new().into()));
    }

    assert!(sender.remove_user(0).is_ok());
    assert!(first.is_closed());
    assert!(matches!(
        sender.remove_user(0),
        Err(RemoveError::UserNotFound)
    ));
    assert!(sender.single_sender(0, Ping::new()).await.is_none());
    let mut replacement = insert_online_writer(&mut sender, 0, 1);
    sender.try_broadcast(message(2));
    assert_eq!(replacement.try_recv(), Ok(message(2).into()));
    assert_eq!(last.try_recv(), Ok(message(2).into()));
}

#[tokio::test]
async fn compare_routing_and_lifecycle() {
    check_routing_and_lifecycle::<ClientSender>().await;
    check_routing_and_lifecycle::<HashMapSender>().await;
}

async fn run_in_memory_workloads<S: SenderBackend>() {
    time_single_sender_for::<S>().await;
    time_broadcast_for::<S>();
    user_slots::time_insert_for::<S>();
    user_slots::time_remove_last_online_id_for::<S>(|_, _| {});
    user_slots::time_remove_all_in_reverse_order_for::<S>(|_, _| {});
}

#[tokio::test]
async fn compare_in_memory() {
    run_in_memory_workloads::<ClientSender>().await;
    run_in_memory_workloads::<HashMapSender>().await;
}

async fn time_failure_paths<S: SenderBackend>(check_tail: impl Fn(&S)) {
    let mut sender = S::new();
    let (writer, _receiver) = mpsc::channel(1);
    drop(insert_online_writer(&mut sender, 1, 1));
    for id in 2..u16::MAX {
        assert!(sender.insert_user(id, writer.clone()).is_ok());
    }

    let cases = [
        "single_sender missing ID",
        "single_sender closed receiver",
        "insert_user duplicate ID",
        "remove_user missing ID",
        "remove_user last inserted ID",
    ];
    let mut samples = cases.map(|_| Vec::with_capacity(SAMPLE_COUNT));
    for run in 0..=SAMPLE_COUNT {
        let last_receiver = insert_online_writer(&mut sender, u16::MAX, 1);

        let ping = Ping::new();
        let start = Instant::now();
        let missing_send = sender.single_sender(0, ping).await;
        let missing_send_elapsed = start.elapsed();
        assert!(missing_send.is_none());

        let ping = Ping::new();
        let start = Instant::now();
        let closed_send = sender.single_sender(1, ping).await;
        let closed_send_elapsed = start.elapsed();
        assert!(matches!(closed_send, Some(Err(error)) if error.0 == Ping::new().into()));

        let duplicate_writer = writer.clone();
        let start = Instant::now();
        let duplicate_insert = sender.insert_user(2, duplicate_writer);
        let duplicate_insert_elapsed = start.elapsed();
        assert!(matches!(duplicate_insert, Err(InsertError::Occupied)));

        let start = Instant::now();
        let missing_remove = sender.remove_user(0);
        let missing_remove_elapsed = start.elapsed();
        assert!(matches!(missing_remove, Err(RemoveError::UserNotFound)));

        check_tail(&sender);
        let start = Instant::now();
        let last_remove = sender.remove_user(u16::MAX);
        let last_remove_elapsed = start.elapsed();
        assert!(last_remove.is_ok());
        assert!(last_receiver.is_closed());

        if run > 0 {
            for (sample, elapsed) in samples.iter_mut().zip([
                missing_send_elapsed,
                closed_send_elapsed,
                duplicate_insert_elapsed,
                missing_remove_elapsed,
                last_remove_elapsed,
            ]) {
                sample.push(elapsed);
            }
        }
    }

    assert_eq!(sender.active_users(), usize::from(u16::MAX) - 1);
    for (case, sample) in cases.into_iter().zip(&mut samples) {
        report_timings(&format!("{} | {case}", S::NAME), sample);
    }
}

#[tokio::test]
async fn compare_failure_paths() {
    timeout(SHORT_TIMEOUT, async {
        time_failure_paths::<ClientSender>(|sender| {
            assert_eq!(sender.online_users.last(), Some(&u16::MAX));
        })
        .await;
        time_failure_paths::<HashMapSender>(|_| {}).await;
    })
    .await
    .expect("failure-path timing deadline exceeded");
}

#[tokio::test(flavor = "multi_thread")]
async fn compare_tcp_stress() {
    if std::env::var("LIGHTCHAT_CLIENT_SENDER_STRESS").as_deref() != Ok("1") {
        println!("Set LIGHTCHAT_CLIENT_SENDER_STRESS=1 to compare TCP workloads");
        return;
    }

    stress_broadcast_over_tcp_for::<ClientSender>().await;
    stress_broadcast_over_tcp_for::<HashMapSender>().await;
}
