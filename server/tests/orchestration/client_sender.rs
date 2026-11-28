use std::{
    sync::Arc,
    time::{Duration, Instant},
};

use flpc::{
    tokio::FlpcCodec,
    unit::{FlpcUnit, Ping, ServerMessage, UserNotOnline},
};
use futures_util::{SinkExt, StreamExt, poll};
use tokio::{
    net::{TcpListener, TcpStream},
    sync::{Semaphore, mpsc},
    task::JoinSet,
    time::{sleep_until, timeout},
};
use tokio_util::codec::{FramedRead, FramedWrite};

use super::ClientSender;

#[path = "client_sender_comparison.rs"]
mod comparison;
use comparison::{SenderBackend, insert_online_writer};

const MAX_USERS: usize = u16::MAX as usize;
const PAYLOAD: &str = "ClientSender loopback payload";
const SAMPLE_COUNT: usize = 20;
const SHORT_TIMEOUT: Duration = Duration::from_secs(5);

fn add_writer(sender: &mut ClientSender, id: u16, capacity: usize) -> mpsc::Receiver<FlpcUnit> {
    let (writer_tx, writer_rx) = mpsc::channel(capacity);
    assert!(sender.writers[usize::from(id)].replace(writer_tx).is_none());
    writer_rx
}

fn message(sequence: u64) -> ServerMessage {
    ServerMessage::new(7, sequence, PAYLOAD.into())
}

#[tokio::test]
async fn single_sender_targets_only_the_requested_writer() {
    let mut sender = ClientSender::new();
    assert!(sender.single_sender(u16::MAX, Ping::new()).await.is_none());
    let mut first = add_writer(&mut sender, 0, 1);
    let mut last = add_writer(&mut sender, u16::MAX, 1);

    sender.single_sender(0, Ping::new()).await.unwrap().unwrap();
    assert_eq!(first.try_recv(), Ok(Ping::new().into()));
    assert_eq!(last.try_recv(), Err(mpsc::error::TryRecvError::Empty));

    sender
        .single_sender(u16::MAX, UserNotOnline::new())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(last.try_recv(), Ok(UserNotOnline::new().into()));
    assert_eq!(first.try_recv(), Err(mpsc::error::TryRecvError::Empty));
}

#[tokio::test]
async fn single_sender_returns_the_unit_when_the_writer_is_closed() {
    let mut sender = ClientSender::new();
    drop(add_writer(&mut sender, 1, 1));

    let error = sender
        .single_sender(1, UserNotOnline::new())
        .await
        .expect("the writer slot is occupied")
        .expect_err("the receiver is closed");
    assert_eq!(error.0, UserNotOnline::new().into());
}

#[tokio::test]
async fn single_sender_waits_for_queue_capacity() {
    let mut sender = ClientSender::new();
    let mut receiver = add_writer(&mut sender, 1, 1);
    sender.single_sender(1, Ping::new()).await.unwrap().unwrap();

    let pending = sender.single_sender(1, UserNotOnline::new());
    tokio::pin!(pending);
    assert!(poll!(pending.as_mut()).is_pending());
    assert_eq!(receiver.try_recv(), Ok(Ping::new().into()));
    timeout(SHORT_TIMEOUT, pending)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert_eq!(receiver.try_recv(), Ok(UserNotOnline::new().into()));
}

#[test]
fn broadcast_handles_an_empty_online_list() {
    let mut sender = ClientSender::new();
    let mut offline = add_writer(&mut sender, 1, 1);

    sender.try_broadcast(message(1));

    assert_eq!(offline.try_recv(), Err(mpsc::error::TryRecvError::Empty));
}

#[test]
fn broadcast_skips_unavailable_writers_and_keeps_sending() {
    let mut sender = ClientSender::new();
    let mut full = add_writer(&mut sender, 1, 1);
    sender.writers[1]
        .as_ref()
        .unwrap()
        .try_send(Ping::new().into())
        .unwrap();
    drop(add_writer(&mut sender, 2, 1));
    let mut offline = add_writer(&mut sender, 4, 1);
    let mut ready = add_writer(&mut sender, 5, 1);
    let mut last = add_writer(&mut sender, u16::MAX, 1);
    sender.online_users.extend([1, 2, 3, 5, u16::MAX]);

    sender.try_broadcast(message(1));

    for receiver in [&mut ready, &mut last] {
        assert_eq!(receiver.try_recv(), Ok(message(1).into()));
        assert_eq!(receiver.try_recv(), Err(mpsc::error::TryRecvError::Empty));
    }
    assert_eq!(full.try_recv(), Ok(Ping::new().into()));
    assert_eq!(full.try_recv(), Err(mpsc::error::TryRecvError::Empty));
    assert_eq!(offline.try_recv(), Err(mpsc::error::TryRecvError::Empty));

    sender.try_broadcast(message(2));
    assert_eq!(full.try_recv(), Ok(message(2).into()));
}

fn report_timings(label: &str, samples: &mut [Duration]) {
    assert!(!samples.is_empty(), "no timing samples for {label}");
    samples.sort_unstable();
    let median = (samples[(samples.len() - 1) / 2] + samples[samples.len() / 2]) / 2;
    println!(
        "{label} | {} samples | min {:?} | median {median:?} | max {:?}",
        samples.len(),
        samples[0],
        samples[samples.len() - 1],
    );
}

#[tokio::test]
async fn time_single_sender() {
    time_single_sender_for::<ClientSender>().await;
}

async fn time_single_sender_for<S: SenderBackend>() {
    let mut sender = S::new();
    let mut receiver = insert_online_writer(&mut sender, u16::MAX, 1);
    let mut samples = Vec::with_capacity(SAMPLE_COUNT);

    timeout(SHORT_TIMEOUT, async {
        for run in 0..=SAMPLE_COUNT {
            let unit = Ping::new();
            let start = Instant::now();
            let result = sender.single_sender(u16::MAX, unit).await;
            let elapsed = start.elapsed();

            result.unwrap().unwrap();
            assert_eq!(receiver.try_recv(), Ok(Ping::new().into()));
            if run > 0 {
                samples.push(elapsed);
            }
        }
    })
    .await
    .expect("single sender timing deadline exceeded");

    report_timings(&format!("{} | single_sender", S::NAME), &mut samples);
}

#[test]
fn time_broadcast() {
    time_broadcast_for::<ClientSender>();
}

fn time_broadcast_for<S: SenderBackend>() {
    for users in [10, 1_000, 10_000, MAX_USERS] {
        let mut sender = S::new();
        let mut receivers = (1..=users as u16)
            .map(|id| insert_online_writer(&mut sender, id, 1))
            .collect::<Vec<_>>();
        let mut samples = Vec::with_capacity(SAMPLE_COUNT);

        for run in 0..=SAMPLE_COUNT {
            let unit = message(run as u64);
            let expected = FlpcUnit::from(unit.clone());
            let start = Instant::now();
            sender.try_broadcast(unit);
            let elapsed = start.elapsed();

            for receiver in &mut receivers {
                assert_eq!(receiver.try_recv().as_ref(), Ok(&expected));
            }
            if run > 0 {
                samples.push(elapsed);
            }
        }

        report_timings(
            &format!("{} | try_broadcast to {users} users", S::NAME),
            &mut samples,
        );
    }
}

const STRESS_PERIODS_MS: [u64; 4] = [1_000, 200, 2_000, 5_000];
const PHASE_MS: u64 = 10_000;
const STRESS_TIMEOUT: Duration = Duration::from_secs(120);
type Sequences = [u64; STRESS_PERIODS_MS.len() + 1];

fn record_frame(seen: &mut Sequences, unit: &FlpcUnit) -> u64 {
    let FlpcUnit::ServerMessage(message) = unit else {
        panic!("expected ServerMessage, received {unit:?}");
    };
    assert_eq!(*message.id(), 7);
    assert_eq!(message.message(), PAYLOAD);

    // The quotient identifies the phase and the remainder identifies its broadcast slot.
    let sequence = *message.timestamp();
    let phase = usize::try_from(sequence / u64::from(u64::BITS)).unwrap();
    let bit = 1 << (sequence % u64::from(u64::BITS));
    assert_eq!(seen[phase] & bit, 0, "duplicate frame {sequence}");
    seen[phase] |= bit;
    sequence
}

async fn tcp_writer_pair(
    writer: TcpStream,
    peer: TcpStream,
    mut receiver: mpsc::Receiver<FlpcUnit>,
    probe: Arc<Semaphore>,
) -> Sequences {
    let write = async move {
        let mut framed = FramedWrite::with_capacity(writer, FlpcCodec, 64);
        let mut accepted = Sequences::default();
        while let Some(unit) = receiver.recv().await {
            record_frame(&mut accepted, &unit);
            framed.send(unit).await.expect("write FLPC frame");
        }
        accepted
    };
    let read = async move {
        let mut framed = FramedRead::with_capacity(peer, FlpcCodec, 64);
        let mut received = Sequences::default();
        let mut previous = None;
        while let Some(unit) = framed.next().await {
            let sequence = record_frame(&mut received, &unit.expect("decode FLPC frame"));
            assert!(previous.is_none_or(|previous| previous < sequence));
            previous = Some(sequence);
            if sequence == 0 {
                probe.add_permits(1);
            }
        }
        received
    };

    let (accepted, received) = tokio::join!(write, read);
    assert_eq!(received, accepted, "frames lost after dequeue");
    received
}

#[tokio::test(flavor = "multi_thread")]
async fn stress_broadcast_over_tcp_at_max_users() {
    if std::env::var("LIGHTCHAT_CLIENT_SENDER_STRESS").as_deref() != Ok("1") {
        println!("Set LIGHTCHAT_CLIENT_SENDER_STRESS=1 to run the 65,535-user TCP test");
        return;
    }

    stress_broadcast_over_tcp_for::<ClientSender>().await;
}

async fn stress_broadcast_over_tcp_for<S: SenderBackend>() {
    let mut listeners = Vec::new();
    for _ in 0..4 {
        let listener = TcpListener::bind(("127.0.0.1", 0)).await.unwrap();
        listeners.push((listener.local_addr().unwrap(), listener));
    }
    let mut sender = S::new();
    let mut writers = JoinSet::new();
    let probe = Arc::new(Semaphore::new(0));
    timeout(STRESS_TIMEOUT, async {
        for id in 1..=u16::MAX {
            let (address, listener) = &listeners[(usize::from(id) - 1) % listeners.len()];
            let (peer, (writer, _)) =
                tokio::try_join!(TcpStream::connect(address), listener.accept()).unwrap_or_else(
                    |error| panic!("open loopback TCP connection for user {id}: {error}"),
                );
            writer.set_nodelay(true).unwrap();
            let receiver = insert_online_writer(&mut sender, id, 8);
            writers.spawn(tcp_writer_pair(writer, peer, receiver, Arc::clone(&probe)));
        }
    })
    .await
    .expect("TCP setup deadline exceeded");
    let probe_start = Instant::now();
    sender.try_broadcast(message(0));
    timeout(STRESS_TIMEOUT, probe.acquire_many(u32::from(u16::MAX)))
        .await
        .expect("TCP probe did not reach every peer")
        .unwrap()
        .forget();
    println!(
        "{} | TCP probe reached {MAX_USERS} peers in {:?}",
        S::NAME,
        probe_start.elapsed()
    );

    let mut attempted = Sequences::default();
    attempted[0] = 1;
    let mut timings = STRESS_PERIODS_MS.map(|_| Vec::new());
    for (index, period_ms) in STRESS_PERIODS_MS.into_iter().enumerate() {
        let start = Instant::now();
        let period = Duration::from_millis(period_ms);
        let phase = index + 1;
        for slot in 0..PHASE_MS / period_ms {
            let scheduled = start + Duration::from_millis(slot * period_ms);
            sleep_until(scheduled.into()).await;
            if Instant::now() >= scheduled + period {
                continue;
            }

            let unit = message(phase as u64 * u64::from(u64::BITS) + slot);
            let dispatch = Instant::now();
            sender.try_broadcast(unit);
            timings[index].push(dispatch.elapsed());
            attempted[phase] |= 1 << slot;
        }
        sleep_until((start + Duration::from_millis(PHASE_MS)).into()).await;
    }

    drop(sender);
    let received = timeout(STRESS_TIMEOUT, async {
        let mut received = [0; STRESS_PERIODS_MS.len() + 1];
        while let Some(result) = writers.join_next().await {
            for (phase, frames) in result
                .expect("TCP writer pair failed")
                .into_iter()
                .enumerate()
            {
                assert_eq!(
                    frames & !attempted[phase],
                    0,
                    "unexpected frame in phase {phase}"
                );
                received[phase] += frames.count_ones() as usize;
            }
        }
        received
    })
    .await
    .expect("TCP drain deadline exceeded");
    assert_eq!(received[0], MAX_USERS);

    for (index, period_ms) in STRESS_PERIODS_MS.into_iter().enumerate() {
        let broadcasts = timings[index].len();
        let skipped = (PHASE_MS / period_ms) as usize - broadcasts;
        let offered = broadcasts * MAX_USERS;
        let delivered = received[index + 1];
        let dropped = offered - delivered;
        let frames_per_second = delivered as f64 / Duration::from_millis(PHASE_MS).as_secs_f64();
        report_timings(
            &format!(
                "{} | TCP broadcast every {period_ms} ms | {broadcasts} attempted | {skipped} missed ticks | {offered} offered | {delivered} received | {dropped} channel drops | {frames_per_second:.1} frames/s",
                S::NAME,
            ),
            &mut timings[index],
        );
    }
}

mod user_slots {
    use super::super::{InsertError, RemoveError};
    use super::{
        ClientSender, FlpcUnit, Ping, SAMPLE_COUNT, SenderBackend, insert_online_writer, message,
        mpsc, report_timings,
    };
    use std::time::Instant;

    fn insert_writer(sender: &mut ClientSender, id: u16) -> mpsc::Receiver<FlpcUnit> {
        let (tx, rx) = mpsc::channel(1);
        assert!(sender.insert_user(id, tx).is_ok(), "insert user {id}");
        rx
    }

    #[tokio::test]
    async fn insert_routes_to_both_writer_slot_boundaries() {
        let mut sender = ClientSender::new();
        let mut first = insert_writer(&mut sender, 0);
        let mut last = insert_writer(&mut sender, u16::MAX);
        assert_eq!(sender.online_users, [0, u16::MAX]);

        sender
            .single_sender(u16::MAX, Ping::new())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(last.try_recv(), Ok(Ping::new().into()));
        assert_eq!(first.try_recv(), Err(mpsc::error::TryRecvError::Empty));

        sender.try_broadcast(message(1));
        assert_eq!(first.try_recv(), Ok(message(1).into()));
        assert_eq!(last.try_recv(), Ok(message(1).into()));
    }

    #[test]
    fn insert_rejects_a_duplicate_and_preserves_the_original_writer() {
        let mut sender = ClientSender::new();
        let mut original = insert_writer(&mut sender, 1);
        let (duplicate_tx, duplicate_rx) = mpsc::channel(1);

        assert!(matches!(
            sender.insert_user(1, duplicate_tx),
            Err(InsertError::Occupied)
        ));
        assert_eq!(sender.online_users, [1]);
        assert!(duplicate_rx.is_closed());

        sender.try_broadcast(message(1));
        assert_eq!(original.try_recv(), Ok(message(1).into()));
    }

    #[test]
    fn insert_and_remove_reject_ids_outside_the_writer_table() {
        let mut sender = ClientSender::new();
        sender.writers.truncate(1);
        let mut existing = insert_writer(&mut sender, 0);
        let (tx, rx) = mpsc::channel(1);

        assert!(matches!(
            sender.insert_user(1, tx),
            Err(InsertError::InvalidId)
        ));
        assert!(matches!(sender.remove_user(1), Err(RemoveError::InvalidId)));
        assert_eq!(sender.online_users, [0]);
        assert!(rx.is_closed());

        sender.try_broadcast(message(1));
        assert_eq!(existing.try_recv(), Ok(message(1).into()));
    }

    #[test]
    fn remove_clears_both_entries_and_allows_reinsert() {
        let mut sender = ClientSender::new();
        assert!(matches!(
            sender.remove_user(2),
            Err(RemoveError::UserNotFound)
        ));
        let mut first = insert_writer(&mut sender, 1);
        let removed = insert_writer(&mut sender, 2);
        let mut last = insert_writer(&mut sender, 3);

        assert!(sender.remove_user(2).is_ok());
        assert!(sender.writers[2].is_none());
        assert_eq!(sender.online_users, [1, 3]);
        assert!(removed.is_closed());
        assert!(matches!(
            sender.remove_user(2),
            Err(RemoveError::UserNotFound)
        ));

        let mut replacement = insert_writer(&mut sender, 2);
        assert_eq!(sender.online_users, [1, 3, 2]);
        sender.try_broadcast(message(1));
        for receiver in [&mut first, &mut last, &mut replacement] {
            assert_eq!(receiver.try_recv(), Ok(message(1).into()));
        }
    }

    #[test]
    fn remove_clears_a_writer_missing_from_the_online_list() {
        let mut sender = ClientSender::new();
        let receiver = super::add_writer(&mut sender, 1, 1);

        assert!(matches!(
            sender.remove_user(1),
            Err(RemoveError::AlreadyRemoved)
        ));
        assert!(sender.writers[1].is_none());
        assert!(sender.online_users.is_empty());
        assert!(receiver.is_closed());
    }

    #[test]
    fn time_insert() {
        time_insert_for::<ClientSender>();
    }

    pub(super) fn time_insert_for<S: SenderBackend>() {
        let mut sender = S::new();
        let mut samples = Vec::with_capacity(SAMPLE_COUNT);
        for run in 0..=SAMPLE_COUNT {
            let (tx, rx) = mpsc::channel(1);
            let start = Instant::now();
            let result = sender.insert_user(u16::MAX, tx);
            let elapsed = start.elapsed();

            assert!(result.is_ok());
            assert_eq!(sender.active_users(), 1);
            assert!(!rx.is_closed());
            assert!(sender.remove_user(u16::MAX).is_ok());
            if run > 0 {
                samples.push(elapsed);
            }
        }

        report_timings(
            &format!("{} | insert_user with spare capacity", S::NAME),
            &mut samples,
        );
    }

    #[test]
    fn time_remove_last_online_id() {
        time_remove_last_online_id_for::<ClientSender>(assert_last_online_id);
    }

    pub(super) fn time_remove_last_online_id_for<S: SenderBackend>(check_target: impl Fn(&S, u16)) {
        for (first, last) in [
            (1, 1),
            (1, 10),
            (1, 1_000),
            (1, 10_000),
            (1, u16::MAX),
            (0, u16::MAX),
        ] {
            let users = usize::from(last) - usize::from(first) + 1;
            let mut sender = S::new();
            let (tx, _rx) = mpsc::channel(1);
            for id in first..last {
                assert!(sender.insert_user(id, tx.clone()).is_ok());
            }
            let mut samples = Vec::with_capacity(SAMPLE_COUNT);

            for run in 0..=SAMPLE_COUNT {
                let target = insert_online_writer(&mut sender, last, 1);
                check_target(&sender, last);
                let start = Instant::now();
                let result = sender.remove_user(last);
                let elapsed = start.elapsed();

                assert!(result.is_ok());
                assert_eq!(sender.active_users(), users - 1);
                assert!(target.is_closed());
                if run > 0 {
                    samples.push(elapsed);
                }
            }

            report_timings(
                &format!("{} | remove_user last inserted of {users} entries", S::NAME),
                &mut samples,
            );
        }
    }

    #[test]
    fn time_remove_all_in_reverse_order() {
        time_remove_all_in_reverse_order_for::<ClientSender>(assert_last_online_id);
    }

    fn assert_last_online_id(sender: &ClientSender, id: u16) {
        assert_eq!(sender.online_users.last(), Some(&id));
    }

    pub(super) fn time_remove_all_in_reverse_order_for<S: SenderBackend>(
        check_target: impl Fn(&S, u16),
    ) {
        let mut sender = S::new();
        let receivers = (0..=u16::MAX)
            .map(|id| insert_online_writer(&mut sender, id, 1))
            .collect::<Vec<_>>();

        let start = Instant::now();
        for id in (0..=u16::MAX).rev() {
            check_target(&sender, id);
            assert!(sender.remove_user(id).is_ok(), "remove user {id}");
        }
        let elapsed = start.elapsed();

        assert_eq!(sender.active_users(), 0);
        assert!(receivers.iter().all(mpsc::Receiver::is_closed));

        let users = u32::from(u16::MAX) + 1;
        println!(
            "{} | remove_user reverse drain | {users} removals | total {elapsed:?} | mean {:?} per removal",
            S::NAME,
            elapsed / users,
        );
    }
}
