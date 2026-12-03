//! An outbound message that outlives its TTL is removed, reported to the
//! caller, and the peer is told to move past it.
//!
//! Nothing used to expire, so a peer that never returned grew its queue for
//! ever. Expiring alone is not enough: delivery is strictly ordered, so a
//! receiver that was never told would hold every later message behind the
//! hole for good. This walks the whole story: one message delivered, two
//! expire while the peer is away, and the next one after it returns arrives.

use async_trait::async_trait;
use intersession_layer_messaging::testing::{
    test_queues, InMemoryBackend, InMemoryNetwork, TestMessage,
};
use intersession_layer_messaging::{
    Backend, Expired, IlmOptions, InboundFrame, MessageMetadata, NetworkError, OutboundFrame,
    QueueLimits, Queues, UnderlyingSessionTransport, ILM,
};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::Duration;

const ALICE: usize = 1;
const BOB: usize = 2;
const TTL: Duration = Duration::from_millis(1500);
const HOUR: Duration = Duration::from_secs(3600);

/// Alice's view of the network, in which Bob can be made to vanish.
#[derive(Clone)]
struct Switchable {
    inner: InMemoryNetwork<TestMessage>,
    bob_away: Arc<AtomicBool>,
}

#[async_trait]
impl UnderlyingSessionTransport for Switchable {
    type Message = TestMessage;

    async fn next_message(&self) -> Option<InboundFrame<TestMessage>> {
        self.inner.next_message().await
    }

    async fn send_message(
        &self,
        frame: OutboundFrame<TestMessage>,
    ) -> Result<(), NetworkError<OutboundFrame<TestMessage>>> {
        if self.bob_away.load(Ordering::SeqCst) {
            return Err(NetworkError::ConnectionError("Bob is away".into()));
        }
        self.inner.send_message(frame).await
    }

    async fn connected_peers(&self) -> Vec<usize> {
        let away = self.bob_away.load(Ordering::SeqCst);
        let peers = self.inner.connected_peers().await;
        peers.into_iter().filter(|p| !(away && *p == BOB)).collect()
    }

    fn local_id(&self) -> usize {
        self.inner.local_id()
    }
}

async fn recv<T>(
    rx: &mut citadel_io::tokio::sync::mpsc::UnboundedReceiver<T>,
    within: Duration,
) -> Option<T> {
    citadel_io::tokio::time::timeout(within, rx.recv())
        .await
        .ok()
        .flatten()
}

#[citadel_io::tokio::test]
async fn expired_messages_are_reported_and_the_receiver_moves_past_them() {
    let network = InMemoryNetwork::<TestMessage>::new();
    let wire = Switchable {
        inner: network.add_peer(ALICE).await,
        bob_away: Arc::new(AtomicBool::new(false)),
    };
    let bob_net = network.add_peer(BOB).await;

    let (report, mut expired) =
        citadel_io::tokio::sync::mpsc::unbounded_channel::<Expired<TestMessage>>();
    let alice_backend = InMemoryBackend::<TestMessage>::new();
    let (alice_tx, _alice_rx) = citadel_io::tokio::sync::mpsc::unbounded_channel();
    let alice = ILM::new(
        alice_backend.clone(),
        alice_tx,
        wire.clone(),
        IlmOptions::LEGACY,
        Queues {
            limits: QueueLimits::new(1024, 4096, TTL, HOUR).expect("limits"),
            on_expired: Arc::new(report),
        },
    )
    .await
    .expect("alice");
    let (bob_tx, mut bob_rx) = citadel_io::tokio::sync::mpsc::unbounded_channel();
    let _bob = ILM::new(
        InMemoryBackend::<TestMessage>::new(),
        bob_tx,
        bob_net,
        IlmOptions::LEGACY,
        test_queues(),
    )
    .await
    .expect("bob");

    // 0 is delivered and acknowledged: Bob now has a frontier for Alice.
    alice.send_to(BOB, b"0".to_vec()).await.expect("send 0");
    let first = recv(&mut bob_rx, Duration::from_secs(5))
        .await
        .expect("0 arrives");
    assert_eq!(first.message_id(), 0);
    for _ in 0..100 {
        if alice_backend
            .get_pending_outbound()
            .await
            .expect("read")
            .is_empty()
        {
            break;
        }
        citadel_io::tokio::time::sleep(Duration::from_millis(50)).await;
    }

    // Bob goes away; 1 and 2 outlive their TTL.
    wire.bob_away.store(true, Ordering::SeqCst);
    alice.send_to(BOB, b"1".to_vec()).await.expect("send 1");
    alice.send_to(BOB, b"2".to_vec()).await.expect("send 2");
    let mut reported = Vec::new();
    while reported.len() < 2 {
        match recv(&mut expired, Duration::from_secs(5)).await {
            Some(e) => reported.push(e.message.message_id()),
            None => break,
        }
    }
    assert_eq!(
        reported,
        vec![1, 2],
        "each expiry must be reported, in id order"
    );
    assert!(
        alice_backend
            .get_pending_outbound()
            .await
            .expect("read")
            .is_empty(),
        "expired messages must leave the queue"
    );

    // Bob returns, and the next message must not wait behind 1 and 2.
    wire.bob_away.store(false, Ordering::SeqCst);
    alice.send_to(BOB, b"3".to_vec()).await.expect("send 3");
    let next = recv(&mut bob_rx, Duration::from_secs(15)).await;
    assert_eq!(
        next.map(|m| m.message_id()),
        Some(3),
        "the receiver never learnt that 1 and 2 expired, and holds 3 behind them"
    );
}
