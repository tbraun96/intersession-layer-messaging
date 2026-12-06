//! A message queued for a device of an account that is no longer linked goes
//! to a linked device of the same account, in order and once.
//!
//! Each device has its own numbering, so a peer id names the device
//! (a_second_device_of_a_peer_is_not_a_duplicate). That stranded a queued
//! message: it waited for the one device it was numbered for while the account
//! was reachable through another. Delivery targets the account
//! (`MessageMetadata::same_account`); which linked device takes it is a routing
//! choice.

use intersession_layer_messaging::testing::{test_queues, InMemoryBackend, InMemoryNetwork};
use intersession_layer_messaging::{Backend, IlmOptions, MessageMetadata, ILM};
use serde::{Deserialize, Serialize};
use std::fmt;
use std::time::Duration;

const ALICE: Address = Address { cid: 1, device: 0 };
const BOB_PHONE: Address = Address { cid: 2, device: 0 };
const BOB_LAPTOP: Address = Address { cid: 2, device: 1 };
const CAROL: Address = Address { cid: 3, device: 0 };

#[derive(
    Copy, Clone, Debug, Default, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize,
)]
struct Address {
    cid: u64,
    device: u8,
}

impl fmt::Display for Address {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}/{}", self.cid, self.device)
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
struct Message {
    source: Address,
    destination: Address,
    id: u64,
    contents: Vec<u8>,
}

impl MessageMetadata for Message {
    type PeerId = Address;
    type MessageId = u64;
    type Contents = Vec<u8>;

    fn same_account(a: &Address, b: &Address) -> bool {
        a.cid == b.cid
    }

    fn source_id(&self) -> Address {
        self.source
    }

    fn destination_id(&self) -> Address {
        self.destination
    }

    fn message_id(&self) -> u64 {
        self.id
    }

    fn contents(&self) -> &Vec<u8> {
        &self.contents
    }

    fn construct_from_parts(
        source: Address,
        destination: Address,
        id: u64,
        contents: impl Into<Vec<u8>>,
    ) -> Self {
        Self {
            source,
            destination,
            id,
            contents: contents.into(),
        }
    }

    /// Zero: one process, stores lost together.
    fn initial_message_id() -> u64 {
        0
    }
}

type Inbox = citadel_io::tokio::sync::mpsc::UnboundedReceiver<Message>;

async fn drain(inbox: &mut Inbox, within: Duration) -> Vec<u8> {
    let mut got = Vec::new();
    while let Ok(Some(m)) = citadel_io::tokio::time::timeout(within, inbox.recv()).await {
        got.extend_from_slice(m.contents());
    }
    got
}

/// Alice queues three messages for `to`, which is not linked, while Bob's
/// laptop is. What the laptop's application receives, and whether Alice's
/// queue emptied.
async fn the_laptop_receives(to: Address) -> (Vec<u8>, bool) {
    let network = InMemoryNetwork::<Message>::new();
    let store = InMemoryBackend::<Message>::new();
    let (sink, _) = citadel_io::tokio::sync::mpsc::unbounded_channel();
    let alice = ILM::new(
        store.clone(),
        sink,
        network.add_peer(ALICE).await,
        IlmOptions::LEGACY,
        test_queues(),
    )
    .await
    .expect("alice");
    for byte in [10u8, 11, 12] {
        alice.send_to(to, vec![byte]).await.expect("queued");
    }
    let (to_laptop, mut laptop_app) = citadel_io::tokio::sync::mpsc::unbounded_channel();
    let _laptop = ILM::new(
        InMemoryBackend::new(),
        to_laptop,
        network.add_peer(BOB_LAPTOP).await,
        IlmOptions::LEGACY,
        test_queues(),
    )
    .await
    .expect("laptop");
    let got = drain(&mut laptop_app, Duration::from_secs(3)).await;
    let emptied = store.get_pending_outbound().await.expect("read").is_empty();
    (got, emptied)
}

#[citadel_io::tokio::test]
async fn a_message_for_an_unlinked_device_reaches_a_linked_one_of_the_account() {
    let (got, emptied) = the_laptop_receives(BOB_PHONE).await;
    assert_eq!(
        got,
        vec![10, 11, 12],
        "stranded on a device that is not linked"
    );
    assert!(emptied, "delivered messages are still queued");
}

#[citadel_io::tokio::test]
async fn a_message_for_another_account_stays_queued_for_it() {
    let (got, emptied) = the_laptop_receives(CAROL).await;
    assert!(got.is_empty(), "a message went to another account: {got:?}");
    assert!(!emptied, "a message for an absent account left the queue");
}
