//! A message sent to an account reaches every device of it, once each and in order, whenever
//! each device is there to take it; and the sender's own other devices get a copy.
//!
//! Delivery used to target one device stream. A message reached whichever device it was numbered
//! for; the account's other devices never had it. Now each message is queued once per device in
//! the account's roster, each copy in that device's own stream (delivery.rs, fanout.rs).

mod support;

use intersession_layer_messaging::testing::{Address, InMemoryBackend};
use std::time::Duration;
use support::accounts::{delivered, drain, empties, queued, World};

const ALICE: Address = Address { cid: 1, device: 0 };
const ALICE_LAPTOP: Address = Address { cid: 1, device: 1 };
const BOB: u64 = 2;
const PHONE: Address = Address {
    cid: BOB,
    device: 0,
};
const LAPTOP: Address = Address {
    cid: BOB,
    device: 1,
};
const TABLET: Address = Address {
    cid: BOB,
    device: 2,
};
const QUIET: Duration = Duration::from_secs(2);
const PATIENCE: Duration = Duration::from_secs(8);

#[citadel_io::tokio::test]
async fn three_devices_one_away_for_a_day_and_a_restart_each_receive_once_in_order() {
    let (world, mut reports) = World::new(&[ALICE, PHONE, LAPTOP, TABLET]);
    let store = InMemoryBackend::new();
    let (alice, _) = world.node(ALICE, &store).await;
    let (_phone, mut phone) = world.node(PHONE, &InMemoryBackend::new()).await;
    let (_laptop, mut laptop) = world.node(LAPTOP, &InMemoryBackend::new()).await;
    for byte in [10u8, 11, 12] {
        alice
            .send_to_account(BOB, vec![byte])
            .await
            .expect("accepted");
    }
    assert_eq!(drain(&mut phone, QUIET).await, [10, 11, 12], "the phone");
    assert_eq!(drain(&mut laptop, QUIET).await, [10, 11, 12], "the laptop");
    let mut ticks = delivered(&mut reports);
    ticks.sort_unstable();
    assert_eq!(
        ticks,
        [(BOB, 10), (BOB, 11), (BOB, 12)],
        "not one delivery per message"
    );
    assert_eq!(
        queued(&store).await,
        3,
        "the tablet's copies were not kept for it"
    );

    // The sender restarts while the tablet is still away.
    drop(alice);
    let (_alice, _) = world.node(ALICE, &store).await;
    let (_tablet, mut tablet) = world.node(TABLET, &InMemoryBackend::new()).await;
    assert_eq!(
        drain(&mut tablet, QUIET).await,
        [10, 11, 12],
        "the tablet, back"
    );
    assert!(
        empties(&store, PATIENCE).await,
        "settled messages are still queued"
    );
    assert!(
        delivered(&mut reports).is_empty(),
        "a delivery was reported twice"
    );
    assert!(drain(&mut phone, Duration::from_millis(500))
        .await
        .is_empty());
}

#[citadel_io::tokio::test]
async fn a_device_added_mid_conversation_receives_what_is_still_pending() {
    let (world, mut reports) = World::new(&[ALICE, PHONE]);
    let store = InMemoryBackend::new();
    let (alice, _) = world.node(ALICE, &store).await;
    let (_phone, mut phone) = world.node(PHONE, &InMemoryBackend::new()).await;
    alice
        .send_to_account(BOB, vec![10])
        .await
        .expect("accepted");
    assert_eq!(drain(&mut phone, QUIET).await, [10]);
    assert!(
        empties(&store, PATIENCE).await,
        "precondition: the first message settled"
    );

    world.network.disconnect_peer(PHONE).await;
    alice
        .send_to_account(BOB, vec![11])
        .await
        .expect("accepted");
    world.roster.add(LAPTOP);
    let (_laptop, mut laptop) = world.node(LAPTOP, &InMemoryBackend::new()).await;
    assert_eq!(
        drain(&mut laptop, QUIET).await,
        [11],
        "not exactly what was pending"
    );
    let ticks = delivered(&mut reports);
    assert_eq!(ticks, [(BOB, 10), (BOB, 11)]);
}

#[citadel_io::tokio::test]
async fn a_device_removed_from_the_roster_never_fails_the_message() {
    let (world, mut reports) = World::new(&[ALICE, PHONE, LAPTOP]);
    let store = InMemoryBackend::new();
    let (alice, _) = world.node(ALICE, &store).await;
    let (_phone, mut phone) = world.node(PHONE, &InMemoryBackend::new()).await;
    alice
        .send_to_account(BOB, vec![10])
        .await
        .expect("accepted");
    assert_eq!(drain(&mut phone, QUIET).await, [10]);
    assert_eq!(delivered(&mut reports), [(BOB, 10)]);
    assert_eq!(
        queued(&store).await,
        1,
        "precondition: the laptop's copy waits"
    );

    world.roster.remove(LAPTOP);
    assert!(
        empties(&store, PATIENCE).await,
        "the removed device's copy is still queued"
    );
    assert!(delivered(&mut reports).is_empty(), "reported again");
}

#[citadel_io::tokio::test]
async fn the_senders_other_device_gets_a_copy_that_never_counts_as_delivered() {
    let (world, mut reports) = World::new(&[ALICE, ALICE_LAPTOP, PHONE]);
    let store = InMemoryBackend::new();
    let (alice, _) = world.node(ALICE, &store).await;
    let (_own, mut own) = world.node(ALICE_LAPTOP, &InMemoryBackend::new()).await;
    alice
        .send_to_account(BOB, vec![10])
        .await
        .expect("accepted");
    assert_eq!(
        drain(&mut own, QUIET).await,
        [10],
        "no copy on the sender's laptop"
    );
    assert!(
        delivered(&mut reports).is_empty(),
        "the sender's own copy counted as delivered"
    );

    let (_phone, mut phone) = world.node(PHONE, &InMemoryBackend::new()).await;
    assert_eq!(drain(&mut phone, QUIET).await, [10]);
    assert!(empties(&store, PATIENCE).await);
    assert_eq!(delivered(&mut reports), [(BOB, 10)]);
}
