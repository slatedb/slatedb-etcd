//! The mark of a cluster that another one replaced. See `object::retired`.

use super::super::tests::status;
use super::tests::{until, Cluster};
use super::*;
use crate::object::faults::FAIL_RETIRED_GET;

/// A failed read of the mark stops no leader, and writes go on. Once the store answers, every
/// member finds the mark, and nobody leads again.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_store_outage_hides_the_mark_and_stops_no_leader() {
    let cluster = Cluster::start(|_| {}).await;
    let leader = cluster.leader().await;
    let term = status(cluster.member(leader)).await["term"].clone();
    for id in 1..=3 {
        cluster.fault(id).set(FAIL_RETIRED_GET);
    }
    crate::object::retired::mark(cluster.store.as_ref(), "root", "slatedb-raft-poc")
        .await
        .unwrap();
    for id in 1..=3 {
        let reads = cluster.fault(id).entered.acquire_many(2);
        let reads = tokio::time::timeout(Duration::from_secs(20), reads).await;
        reads.expect("no read of the mark").unwrap().forget();
    }
    cluster.put("k1").await.unwrap();
    assert_eq!(cluster.leader().await, leader);
    assert_eq!(status(cluster.member(leader)).await["term"], term);
    for id in 1..=3 {
        cluster.fault(id).set(0);
    }
    until(
        "the mark on each member",
        Duration::from_secs(20),
        async || {
            let mut found = true;
            for id in 1..=3 {
                found &= status(cluster.member(id)).await["retired"] == true;
            }
            found
        },
    )
    .await;
    assert_eq!(cluster.leaders(Duration::from_secs(5)).await, [0; 0]);
    cluster.all_up().await;
    cluster.shutdown().await;
}
