use std::{
    collections::HashSet,
    io::ErrorKind,
    net::{Ipv4Addr, SocketAddr},
    time::{Duration, Instant},
};

use anyhow::Context;
use librqbit_core::Id20;
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::TcpListener,
    time::timeout,
};

use crate::torrent_state::live::peer::stats::snapshot::PeerStatsFilter;

use super::fake_peer::{
    ClientOpts, FakePeer, Fixture, handshake_bytes, peer_id, run, start_client, start_seeder,
};

fn peer_counts(f: &Fixture) -> (u32, u32) {
    let stats = f.handle.stats();
    let live = stats.live.as_ref().expect("torrent should be live");
    (live.snapshot.peer_stats.live, live.snapshot.peer_stats.seen)
}

fn live_peer_addrs(f: &Fixture) -> HashSet<String> {
    f.handle
        .live()
        .expect("torrent should be live")
        .per_peer_stats_snapshot(PeerStatsFilter::default())
        .peers
        .into_keys()
        .collect()
}

async fn wait_until(what: &str, mut pred: impl FnMut() -> bool) -> anyhow::Result<()> {
    let deadline = Instant::now() + Duration::from_secs(10);
    while !pred() {
        anyhow::ensure!(Instant::now() < deadline, "timed out waiting for {what}");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    Ok(())
}

async fn assert_rejected_before_handshake(
    addr: SocketAddr,
    info_hash: Id20,
    pid: &[u8; 20],
) -> anyhow::Result<()> {
    let mut dup = FakePeer::connect_without_handshake(addr).await?;
    dup.send_raw(&handshake_bytes(info_hash, pid)).await?;
    let mut reply = [0u8; 68];
    match timeout(Duration::from_secs(5), dup.stream.read(&mut reply)).await {
        Ok(Ok(0)) => Ok(()),
        Ok(Err(e)) if e.kind() == ErrorKind::ConnectionReset => Ok(()),
        Ok(Ok(n)) => anyhow::bail!(
            "expected duplicate incoming connection to be closed before handshake reply, got {n} bytes"
        ),
        Ok(Err(e)) => Err(e).context("unexpected error reading duplicate rejection"),
        Err(_) => anyhow::bail!("timed out waiting for duplicate rejection"),
    }
}

async fn accept_and_handshake(
    listener: &TcpListener,
    info_hash: Id20,
    pid: &[u8; 20],
) -> anyhow::Result<FakePeer> {
    let (mut stream, _) = timeout(Duration::from_secs(10), listener.accept())
        .await
        .context("timed out waiting for outbound connection")?
        .context("accept failed")?;
    let local = stream.local_addr()?;
    let mut req = [0u8; 68];
    timeout(Duration::from_secs(5), stream.read_exact(&mut req))
        .await
        .context("timed out waiting for outbound handshake")?
        .context("failed reading outbound handshake")?;
    anyhow::ensure!(
        &req[28..48] == info_hash.0.as_slice(),
        "outbound handshake had unexpected info_hash"
    );
    stream.write_all(&handshake_bytes(info_hash, pid)).await?;
    Ok(FakePeer {
        stream,
        buf: Vec::new(),
        local,
    })
}

#[tokio::test(flavor = "multi_thread")]
async fn test_dedup_incoming_incoming_and_distinct_peer_id() -> anyhow::Result<()> {
    run(async {
        let seed = start_seeder(Default::default()).await?;
        let client = start_client(
            &seed,
            ClientOpts {
                listen: true,
                ..Default::default()
            },
        )
        .await?;

        let id1 = peer_id(b"-DUP001-");
        let id2 = peer_id(b"-DUP002-");

        let mut p1 = FakePeer::connect(client.addr(), seed.info_hash, &id1).await?;
        wait_until("first incoming peer live", || peer_counts(&client) == (1, 1)).await?;

        // Same peer_id from a different ephemeral TCP port must be rejected before our handshake.
        assert_rejected_before_handshake(client.addr(), seed.info_hash, &id1).await?;
        assert_eq!(peer_counts(&client), (1, 1));

        // Distinct peer_id must be accepted normally.
        let mut p2 = FakePeer::connect(client.addr(), seed.info_hash, &id2).await?;
        wait_until("second distinct peer live", || {
            peer_counts(&client) == (2, 2)
        })
        .await?;

        let (_, p1_closed) = p1.collect(Duration::from_millis(150)).await;
        let (_, p2_closed) = p2.collect(Duration::from_millis(150)).await;
        assert!(!p1_closed, "first peer should remain connected");
        assert!(!p2_closed, "second peer should remain connected");
        Ok(())
    })
    .await
}

#[tokio::test(flavor = "multi_thread")]
async fn test_dedup_reconnect_after_disconnect_succeeds() -> anyhow::Result<()> {
    run(async {
        let seed = start_seeder(Default::default()).await?;
        let client = start_client(
            &seed,
            ClientOpts {
                listen: true,
                ..Default::default()
            },
        )
        .await?;

        let id1 = peer_id(b"-RCN001-");
        let p1 = FakePeer::connect(client.addr(), seed.info_hash, &id1).await?;
        wait_until("initial peer live", || peer_counts(&client).0 == 1).await?;

        drop(p1);
        wait_until("peer disconnected", || peer_counts(&client).0 == 0).await?;

        let mut p2 = FakePeer::connect(client.addr(), seed.info_hash, &id1).await?;
        wait_until("reconnected peer live", || peer_counts(&client).0 == 1).await?;
        let (_, closed) = p2.collect(Duration::from_millis(150)).await;
        assert!(!closed, "reconnected peer should stay open");
        Ok(())
    })
    .await
}

#[tokio::test(flavor = "multi_thread")]
async fn test_dedup_outbound_then_incoming_rejects_incoming() -> anyhow::Result<()> {
    run(async {
        let seed = start_seeder(Default::default()).await?;
        let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await?;
        let listener_addr = listener.local_addr()?;

        let client = start_client(
            &seed,
            ClientOpts {
                listen: true,
                initial_peers: vec![listener_addr],
            },
        )
        .await?;

        let id1 = peer_id(b"-OUT001-");
        let mut outbound = accept_and_handshake(&listener, seed.info_hash, &id1).await?;
        let expected = HashSet::from([listener_addr.to_string()]);
        wait_until("outbound peer live", || {
            peer_counts(&client).0 == 1 && live_peer_addrs(&client) == expected
        })
        .await?;

        assert_rejected_before_handshake(client.addr(), seed.info_hash, &id1).await?;
        assert_eq!(peer_counts(&client).0, 1);
        assert_eq!(live_peer_addrs(&client), expected);

        let (_, closed) = outbound.collect(Duration::from_millis(150)).await;
        assert!(!closed, "outbound peer should stay live");
        Ok(())
    })
    .await
}

#[tokio::test(flavor = "multi_thread")]
async fn test_dedup_incoming_then_outbound_rejects_outbound() -> anyhow::Result<()> {
    run(async {
        let seed = start_seeder(Default::default()).await?;
        let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await?;
        let listener_addr = listener.local_addr()?;

        let client = start_client(
            &seed,
            ClientOpts {
                listen: true,
                initial_peers: Vec::new(),
            },
        )
        .await?;

        let id1 = peer_id(b"-INO001-");
        let mut inbound = FakePeer::connect(client.addr(), seed.info_hash, &id1).await?;
        let expected = HashSet::from([inbound.local.to_string()]);
        wait_until("inbound peer live", || {
            peer_counts(&client).0 == 1 && live_peer_addrs(&client) == expected
        })
        .await?;

        let added = client
            .handle
            .live()
            .expect("torrent should be live")
            .add_peer_if_not_seen(listener_addr)?;
        assert!(added, "listener addr should be newly added");

        let mut outbound = accept_and_handshake(&listener, seed.info_hash, &id1).await?;
        outbound.expect_closed(Duration::from_secs(5)).await?;

        assert_eq!(peer_counts(&client).0, 1);
        assert_eq!(live_peer_addrs(&client), expected);

        // live_peer_ids must still be owned by the inbound handle after the duplicate
        // outbound connection failed in on_handshake.
        assert_rejected_before_handshake(client.addr(), seed.info_hash, &id1).await?;

        let (_, inbound_closed) = inbound.collect(Duration::from_millis(150)).await;
        assert!(!inbound_closed, "inbound peer should stay live");
        Ok(())
    })
    .await
}
