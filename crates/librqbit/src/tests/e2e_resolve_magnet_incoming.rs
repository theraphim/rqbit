use std::{
    net::{Ipv4Addr, SocketAddr},
    sync::Arc,
    time::Duration,
};

use anyhow::{Context, bail};
use bencode::bencode_serialize_to_writer;
use buffers::ByteBuf;
use librqbit_core::{constants::CHUNK_SIZE, hash_id::Id20, torrent_metainfo::torrent_from_bytes};
use peer_binary_protocol::{
    MY_EXTENDED_UT_METADATA,
    extended::{
        ExtendedMessage,
        handshake::ExtendedHandshake,
        ut_metadata::{UtMetadata, UtMetadataData},
    },
};
use serde::Serialize;
use sha1w::{ISha1, Sha1};
use tempfile::TempDir;
use tokio::{io::AsyncReadExt, net::TcpListener, time::timeout};

use crate::{
    AddTorrent, AddTorrentOptions, CreateTorrentOptions, ListenerOptions, Session, SessionOptions,
    create_torrent,
    session::AddTorrentResponse,
    spawn_utils::BlockingSpawner,
    tests::{
        fake_peer::{BLOCK, FakePeer, SeederOpts, handshake_bytes, peer_id, run, start_seeder},
        test_util::{create_default_random_dir_with_torrents, wait_until},
    },
};

fn loopback_listener() -> ListenerOptions {
    ListenerOptions {
        listen_addr: (Ipv4Addr::LOCALHOST, 0).into(),
        ipv4_only: true,
        ..Default::default()
    }
}

async fn start_resolver(listen: bool) -> anyhow::Result<(Arc<Session>, TempDir)> {
    let dir = TempDir::with_prefix("rqbit_resolve_magnet_incoming")?;
    let session = Session::new_with_opts(
        dir.path().into(),
        SessionOptions {
            dht: None,
            persistence: None,
            listen: listen.then(loopback_listener),
            ipv4_only: true,
            disable_trackers: true,
            disable_local_service_discovery: true,
            ..Default::default()
        },
    )
    .await
    .context("error creating resolver session")?;
    Ok((session, dir))
}

fn magnet_url(info_hash: Id20) -> String {
    format!("magnet:?xt=urn:btih:{}", info_hash.as_string())
}

async fn wait_for_pending_count(
    session: &Arc<Session>,
    info_hash: Id20,
    expected: usize,
) -> anyhow::Result<()> {
    wait_until(
        || {
            let actual = session.pending_magnet_count(info_hash);
            if actual != expected {
                bail!("pending_magnets[{info_hash:?}] len = {actual}, expected {expected}");
            }
            Ok(())
        },
        Duration::from_secs(5),
    )
    .await
}

fn build_synthetic_info_bytes(num_pieces: usize) -> (Vec<u8>, Id20, Vec<u8>) {
    #[derive(Serialize)]
    struct SyntheticInfo<'a> {
        length: u64,
        name: &'a str,
        #[serde(rename = "piece length")]
        piece_length: u64,
        pieces: ByteBuf<'a>,
    }

    let piece_length = 16 * 1024u64;
    let pieces = vec![0x42u8; num_pieces * 20];
    let info = SyntheticInfo {
        length: (num_pieces as u64) * piece_length,
        name: "synthetic-multpiece.bin",
        piece_length,
        pieces: ByteBuf(&pieces),
    };
    let mut info_bytes = Vec::new();
    bencode_serialize_to_writer(&info, &mut info_bytes).expect("serialize synthetic info");
    let mut sha1 = Sha1::new();
    sha1.update(&info_bytes);
    let info_hash = Id20::new(sha1.finish());
    (info_bytes, info_hash, pieces)
}

async fn send_ut_metadata_data(
    peer: &mut FakePeer,
    ext_msg_id: u8,
    piece: u32,
    total_size: u32,
    data: &[u8],
) -> anyhow::Result<()> {
    let mut buf = vec![0u8; CHUNK_SIZE as usize + 128];
    let msg = ExtendedMessage::UtMetadata(UtMetadata::Data(UtMetadataData::from_bytes(
        piece,
        total_size,
        ByteBuf(data),
    )));
    let len = msg.serialize(&mut buf, &|| {
        peer_binary_protocol::extended::PeerExtendedMessageIds {
            ut_metadata: Some(ext_msg_id),
            ut_pex: None,
        }
    })?;
    peer.send(20, &buf[..len]).await
}

async fn send_extended_handshake(
    peer: &mut FakePeer,
    ut_metadata: Option<u8>,
    metadata_size: Option<u32>,
) -> anyhow::Result<()> {
    let mut hs = ExtendedHandshake::new();
    hs.m.ut_metadata = ut_metadata;
    hs.metadata_size = metadata_size;
    let mut payload = Vec::new();
    bencode_serialize_to_writer(&hs, &mut payload)?;
    peer.extended_handshake(&payload).await
}

/// Reads extended frames until `expected` ut_metadata Request piece indices have arrived.
async fn recv_ut_metadata_requests(
    peer: &mut FakePeer,
    expected: usize,
    within: Duration,
) -> anyhow::Result<Vec<u32>> {
    use tokio::time::Instant;
    let deadline = Instant::now() + within;
    let mut requests = Vec::new();
    while requests.len() < expected {
        if let Some(req_piece) = try_parse_ut_metadata_request(&mut peer.buf) {
            requests.push(req_piece);
            continue;
        }
        let left = deadline.saturating_duration_since(Instant::now());
        if left.is_zero() {
            bail!("got {} of {expected} ut_metadata requests", requests.len());
        }
        let mut tmp = vec![0u8; 4096];
        match timeout(left, peer.stream.read(&mut tmp)).await {
            Err(_) => bail!("timed out waiting for ut_metadata requests"),
            Ok(Ok(0)) => bail!("peer closed while waiting for ut_metadata requests"),
            Ok(Err(e)) => bail!("read error while waiting for ut_metadata requests: {e}"),
            Ok(Ok(n)) => peer.buf.extend_from_slice(&tmp[..n]),
        }
    }
    Ok(requests)
}

fn try_parse_ut_metadata_request(buf: &mut Vec<u8>) -> Option<u32> {
    loop {
        if buf.len() < 4 {
            return None;
        }
        let len = u32::from_be_bytes([buf[0], buf[1], buf[2], buf[3]]) as usize;
        if buf.len() < 4 + len {
            return None;
        }
        let frame: Vec<u8> = buf.drain(..4 + len).skip(4).collect();
        let Some((&20, payload)) = frame.split_first() else {
            continue;
        };
        let Some((&ext_id, body)) = payload.split_first() else {
            continue;
        };
        if ext_id == 0 {
            continue;
        }
        let msg = UtMetadata::deserialize(peer_binary_protocol::DoubleBufHelper::new(body, &[]));
        if let Ok(UtMetadata::Request(piece)) = msg {
            return Some(piece);
        }
    }
}

async fn serve_metadata_over_fake_peer(
    addr: SocketAddr,
    info_hash: Id20,
    info_bytes: &[u8],
    pid: &[u8; 20],
    reverse_order: bool,
) -> anyhow::Result<FakePeer> {
    let mut peer = FakePeer::connect(addr, info_hash, pid).await?;
    let total_size = u32::try_from(info_bytes.len())?;
    let total_pieces = total_size.div_ceil(CHUNK_SIZE) as usize;
    send_extended_handshake(&mut peer, Some(1), Some(total_size)).await?;

    let mut requests =
        recv_ut_metadata_requests(&mut peer, total_pieces, Duration::from_secs(5)).await?;
    requests.sort_unstable();
    let expected: Vec<u32> = (0..total_pieces as u32).collect();
    assert_eq!(requests, expected);

    let mut indices: Vec<u32> = (0..total_pieces as u32).collect();
    if reverse_order {
        indices.reverse();
    }
    for piece in indices {
        let start = (piece * CHUNK_SIZE) as usize;
        let end = (start + CHUNK_SIZE as usize).min(info_bytes.len());
        send_ut_metadata_data(
            &mut peer,
            MY_EXTENDED_UT_METADATA,
            piece,
            total_size,
            &info_bytes[start..end],
        )
        .await?;
    }
    Ok(peer)
}

#[tokio::test(flavor = "multi_thread")]
async fn test_resolve_magnet_from_real_incoming_seeder() -> anyhow::Result<()> {
    run(async {
        let (resolver, _resolver_dir) = start_resolver(true).await?;
        let resolver_addr = resolver.listen_addr().context("resolver listen_addr")?;

        // Build a real torrent on disk for the seeder.
        let seed_dir = create_default_random_dir_with_torrents(1, 64 * 1024, Some("rqbit_in_seed"));
        let torrent = create_torrent(
            seed_dir.path(),
            CreateTorrentOptions {
                name: None,
                piece_length: Some(16 * 1024),
                ..Default::default()
            },
            &BlockingSpawner::new(1),
        )
        .await?;
        let info_hash = torrent.info_hash();
        let seed_torrent_bytes = torrent.as_bytes()?;

        let resolve_task = {
            let resolver = resolver.clone();
            tokio::spawn(async move {
                resolver
                    .add_torrent(
                        AddTorrent::from_url(magnet_url(info_hash)),
                        Some(AddTorrentOptions {
                            list_only: true,
                            ..Default::default()
                        }),
                    )
                    .await
            })
        };

        wait_for_pending_count(&resolver, info_hash, 1).await?;

        let seeder = Session::new_with_opts(
            seed_dir.path().into(),
            SessionOptions {
                dht: None,
                persistence: None,
                listen: None,
                ipv4_only: true,
                disable_trackers: true,
                disable_local_service_discovery: true,
                ..Default::default()
            },
        )
        .await?;
        let seed_handle = seeder
            .add_torrent(
                AddTorrent::from_bytes(seed_torrent_bytes.clone()),
                Some(AddTorrentOptions {
                    paused: false,
                    overwrite: true,
                    output_folder: Some(seed_dir.path().to_str().unwrap().to_owned()),
                    initial_peers: Some(vec![resolver_addr]),
                    ..Default::default()
                }),
            )
            .await?
            .into_handle()
            .context("seeder into_handle")?;
        timeout(Duration::from_secs(20), seed_handle.wait_until_completed())
            .await
            .context("seeder did not complete")??;

        let res = timeout(Duration::from_secs(20), resolve_task)
            .await
            .context("resolve_magnet timed out")??
            .context("resolve_magnet failed")?;

        let AddTorrentResponse::ListOnly(list) = res else {
            bail!("expected ListOnly response");
        };
        assert_eq!(list.info_hash, info_hash);
        assert!(list.seen_peers.is_empty(), "expected no seen outbound peers");
        assert_eq!(
            resolver.stats_snapshot().connections.tcp.v4.attempts,
            0,
            "resolver must not make outbound TCP attempts"
        );
        assert!(resolver.pending_magnets_is_empty());

        let parsed = torrent_from_bytes(&list.torrent_bytes)?;
        assert_eq!(parsed.info_hash, info_hash);
        let seed_parsed = torrent_from_bytes(&seed_torrent_bytes)?;
        assert_eq!(
            list.info.info().name.as_ref().map(|b| b.as_ref()),
            seed_parsed.info.data.name.as_ref().map(|b| b.as_ref())
        );
        assert_eq!(
            list.info.info().piece_length,
            seed_parsed.info.data.piece_length
        );
        assert_eq!(
            list.info.info().pieces.as_ref(),
            seed_parsed.info.data.pieces.as_ref()
        );
        assert_eq!(list.info.info().length, seed_parsed.info.data.length);
        Ok(())
    })
    .await
}

#[tokio::test(flavor = "multi_thread")]
async fn test_resolve_magnet_incoming_fake_peer_multipiece_and_malformed() -> anyhow::Result<()> {
    run(async {
        let (resolver, _resolver_dir) = start_resolver(true).await?;
        let resolver_addr = resolver.listen_addr().context("resolver listen_addr")?;

        // 2100 * 20 = 42,000 bytes of piece hashes (> 2 * 16 KiB -> 3 metadata pieces).
        let (info_bytes, info_hash, pieces) = build_synthetic_info_bytes(2100);
        assert!(info_bytes.len() > 40 * 1024);

        let mut resolve_task = {
            let resolver = resolver.clone();
            tokio::spawn(async move {
                resolver
                    .add_torrent(
                        AddTorrent::from_url(magnet_url(info_hash)),
                        Some(AddTorrentOptions {
                            list_only: true,
                            ..Default::default()
                        }),
                    )
                    .await
            })
        };
        wait_for_pending_count(&resolver, info_hash, 1).await?;

        // Malformed peer 1: sends UtMetadata::Data before ExtendedHandshake.
        {
            let mut bad1 = FakePeer::connect(resolver_addr, info_hash, &peer_id(b"-BAD001-")).await?;
            send_ut_metadata_data(
                &mut bad1,
                MY_EXTENDED_UT_METADATA,
                0,
                info_bytes.len() as u32,
                &info_bytes[..CHUNK_SIZE as usize],
            )
            .await?;
            bad1.expect_closed(Duration::from_secs(5)).await?;
        }

        // Malformed peer 2: sends ExtendedHandshake with metadata_size == 0.
        {
            let mut bad2 = FakePeer::connect(resolver_addr, info_hash, &peer_id(b"-BAD002-")).await?;
            send_extended_handshake(&mut bad2, Some(1), Some(0)).await?;
            bad2.expect_closed(Duration::from_secs(5)).await?;
        }

        // Resolver must still be running cleanly after both malformed peers.
        assert!(!resolve_task.is_finished(), "resolver task exited prematurely");

        // Valid peer 3: sends all 3 metadata pieces in reverse order.
        let _good_peer = serve_metadata_over_fake_peer(
            resolver_addr,
            info_hash,
            &info_bytes,
            &peer_id(b"-GOOD03-"),
            true,
        )
        .await?;

        let res = timeout(Duration::from_secs(10), &mut resolve_task)
            .await
            .context("resolver timed out")??
            .context("resolver failed")?;
        let AddTorrentResponse::ListOnly(list) = res else {
            bail!("expected ListOnly response");
        };
        assert_eq!(list.info_hash, info_hash);
        assert_eq!(list.info.info().pieces.as_ref(), pieces.as_slice());
        assert!(list.seen_peers.is_empty());
        let parsed = torrent_from_bytes(&list.torrent_bytes)?;
        assert_eq!(parsed.info_hash, info_hash);
        assert!(resolver.pending_magnets_is_empty());
        Ok(())
    })
    .await
}

#[tokio::test(flavor = "multi_thread")]
async fn test_resolve_magnet_incoming_drop_cleanup_and_concurrent() -> anyhow::Result<()> {
    run(async {
        let (resolver, _resolver_dir) = start_resolver(true).await?;
        let resolver_addr = resolver.listen_addr().context("resolver listen_addr")?;
        let (info_bytes, info_hash, _) = build_synthetic_info_bytes(10);

        // Part A: timeout drops resolver future and cleans up pending_magnets.
        let timed = timeout(
            Duration::from_millis(200),
            resolver.add_torrent(
                AddTorrent::from_url(magnet_url(info_hash)),
                Some(AddTorrentOptions {
                    list_only: true,
                    ..Default::default()
                }),
            ),
        )
        .await;
        assert!(timed.is_err(), "expected timeout with no peers");
        assert!(resolver.pending_magnets_is_empty());

        let mut peer = FakePeer::connect_without_handshake(resolver_addr).await?;
        peer.send_raw(&handshake_bytes(info_hash, &peer_id(b"-AFTER1-")))
            .await?;
        let mut reply = [0u8; 68];
        let n = timeout(Duration::from_secs(5), peer.stream.read(&mut reply))
            .await
            .context("timed out waiting for close after drop cleanup")?;
        match n {
            Ok(0) | Err(_) => {}
            Ok(n) => bail!("expected close without handshake reply, got {n} bytes"),
        }

        // Part B: two concurrent resolvers for the same info_hash; dropping first leaves second working.
        let task1 = {
            let resolver = resolver.clone();
            tokio::spawn(async move {
                resolver
                    .add_torrent(
                        AddTorrent::from_url(magnet_url(info_hash)),
                        Some(AddTorrentOptions {
                            list_only: true,
                            ..Default::default()
                        }),
                    )
                    .await
            })
        };
        let task2 = {
            let resolver = resolver.clone();
            tokio::spawn(async move {
                resolver
                    .add_torrent(
                        AddTorrent::from_url(magnet_url(info_hash)),
                        Some(AddTorrentOptions {
                            list_only: true,
                            ..Default::default()
                        }),
                    )
                    .await
            })
        };
        wait_for_pending_count(&resolver, info_hash, 2).await?;

        task1.abort();
        let _ = task1.await;
        wait_for_pending_count(&resolver, info_hash, 1).await?;

        let _conc_peer = serve_metadata_over_fake_peer(
            resolver_addr,
            info_hash,
            &info_bytes,
            &peer_id(b"-CONC02-"),
            false,
        )
        .await?;

        let res2 = timeout(Duration::from_secs(10), task2)
            .await
            .context("second resolver timed out")??
            .context("second resolver failed")?;
        let AddTorrentResponse::ListOnly(list) = res2 else {
            bail!("expected ListOnly response");
        };
        assert_eq!(list.info_hash, info_hash);
        assert!(resolver.pending_magnets_is_empty());
        Ok(())
    })
    .await
}

#[tokio::test(flavor = "multi_thread")]
async fn test_resolve_magnet_no_listener_and_no_peer_sources_errors() -> anyhow::Result<()> {
    run(async {
        let (resolver, _resolver_dir) = start_resolver(false).await?;
        let (_, info_hash, _) = build_synthetic_info_bytes(4);
        let err = match timeout(
            Duration::from_secs(2),
            resolver.add_torrent(
                AddTorrent::from_url(magnet_url(info_hash)),
                Some(AddTorrentOptions {
                    list_only: true,
                    ..Default::default()
                }),
            ),
        )
        .await
        .context("expected immediate error without listener or peer sources")?
        {
            Ok(_) => bail!("expected error without listener or peer sources"),
            Err(e) => e,
        };
        let msg = format!("{err:#}");
        assert!(
            msg.contains("no known way to resolve peers") && msg.contains("no listener"),
            "unexpected error message: {msg}"
        );
        Ok(())
    })
    .await
}

#[tokio::test(flavor = "multi_thread")]
async fn test_resolve_magnet_unreachable_initial_peer_with_working_inbound() -> anyhow::Result<()> {
    run(async {
        let (resolver, _resolver_dir) = start_resolver(true).await?;
        let resolver_addr = resolver.listen_addr().context("resolver listen_addr")?;
        let (info_bytes, info_hash, _) = build_synthetic_info_bytes(4);

        // Listener that accepts connections and never replies, simulating a hanging outbound peer.
        let hanging_listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await?;
        let hanging_addr = hanging_listener.local_addr()?;
        let hanging_task = tokio::spawn(async move {
            let mut held = Vec::new();
            while let Ok((stream, _)) = hanging_listener.accept().await {
                held.push(stream);
            }
        });

        let resolve_task = {
            let resolver = resolver.clone();
            tokio::spawn(async move {
                resolver
                    .add_torrent(
                        AddTorrent::from_url(magnet_url(info_hash)),
                        Some(AddTorrentOptions {
                            list_only: true,
                            initial_peers: Some(vec![hanging_addr]),
                            ..Default::default()
                        }),
                    )
                    .await
            })
        };
        wait_for_pending_count(&resolver, info_hash, 1).await?;

        let inbound_peer = serve_metadata_over_fake_peer(
            resolver_addr,
            info_hash,
            &info_bytes,
            &peer_id(b"-INBND1-"),
            false,
        )
        .await?;
        let inbound_addr = inbound_peer.local;

        let res = timeout(Duration::from_secs(10), resolve_task)
            .await
            .context("resolver timed out despite working inbound peer")??
            .context("resolver failed")?;
        hanging_task.abort();

        let AddTorrentResponse::ListOnly(list) = res else {
            bail!("expected ListOnly response");
        };
        assert_eq!(list.info_hash, info_hash);
        assert!(list.seen_peers.contains(&hanging_addr));
        assert!(
            !list.seen_peers.contains(&inbound_addr),
            "inbound peer's ephemeral address must not be added to seen_peers"
        );
        assert!(resolver.pending_magnets_is_empty());
        Ok(())
    })
    .await
}

#[tokio::test(flavor = "multi_thread")]
async fn test_live_torrent_takes_precedence_over_pending_magnet() -> anyhow::Result<()> {
    run(async {
        let seed = start_seeder(SeederOpts::default()).await?;
        let (mut pending_rx, _guard) = seed
            .session
            .register_pending_magnet_for_test(seed.info_hash);

        let mut peer =
            FakePeer::connect(seed.addr(), seed.info_hash, &peer_id(b"-PRCD01-")).await?;
        peer.interested().await?;
        peer.request(0, 0, BLOCK).await?;
        let pieces = peer.expect_pieces(1, Duration::from_secs(10)).await?;
        assert_eq!((pieces[0].0, pieces[0].1), (0, 0));
        assert_eq!(pieces[0].2, seed.block(0, 0, BLOCK));

        assert!(
            matches!(
                pending_rx.try_recv(),
                Err(tokio::sync::mpsc::error::TryRecvError::Empty)
            ),
            "live torrent should have handled incoming peer instead of pending magnet"
        );
        Ok(())
    })
    .await
}
