use std::{
    collections::HashMap,
    net::{Ipv4Addr, SocketAddr},
    sync::Arc,
    time::{Duration, Instant},
};

use librqbit_core::magnet::Magnet;
use parking_lot::Mutex;
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::{TcpListener, UdpSocket},
};
use tokio_util::sync::CancellationToken;

use crate::{
    AddTorrent, AddTorrentOptions, AddTorrentResponse, ConnectionOptions, CreateTorrentOptions,
    ListenerMode, Session, SessionOptions, create_torrent, listen::ListenerOptions,
    spawn_utils::BlockingSpawner,
    tests::test_util::{create_default_random_dir_with_torrents, setup_test_logging},
};

const UDP_EVENT_NONE: u32 = 0;
const UDP_EVENT_COMPLETED: u32 = 1;
const UDP_EVENT_STARTED: u32 = 2;
const UDP_EVENT_STOPPED: u32 = 3;

#[derive(Debug, Clone, PartialEq, Eq)]
struct UdpAnnounceRecord {
    downloaded: u64,
    left: u64,
    uploaded: u64,
    event: u32,
    key: u32,
    num_want: i32,
}

fn parse_query(target: &str) -> HashMap<String, String> {
    let qs = target.split_once('?').map(|(_, q)| q).unwrap_or("");
    qs.split('&')
        .filter(|kv| !kv.is_empty())
        .filter_map(|kv| {
            let (k, v) = kv.split_once('=')?;
            Some((k.to_owned(), v.to_owned()))
        })
        .collect()
}

fn encode_compact_peer_v4(addr: SocketAddr) -> [u8; 6] {
    match addr {
        SocketAddr::V4(v4) => {
            let mut out = [0u8; 6];
            out[..4].copy_from_slice(&v4.ip().octets());
            out[4..6].copy_from_slice(&v4.port().to_be_bytes());
            out
        }
        SocketAddr::V6(_) => panic!("expected IPv4 peer addr"),
    }
}

async fn spawn_http_tracker(
    peer: Option<SocketAddr>,
    tracker_id: Option<&'static [u8]>,
    hang_on_stopped: bool,
) -> (
    String,
    Arc<Mutex<Vec<HashMap<String, String>>>>,
    CancellationToken,
) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let url = format!("http://{addr}/announce");
    let requests = Arc::new(Mutex::new(Vec::new()));
    let cancel = CancellationToken::new();

    let reqs_task = requests.clone();
    let cancel_task = cancel.clone();
    tokio::spawn(async move {
        loop {
            let (mut sock, _) = tokio::select! {
                _ = cancel_task.cancelled() => break,
                res = listener.accept() => match res {
                    Ok(r) => r,
                    Err(_) => break,
                }
            };
            let reqs_conn = reqs_task.clone();
            let cancel_conn = cancel_task.clone();
            tokio::spawn(async move {
                let mut buf = vec![0u8; 4096];
                let n = match sock.read(&mut buf).await {
                    Ok(n) if n > 0 => n,
                    _ => return,
                };
                let req = String::from_utf8_lossy(&buf[..n]);
                let target = req
                    .lines()
                    .next()
                    .unwrap_or("")
                    .split_whitespace()
                    .nth(1)
                    .unwrap_or("");
                let params = parse_query(target);
                let is_stopped = params.get("event").map(|s| s.as_str()) == Some("stopped");
                reqs_conn.lock().push(params);

                if is_stopped && hang_on_stopped {
                    cancel_conn.cancelled().await;
                    return;
                }

                let body = if is_stopped {
                    Vec::new()
                } else {
                    let mut b = b"d8:intervali60e".to_vec();
                    if let Some(tid) = tracker_id {
                        b.extend_from_slice(b"10:tracker id");
                        b.extend_from_slice(format!("{}:", tid.len()).as_bytes());
                        b.extend_from_slice(tid);
                    }
                    if let Some(peer) = peer {
                        b.extend_from_slice(b"5:peers6:");
                        b.extend_from_slice(&encode_compact_peer_v4(peer));
                    } else {
                        b.extend_from_slice(b"5:peers0:");
                    }
                    b.push(b'e');
                    b
                };

                let resp = format!(
                    "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                    body.len()
                );
                let _ = sock.write_all(resp.as_bytes()).await;
                let _ = sock.write_all(&body).await;
            });
        }
    });

    (url, requests, cancel)
}

async fn spawn_udp_tracker(
    peer: Option<SocketAddr>,
    hang_on_stopped: bool,
) -> (
    String,
    Arc<Mutex<Vec<UdpAnnounceRecord>>>,
    CancellationToken,
) {
    let sock = UdpSocket::bind("127.0.0.1:0").await.unwrap();
    let addr = sock.local_addr().unwrap();
    let url = format!("udp://{addr}/announce");
    let records = Arc::new(Mutex::new(Vec::new()));
    let cancel = CancellationToken::new();

    let recs_task = records.clone();
    let cancel_task = cancel.clone();
    tokio::spawn(async move {
        let mut buf = [0u8; 2048];
        let conn_id: u64 = 0x1234_5678_9abc_def0;
        loop {
            let (len, peer_addr) = tokio::select! {
                _ = cancel_task.cancelled() => break,
                res = sock.recv_from(&mut buf) => match res {
                    Ok(r) => r,
                    Err(_) => break,
                }
            };
            if len < 16 {
                continue;
            }
            let action = u32::from_be_bytes(buf[8..12].try_into().unwrap());
            let tid = u32::from_be_bytes(buf[12..16].try_into().unwrap());
            match action {
                0 => {
                    let mut resp = [0u8; 16];
                    resp[0..4].copy_from_slice(&0u32.to_be_bytes());
                    resp[4..8].copy_from_slice(&tid.to_be_bytes());
                    resp[8..16].copy_from_slice(&conn_id.to_be_bytes());
                    let _ = sock.send_to(&resp, peer_addr).await;
                }
                1 if len >= 98 => {
                    let rec = UdpAnnounceRecord {
                        downloaded: u64::from_be_bytes(buf[56..64].try_into().unwrap()),
                        left: u64::from_be_bytes(buf[64..72].try_into().unwrap()),
                        uploaded: u64::from_be_bytes(buf[72..80].try_into().unwrap()),
                        event: u32::from_be_bytes(buf[80..84].try_into().unwrap()),
                        key: u32::from_be_bytes(buf[88..92].try_into().unwrap()),
                        num_want: i32::from_be_bytes(buf[92..96].try_into().unwrap()),
                    };
                    let is_stopped = rec.event == UDP_EVENT_STOPPED;
                    recs_task.lock().push(rec);
                    if is_stopped && hang_on_stopped {
                        continue;
                    }
                    let mut resp = Vec::with_capacity(26);
                    resp.extend_from_slice(&1u32.to_be_bytes());
                    resp.extend_from_slice(&tid.to_be_bytes());
                    resp.extend_from_slice(&60u32.to_be_bytes());
                    resp.extend_from_slice(&1u32.to_be_bytes());
                    resp.extend_from_slice(&1u32.to_be_bytes());
                    if let Some(peer) = peer {
                        resp.extend_from_slice(&encode_compact_peer_v4(peer));
                    }
                    let _ = sock.send_to(&resp, peer_addr).await;
                }
                _ => {}
            }
        }
    });

    (url, records, cancel)
}

async fn wait_for(cond: impl Fn() -> bool, msg: &str) {
    tokio::time::timeout(Duration::from_secs(10), async {
        while !cond() {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap_or_else(|_| panic!("timed out waiting for: {msg}"));
}

async fn make_seeder_and_torrent() -> (
    Arc<Session>,
    SocketAddr,
    bytes::Bytes,
    librqbit_core::hash_id::Id20,
    u64,
    tempfile::TempDir,
) {
    let file_size = 64 * 1024usize;
    let seeder_dir = create_default_random_dir_with_torrents(1, file_size, Some("rqbit_tr_seed"));
    let torrent = create_torrent(
        seeder_dir.path(),
        CreateTorrentOptions {
            piece_length: Some(16384),
            ..Default::default()
        },
        &BlockingSpawner::new(1),
    )
    .await
    .unwrap();
    let info_hash = torrent.info_hash();
    let torrent_bytes = torrent.as_bytes().unwrap();

    let seeder = Session::new_with_opts(
        seeder_dir.path().to_owned(),
        SessionOptions {
            dht: None,
            disable_trackers: true,
            disable_local_service_discovery: true,
            listen: Some(ListenerOptions {
                mode: ListenerMode::TcpOnly,
                listen_addr: (Ipv4Addr::LOCALHOST, 0).into(),
                ..Default::default()
            }),
            ..Default::default()
        },
    )
    .await
    .unwrap();
    let seeder_addr = seeder.listen_addr().unwrap();

    let handle = seeder
        .add_torrent(
            AddTorrent::TorrentFileBytes(torrent_bytes.clone()),
            Some(AddTorrentOptions {
                overwrite: true,
                output_folder: Some(seeder_dir.path().to_str().unwrap().to_owned()),
                ..Default::default()
            }),
        )
        .await
        .unwrap()
        .into_handle()
        .unwrap();
    handle.wait_until_initialized().await.unwrap();
    assert!(handle.live().unwrap().is_finished());

    (
        seeder,
        seeder_addr,
        torrent_bytes,
        info_hash,
        file_size as u64,
        seeder_dir,
    )
}

async fn make_client_session(outdir: &std::path::Path) -> Arc<Session> {
    Session::new_with_opts(
        outdir.to_owned(),
        SessionOptions {
            dht: None,
            disable_local_service_discovery: true,
            connect: Some(ConnectionOptions {
                enable_tcp: true,
                ..Default::default()
            }),
            ..Default::default()
        },
    )
    .await
    .unwrap()
}

#[tokio::test(flavor = "multi_thread")]
async fn test_e2e_tracker_lifecycle_pause_unpause_delete() {
    setup_test_logging();
    let (seeder, seeder_addr, torrent_bytes, _info_hash, total_bytes, _seeder_dir) =
        make_seeder_and_torrent().await;
    let total_str = total_bytes.to_string();

    let (http_url, http_reqs, http_cancel) =
        spawn_http_tracker(Some(seeder_addr), Some(b"tr-id-1"), false).await;
    let (udp_url, udp_recs, udp_cancel) = spawn_udp_tracker(Some(seeder_addr), false).await;

    let client_dir = tempfile::TempDir::with_prefix("rqbit_tr_client").unwrap();
    let client = make_client_session(client_dir.path()).await;

    let (id, handle) = match client
        .add_torrent(
            AddTorrent::TorrentFileBytes(torrent_bytes),
            Some(AddTorrentOptions {
                trackers: Some(vec![http_url, udp_url]),
                force_tracker_interval: Some(Duration::from_millis(200)),
                ..Default::default()
            }),
        )
        .await
        .unwrap()
    {
        AddTorrentResponse::Added(id, h) => (id, h),
        _ => panic!("expected Added"),
    };

    tokio::time::timeout(Duration::from_secs(10), handle.wait_until_completed())
        .await
        .unwrap()
        .unwrap();

    wait_for(
        || {
            http_reqs
                .lock()
                .iter()
                .any(|r| r.get("event").map(|s| s.as_str()) == Some("completed"))
                && udp_recs
                    .lock()
                    .iter()
                    .any(|r| r.event == UDP_EVENT_COMPLETED)
        },
        "completed announces on HTTP and UDP",
    )
    .await;

    // Pause sends stopped with exact final stats and same key.
    client.pause(&handle).await.unwrap();

    let http_first = http_reqs.lock().clone();
    assert_eq!(http_first[0].get("event").map(|s| s.as_str()), Some("started"));
    assert_eq!(http_first[0].get("left"), Some(&total_str));
    let http_key1 = http_first[0].get("key").unwrap().clone();
    let http_completed: Vec<_> = http_first
        .iter()
        .filter(|r| r.get("event").map(|s| s.as_str()) == Some("completed"))
        .collect();
    assert_eq!(http_completed.len(), 1);
    assert_eq!(http_completed[0].get("left").map(|s| s.as_str()), Some("0"));
    assert_eq!(http_completed[0].get("key"), Some(&http_key1));
    let http_stopped1 = http_first.last().unwrap();
    assert_eq!(http_stopped1.get("event").map(|s| s.as_str()), Some("stopped"));
    assert_eq!(http_stopped1.get("numwant").map(|s| s.as_str()), Some("0"));
    assert_eq!(http_stopped1.get("key"), Some(&http_key1));
    assert_eq!(http_stopped1.get("trackerid").map(|s| s.as_str()), Some("tr-id-1"));
    assert_eq!(http_stopped1.get("downloaded"), Some(&total_str));
    assert_eq!(http_stopped1.get("left").map(|s| s.as_str()), Some("0"));

    let udp_first = udp_recs.lock().clone();
    assert_eq!(udp_first[0].event, UDP_EVENT_STARTED);
    assert_eq!(udp_first[0].left, total_bytes);
    assert_eq!(udp_first[0].num_want, -1);
    let udp_key1 = udp_first[0].key;
    assert_eq!(
        udp_first
            .iter()
            .filter(|r| r.event == UDP_EVENT_COMPLETED)
            .count(),
        1
    );
    let udp_stopped1 = udp_first.last().unwrap();
    assert_eq!(udp_stopped1.event, UDP_EVENT_STOPPED);
    assert_eq!(udp_stopped1.num_want, 0);
    assert_eq!(udp_stopped1.key, udp_key1);
    assert_eq!(udp_stopped1.downloaded, total_bytes);
    assert_eq!(udp_stopped1.left, 0);

    let http_count_paused = http_reqs.lock().len();
    let udp_count_paused = udp_recs.lock().len();

    // Unpause sends started with left=0 and periodic none, NEVER completed again.
    client.unpause(&handle).await.unwrap();
    wait_for(
        || {
            http_reqs.lock().len() >= http_count_paused + 2
                && udp_recs.lock().len() >= udp_count_paused + 2
        },
        "started + periodic after unpause",
    )
    .await;

    {
        let h = http_reqs.lock();
        assert_eq!(
            h[http_count_paused].get("event").map(|s| s.as_str()),
            Some("started")
        );
        assert_eq!(
            h[http_count_paused].get("left").map(|s| s.as_str()),
            Some("0")
        );
        assert_eq!(h[http_count_paused + 1].get("event"), None);
        assert!(
            h[http_count_paused..]
                .iter()
                .all(|r| r.get("event").map(|s| s.as_str()) != Some("completed"))
        );

        let u = udp_recs.lock();
        assert_eq!(u[udp_count_paused].event, UDP_EVENT_STARTED);
        assert_eq!(u[udp_count_paused].left, 0);
        assert_eq!(u[udp_count_paused + 1].event, UDP_EVENT_NONE);
        assert!(u[udp_count_paused..].iter().all(|r| r.event != UDP_EVENT_COMPLETED));
    }

    // Delete live torrent sends stopped with exact final stats (not zeroed by db.torrents.remove).
    let http_key2 = http_reqs.lock()[http_count_paused]
        .get("key")
        .unwrap()
        .clone();
    let udp_key2 = udp_recs.lock()[udp_count_paused].key;

    client.delete(id.into(), false).await.unwrap();

    let http_stopped2 = http_reqs.lock().last().unwrap().clone();
    assert_eq!(http_stopped2.get("event").map(|s| s.as_str()), Some("stopped"));
    assert_eq!(http_stopped2.get("numwant").map(|s| s.as_str()), Some("0"));
    assert_eq!(http_stopped2.get("key"), Some(&http_key2));
    assert_eq!(http_stopped2.get("downloaded"), Some(&total_str));
    assert_eq!(http_stopped2.get("left").map(|s| s.as_str()), Some("0"));

    let udp_stopped2 = udp_recs.lock().last().unwrap().clone();
    assert_eq!(udp_stopped2.event, UDP_EVENT_STOPPED);
    assert_eq!(udp_stopped2.num_want, 0);
    assert_eq!(udp_stopped2.key, udp_key2);
    assert_eq!(udp_stopped2.downloaded, total_bytes);
    assert_eq!(udp_stopped2.left, 0);

    client.stop().await;
    seeder.stop().await;
    http_cancel.cancel();
    udp_cancel.cancel();
}

#[tokio::test(flavor = "multi_thread")]
async fn test_e2e_tracker_lifecycle_delete_paused_no_duplicate_stopped() {
    setup_test_logging();
    let (_seeder, seeder_addr, torrent_bytes, _info_hash, _total_bytes, _seeder_dir) =
        make_seeder_and_torrent().await;
    let (http_url, http_reqs, http_cancel) = spawn_http_tracker(Some(seeder_addr), None, false).await;

    let client_dir = tempfile::TempDir::with_prefix("rqbit_tr_del_paused").unwrap();
    let client = make_client_session(client_dir.path()).await;

    let (id, handle) = match client
        .add_torrent(
            AddTorrent::TorrentFileBytes(torrent_bytes),
            Some(AddTorrentOptions {
                trackers: Some(vec![http_url]),
                ..Default::default()
            }),
        )
        .await
        .unwrap()
    {
        AddTorrentResponse::Added(id, h) => (id, h),
        _ => panic!("expected Added"),
    };

    wait_for(
        || {
            http_reqs
                .lock()
                .iter()
                .any(|r| r.get("event").map(|s| s.as_str()) == Some("started"))
        },
        "started announce",
    )
    .await;

    client.pause(&handle).await.unwrap();
    let stopped_after_pause = http_reqs
        .lock()
        .iter()
        .filter(|r| r.get("event").map(|s| s.as_str()) == Some("stopped"))
        .count();
    assert_eq!(stopped_after_pause, 1);

    client.delete(id.into(), false).await.unwrap();
    let stopped_after_delete = http_reqs
        .lock()
        .iter()
        .filter(|r| r.get("event").map(|s| s.as_str()) == Some("stopped"))
        .count();
    assert_eq!(stopped_after_delete, 1);

    client.stop().await;
    http_cancel.cancel();
}

#[tokio::test(flavor = "multi_thread")]
async fn test_e2e_tracker_lifecycle_session_stop_http_udp_and_hanging() {
    setup_test_logging();
    let (_seeder, _seeder_addr, torrent_bytes, _info_hash, _total_bytes, _seeder_dir) =
        make_seeder_and_torrent().await;

    // 1. Live HTTP + UDP trackers both receive stopped during Session::stop().
    let (http_url, http_reqs, http_cancel) = spawn_http_tracker(None, None, false).await;
    let (udp_url, udp_recs, udp_cancel) = spawn_udp_tracker(None, false).await;

    let client_dir = tempfile::TempDir::with_prefix("rqbit_tr_stop").unwrap();
    let client = make_client_session(client_dir.path()).await;

    client
        .add_torrent(
            AddTorrent::TorrentFileBytes(torrent_bytes.clone()),
            Some(AddTorrentOptions {
                trackers: Some(vec![http_url, udp_url]),
                ..Default::default()
            }),
        )
        .await
        .unwrap();

    wait_for(
        || http_reqs.lock().len() >= 1 && udp_recs.lock().len() >= 1,
        "started on HTTP and UDP",
    )
    .await;

    client.stop().await;
    assert!(
        http_reqs
            .lock()
            .iter()
            .any(|r| r.get("event").map(|s| s.as_str()) == Some("stopped"))
    );
    assert!(
        udp_recs
            .lock()
            .iter()
            .any(|r| r.event == UDP_EVENT_STOPPED && r.num_want == 0)
    );

    // 2. Hanging trackers do not stall Session::stop() indefinitely.
    let (hang_http_url, hang_http_reqs, hang_http_cancel) = spawn_http_tracker(None, None, true).await;
    let (hang_udp_url, hang_udp_recs, hang_udp_cancel) = spawn_udp_tracker(None, true).await;

    let client_dir2 = tempfile::TempDir::with_prefix("rqbit_tr_stop_hang").unwrap();
    let client2 = make_client_session(client_dir2.path()).await;
    client2
        .add_torrent(
            AddTorrent::TorrentFileBytes(torrent_bytes),
            Some(AddTorrentOptions {
                trackers: Some(vec![hang_http_url, hang_udp_url]),
                ..Default::default()
            }),
        )
        .await
        .unwrap();

    wait_for(
        || hang_http_reqs.lock().len() >= 1 && hang_udp_recs.lock().len() >= 1,
        "started on hanging HTTP and UDP",
    )
    .await;

    let t0 = Instant::now();
    client2.stop().await;
    assert!(
        t0.elapsed() < Duration::from_secs(6),
        "Session::stop() took too long: {:?}",
        t0.elapsed()
    );
    assert!(
        hang_http_reqs
            .lock()
            .iter()
            .any(|r| r.get("event").map(|s| s.as_str()) == Some("stopped"))
    );
    assert!(
        hang_udp_recs
            .lock()
            .iter()
            .any(|r| r.event == UDP_EVENT_STOPPED)
    );

    http_cancel.cancel();
    udp_cancel.cancel();
    hang_http_cancel.cancel();
    hang_udp_cancel.cancel();
}

#[tokio::test(flavor = "multi_thread")]
async fn test_e2e_tracker_lifecycle_magnet_preserves_key_and_list_only_stops() {
    setup_test_logging();
    let (seeder, seeder_addr, _torrent_bytes, info_hash, total_bytes, _seeder_dir) =
        make_seeder_and_torrent().await;
    let total_str = total_bytes.to_string();

    // 1. list_only: false carries exact key from resolve_magnet through completed and stopped.
    let (http_url, http_reqs, http_cancel) =
        spawn_http_tracker(Some(seeder_addr), Some(b"mag-tid"), false).await;
    let magnet = Magnet::from_id20(info_hash, vec![http_url], None).to_string();

    let client_dir = tempfile::TempDir::with_prefix("rqbit_tr_mag").unwrap();
    let client = make_client_session(client_dir.path()).await;

    let handle = match client
        .add_torrent(
            AddTorrent::Url(magnet.into()),
            Some(AddTorrentOptions {
                list_only: false,
                ..Default::default()
            }),
        )
        .await
        .unwrap()
    {
        AddTorrentResponse::Added(_, h) => h,
        _ => panic!("expected Added"),
    };

    tokio::time::timeout(Duration::from_secs(10), handle.wait_until_completed())
        .await
        .unwrap()
        .unwrap();
    wait_for(
        || {
            http_reqs
                .lock()
                .iter()
                .any(|r| r.get("event").map(|s| s.as_str()) == Some("completed"))
        },
        "completed announce after magnet resolve",
    )
    .await;

    client.pause(&handle).await.unwrap();

    let reqs = http_reqs.lock().clone();
    let started: Vec<_> = reqs
        .iter()
        .filter(|r| r.get("event").map(|s| s.as_str()) == Some("started"))
        .collect();
    assert_eq!(started.len(), 1, "expected exactly one started: {reqs:?}");
    let key = started[0].get("key").unwrap().clone();
    let completed: Vec<_> = reqs
        .iter()
        .filter(|r| r.get("event").map(|s| s.as_str()) == Some("completed"))
        .collect();
    assert_eq!(completed.len(), 1);
    assert_eq!(completed[0].get("key"), Some(&key));
    let stopped = reqs.last().unwrap();
    assert_eq!(stopped.get("event").map(|s| s.as_str()), Some("stopped"));
    assert_eq!(stopped.get("key"), Some(&key));
    assert_eq!(stopped.get("numwant").map(|s| s.as_str()), Some("0"));
    assert_eq!(stopped.get("trackerid").map(|s| s.as_str()), Some("mag-tid"));
    assert_eq!(stopped.get("downloaded"), Some(&total_str));
    assert_eq!(stopped.get("left").map(|s| s.as_str()), Some("0"));

    // 2. list_only: true sends best-effort stopped without blocking on a hanging tracker.
    let (hang_url, hang_reqs, hang_cancel) =
        spawn_http_tracker(Some(seeder_addr), None, true).await;
    let magnet_list = Magnet::from_id20(info_hash, vec![hang_url], None).to_string();

    let t0 = Instant::now();
    let res = client
        .add_torrent(
            AddTorrent::Url(magnet_list.into()),
            Some(AddTorrentOptions {
                list_only: true,
                ..Default::default()
            }),
        )
        .await
        .unwrap();
    assert!(matches!(res, AddTorrentResponse::ListOnly(_)));
    assert!(
        t0.elapsed() < Duration::from_secs(2),
        "list_only blocked on hanging stopped tracker: {:?}",
        t0.elapsed()
    );

    wait_for(
        || {
            hang_reqs
                .lock()
                .iter()
                .any(|r| r.get("event").map(|s| s.as_str()) == Some("stopped"))
        },
        "best-effort stopped for list_only magnet",
    )
    .await;

    client.stop().await;
    seeder.stop().await;
    http_cancel.cancel();
    hang_cancel.cancel();
}
