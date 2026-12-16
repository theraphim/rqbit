use std::{
    any::TypeId,
    collections::HashSet,
    io::IoSlice,
    net::Ipv4Addr,
    ops::Range,
    path::{Path, PathBuf},
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    time::Duration,
};

use anyhow::{Context, bail};
use bytes::Bytes;
use librqbit_core::{Id20, lengths::ValidPieceIndex};
use parking_lot::{Condvar, Mutex};
use tempfile::TempDir;
use tokio::{sync::Notify, time::timeout};

use crate::{
    AddTorrent, AddTorrentOptions, CreateTorrentOptions, ListenerOptions, ManagedTorrentShared,
    Session, SessionOptions, SessionPersistenceConfig,
    bitv_factory::CheckProgress,
    create_torrent,
    spawn_utils::BlockingSpawner,
    storage::{
        BoxStorageFactory, StorageFactory, StorageFactoryExt, TorrentStorage,
        filesystem::FilesystemStorageFactory,
    },
    tests::{
        fake_peer::{BLOCK, FakePeer, PIECE_LEN, peer_id, run},
        test_util::{create_default_random_dir_with_torrents, wait_until},
    },
    torrent_state::{ManagedTorrentHandle, TorrentMetadata, initializing::MAX_FASTRESUME_CHECKS},
};

struct TestTorrentFixture {
    data_dir: TempDir,
    persistence_dir: TempDir,
    torrent_bytes: Bytes,
    info_hash: Id20,
}

async fn create_test_torrent(
    piece_len: u32,
    total_pieces: u32,
    prefix: &str,
) -> anyhow::Result<TestTorrentFixture> {
    let total_len = (piece_len * total_pieces) as usize;
    let data_dir = create_default_random_dir_with_torrents(1, total_len, Some(prefix));
    let persistence_dir = TempDir::with_prefix(format!("{prefix}_persist"))?;
    let torrent = create_torrent(
        data_dir.path(),
        CreateTorrentOptions {
            piece_length: Some(piece_len),
            ..Default::default()
        },
        &BlockingSpawner::new(1),
    )
    .await?;
    let torrent_bytes = torrent.as_bytes()?;
    let info_hash = torrent.info_hash();
    Ok(TestTorrentFixture {
        data_dir,
        persistence_dir,
        torrent_bytes,
        info_hash,
    })
}

async fn add_local_torrent(
    session: &Arc<Session>,
    torrent_bytes: Bytes,
    output_folder: &Path,
) -> anyhow::Result<ManagedTorrentHandle> {
    session
        .add_torrent(
            AddTorrent::from_bytes(torrent_bytes),
            Some(AddTorrentOptions {
                paused: false,
                output_folder: Some(output_folder.to_str().unwrap().to_owned()),
                overwrite: true,
                ..Default::default()
            }),
        )
        .await?
        .into_handle()
        .context("into_handle")
}

#[tokio::test(flavor = "multi_thread")]
async fn test_uploaded_bytes_persisted_across_pause_and_restart() -> anyhow::Result<()> {
    run(async {
        let data_dir =
            create_default_random_dir_with_torrents(1, (PIECE_LEN * 4) as usize, Some("rqbit_up"));
        let persistence_dir = TempDir::with_prefix("rqbit_up_persist")?;

        let torrent = create_torrent(
            data_dir.path(),
            CreateTorrentOptions {
                piece_length: Some(PIECE_LEN),
                ..Default::default()
            },
            &BlockingSpawner::new(1),
        )
        .await?;
        let torrent_bytes = torrent.as_bytes()?;
        let info_hash = torrent.info_hash();

        let make_opts = || SessionOptions {
            dht: None,
            persistence: Some(SessionPersistenceConfig::Json {
                folder: Some(persistence_dir.path().to_path_buf()),
            }),
            fastresume: true,
            listen: Some(ListenerOptions {
                listen_addr: (Ipv4Addr::LOCALHOST, 0).into(),
                ipv4_only: true,
                ..Default::default()
            }),
            ipv4_only: true,
            disable_local_service_discovery: true,
            ..Default::default()
        };

        let session = Session::new_with_opts(data_dir.path().to_path_buf(), make_opts()).await?;
        let handle = session
            .add_torrent(
                AddTorrent::from_bytes(torrent_bytes),
                Some(AddTorrentOptions {
                    paused: false,
                    output_folder: Some(data_dir.path().to_str().unwrap().to_owned()),
                    overwrite: true,
                    ..Default::default()
                }),
            )
            .await?
            .into_handle()
            .context("into_handle")?;
        let id = handle.id();

        timeout(Duration::from_secs(20), handle.wait_until_completed()).await??;
        let addr = session.listen_addr().context("missing listen_addr")?;

        // 1. Download 1 block from the seeder.
        let mut peer1 = FakePeer::connect(addr, info_hash, &peer_id(b"-FK0001-")).await?;
        peer1.interested().await?;
        peer1.request(0, 0, BLOCK).await?;
        let pieces = peer1.expect_pieces(1, Duration::from_secs(10)).await?;
        assert_eq!(pieces.len(), 1);
        drop(peer1);

        let block_u64 = u64::from(BLOCK);
        wait_until(
            || {
                let got = handle.stats().uploaded_bytes;
                if got != block_u64 {
                    bail!("expected uploaded_bytes={block_u64}, got {got}");
                }
                Ok(())
            },
            Duration::from_secs(2),
        )
        .await?;
        assert_eq!(handle.live().unwrap().get_uploaded_bytes(), block_u64);
        assert_eq!(
            handle.live().unwrap().get_session_uploaded_bytes(),
            block_u64
        );

        // 2. Pause: cumulative uploaded_bytes remains reported while paused.
        session.pause(&handle).await?;
        assert_eq!(handle.stats().uploaded_bytes, block_u64);

        // 3. Unpause: cumulative total preserved, session delta starts at 0.
        session.unpause(&handle).await?;
        timeout(Duration::from_secs(20), handle.wait_until_completed()).await??;
        assert_eq!(handle.stats().uploaded_bytes, block_u64);
        assert_eq!(handle.live().unwrap().get_session_uploaded_bytes(), 0);

        // 4. Download a 2nd block after unpause.
        let mut peer2 = FakePeer::connect(addr, info_hash, &peer_id(b"-FK0002-")).await?;
        peer2.interested().await?;
        peer2.request(1, 0, BLOCK).await?;
        let pieces = peer2.expect_pieces(1, Duration::from_secs(10)).await?;
        assert_eq!(pieces.len(), 1);
        drop(peer2);

        wait_until(
            || {
                let got = handle.stats().uploaded_bytes;
                if got != 2 * block_u64 {
                    bail!("expected uploaded_bytes={}, got {got}", 2 * block_u64);
                }
                Ok(())
            },
            Duration::from_secs(2),
        )
        .await?;
        assert_eq!(handle.live().unwrap().get_uploaded_bytes(), 2 * block_u64);
        assert_eq!(
            handle.live().unwrap().get_session_uploaded_bytes(),
            block_u64
        );

        // 5. Stop and drop the session, then restore from the same persistence folder.
        session.stop().await;
        drop(handle);
        drop(session);

        let session2 = Session::new_with_opts(data_dir.path().to_path_buf(), make_opts()).await?;
        let restored = session2
            .get(id.into())
            .context("restored torrent missing from session")?;
        assert!(
            !restored.is_paused(),
            "running torrent should not be persisted as paused on stop"
        );
        timeout(Duration::from_secs(20), restored.wait_until_completed()).await??;

        assert_eq!(restored.stats().uploaded_bytes, 2 * block_u64);
        assert_eq!(restored.live().unwrap().get_uploaded_bytes(), 2 * block_u64);
        assert_eq!(restored.live().unwrap().get_session_uploaded_bytes(), 0);

        // 6. Download a 3rd block after restart.
        let addr2 = session2.listen_addr().context("missing listen_addr2")?;
        let mut peer3 = FakePeer::connect(addr2, info_hash, &peer_id(b"-FK0003-")).await?;
        peer3.interested().await?;
        peer3.request(2, 0, BLOCK).await?;
        let pieces = peer3.expect_pieces(1, Duration::from_secs(10)).await?;
        assert_eq!(pieces.len(), 1);
        drop(peer3);

        wait_until(
            || {
                let got = restored.stats().uploaded_bytes;
                if got != 3 * block_u64 {
                    bail!("expected uploaded_bytes={}, got {got}", 3 * block_u64);
                }
                Ok(())
            },
            Duration::from_secs(2),
        )
        .await?;
        assert_eq!(restored.live().unwrap().get_uploaded_bytes(), 3 * block_u64);
        assert_eq!(
            restored.live().unwrap().get_session_uploaded_bytes(),
            block_u64
        );

        session2.stop().await;
        Ok(())
    })
    .await
}

struct CheckGate {
    target_abs_offset: u64,
    triggered: AtomicBool,
    reached: Notify,
    released: (Mutex<bool>, Condvar),
}

impl CheckGate {
    fn new(target_abs_offset: u64) -> Arc<Self> {
        Arc::new(Self {
            target_abs_offset,
            triggered: AtomicBool::new(false),
            reached: Notify::new(),
            released: (Mutex::new(false), Condvar::new()),
        })
    }

    async fn wait_reached(&self) {
        loop {
            let notified = self.reached.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            if self.triggered.load(Ordering::Acquire) {
                return;
            }
            notified.await;
        }
    }

    fn release(&self) {
        let mut released = self.released.0.lock();
        *released = true;
        self.released.1.notify_all();
    }
}

#[derive(Default)]
struct ReadTracker {
    reads: Mutex<Vec<Range<u64>>>,
    gate: Option<Arc<CheckGate>>,
}

impl ReadTracker {
    fn with_gate(gate: Option<Arc<CheckGate>>) -> Arc<Self> {
        Arc::new(Self {
            reads: Mutex::new(Vec::new()),
            gate,
        })
    }

    fn reads(&self) -> Vec<Range<u64>> {
        self.reads.lock().clone()
    }

    fn clear_reads(&self) {
        self.reads.lock().clear();
    }

    fn min_read_offset(&self) -> Option<u64> {
        self.reads.lock().iter().map(|r| r.start).min()
    }
}

#[derive(Clone)]
struct TrackingStorageFactory {
    inner: FilesystemStorageFactory,
    tracker: Arc<ReadTracker>,
}

impl TrackingStorageFactory {
    fn new(tracker: Arc<ReadTracker>) -> Self {
        Self {
            inner: FilesystemStorageFactory::default(),
            tracker,
        }
    }
}

impl StorageFactory for TrackingStorageFactory {
    type Storage = TrackingStorage<Box<dyn TorrentStorage>>;

    fn create(
        &self,
        shared: &ManagedTorrentShared,
        metadata: &TorrentMetadata,
    ) -> anyhow::Result<Self::Storage> {
        Ok(TrackingStorage {
            inner: Box::new(self.inner.create(shared, metadata)?),
            tracker: self.tracker.clone(),
            file_offsets: Arc::new(Vec::new()),
        })
    }

    fn is_type_id(&self, type_id: TypeId) -> bool {
        self.inner.is_type_id(type_id)
    }

    fn clone_box(&self) -> BoxStorageFactory {
        self.clone().boxed()
    }
}

struct TrackingStorage<U> {
    inner: U,
    tracker: Arc<ReadTracker>,
    file_offsets: Arc<Vec<u64>>,
}

impl<U: TorrentStorage> TorrentStorage for TrackingStorage<U> {
    fn init(
        &mut self,
        shared: &ManagedTorrentShared,
        metadata: &TorrentMetadata,
    ) -> anyhow::Result<()> {
        self.inner.init(shared, metadata)?;
        self.file_offsets = Arc::new(
            metadata
                .file_infos
                .iter()
                .map(|fi| fi.offset_in_torrent)
                .collect(),
        );
        Ok(())
    }

    fn pread_exact(&self, file_id: usize, offset: u64, buf: &mut [u8]) -> anyhow::Result<()> {
        let abs_start = self.file_offsets.get(file_id).copied().unwrap_or(0) + offset;
        let abs_end = abs_start + buf.len() as u64;
        self.tracker.reads.lock().push(abs_start..abs_end);

        if let Some(gate) = &self.tracker.gate
            && abs_start >= gate.target_abs_offset
            && !gate.triggered.swap(true, Ordering::AcqRel)
        {
            gate.reached.notify_waiters();
            let mut released = gate.released.0.lock();
            if !*released {
                let _ = gate
                    .released
                    .1
                    .wait_for(&mut released, Duration::from_secs(10));
            }
        }

        self.inner.pread_exact(file_id, offset, buf)
    }

    fn pwrite_all(&self, file_id: usize, offset: u64, buf: &[u8]) -> anyhow::Result<()> {
        self.inner.pwrite_all(file_id, offset, buf)
    }

    fn pwrite_all_vectored(
        &self,
        file_id: usize,
        offset: u64,
        bufs: [IoSlice<'_>; 2],
    ) -> anyhow::Result<usize> {
        self.inner.pwrite_all_vectored(file_id, offset, bufs)
    }

    fn remove_file(&self, file_id: usize, filename: &Path) -> anyhow::Result<()> {
        self.inner.remove_file(file_id, filename)
    }

    fn remove_directory_if_empty(&self, path: &Path) -> anyhow::Result<()> {
        self.inner.remove_directory_if_empty(path)
    }

    fn ensure_file_length(&self, file_id: usize, length: u64) -> anyhow::Result<()> {
        self.inner.ensure_file_length(file_id, length)
    }

    fn take(&self) -> anyhow::Result<Box<dyn TorrentStorage>> {
        Ok(Box::new(TrackingStorage {
            inner: self.inner.take()?,
            tracker: self.tracker.clone(),
            file_offsets: self.file_offsets.clone(),
        }))
    }

    fn on_piece_completed(&self, piece_index: ValidPieceIndex) -> anyhow::Result<()> {
        self.inner.on_piece_completed(piece_index)
    }
}

fn check_progress_path(persistence_dir: &Path, info_hash: &librqbit_core::Id20) -> PathBuf {
    persistence_dir.join(format!("{}.check_progress", info_hash.as_string()))
}

fn bitv_path(persistence_dir: &Path, info_hash: &librqbit_core::Id20) -> PathBuf {
    persistence_dir.join(format!("{info_hash:?}.bitv"))
}

#[tokio::test(flavor = "multi_thread")]
async fn test_resumable_initial_check_across_session_stop_and_fastresume() -> anyhow::Result<()> {
    run(async {
        const TEST_PIECE_LEN: u32 = 16 * 1024;
        const TOTAL_PIECES: u32 = 80;
        let total_len = (TEST_PIECE_LEN * TOTAL_PIECES) as usize;
        let fixture = create_test_torrent(TEST_PIECE_LEN, TOTAL_PIECES, "rqbit_chk_stop").await?;
        let cp_path = check_progress_path(fixture.persistence_dir.path(), &fixture.info_hash);
        let bv_path = bitv_path(fixture.persistence_dir.path(), &fixture.info_hash);

        let make_opts = |tracker: Arc<ReadTracker>| SessionOptions {
            dht: None,
            persistence: Some(SessionPersistenceConfig::Json {
                folder: Some(fixture.persistence_dir.path().to_path_buf()),
            }),
            fastresume: true,
            disable_trackers: true,
            disable_local_service_discovery: true,
            default_storage_factory: Some(TrackingStorageFactory::new(tracker).boxed()),
            ..Default::default()
        };

        // 1. Start session1, gate check after reading >= 3 pieces (pauses before piece 4).
        let gate = CheckGate::new(u64::from(TEST_PIECE_LEN) * 3);
        let tracker1 = ReadTracker::with_gate(Some(gate.clone()));
        let session1 =
            Session::new_with_opts(fixture.data_dir.path().to_path_buf(), make_opts(tracker1))
                .await?;
        let handle = add_local_torrent(
            &session1,
            fixture.torrent_bytes.clone(),
            fixture.data_dir.path(),
        )
        .await?;
        let id = handle.id();

        timeout(Duration::from_secs(10), gate.wait_reached()).await?;
        let init = handle.initializing().context("expected initializing state")?;

        let stop_task = tokio::spawn({
            let s = session1.clone();
            async move {
                s.stop().await;
            }
        });

        wait_until(
            || {
                if !init.is_pause_requested() {
                    bail!("pause not yet requested by session.stop()");
                }
                Ok(())
            },
            Duration::from_secs(5),
        )
        .await?;
        gate.release();

        timeout(Duration::from_secs(10), stop_task).await??;
        drop(init);
        drop(handle);
        drop(session1);

        assert!(cp_path.exists(), "expected .check_progress after stop()");
        assert!(!bv_path.exists(), "did not expect .bitv before check completed");
        let saved_cp = CheckProgress::from_bytes(&std::fs::read(&cp_path)?)
            .context("invalid .check_progress")?;
        assert!(
            saved_cp.next_piece >= 2 && saved_cp.next_piece < TOTAL_PIECES,
            "unexpected checkpoint next_piece={}",
            saved_cp.next_piece
        );
        let checkpoint_offset = u64::from(saved_cp.next_piece) * u64::from(TEST_PIECE_LEN);

        // 2. Restart session2: verify resume skips checkpointed pieces and removes .check_progress.
        let tracker2 = ReadTracker::with_gate(None);
        let session2 = Session::new_with_opts(
            fixture.data_dir.path().to_path_buf(),
            make_opts(tracker2.clone()),
        )
        .await?;
        let restored2 = session2.get(id.into()).context("restored2 missing")?;
        assert!(!restored2.is_paused());
        timeout(Duration::from_secs(20), restored2.wait_until_completed()).await??;

        let stats2 = restored2.stats();
        assert!(stats2.finished);
        assert_eq!(stats2.progress_bytes, total_len as u64);
        assert_eq!(stats2.total_bytes, total_len as u64);

        let min_read_2 = tracker2
            .min_read_offset()
            .context("session2 should have read remaining pieces")?;
        assert!(
            min_read_2 >= checkpoint_offset,
            "session2 re-read earlier piece bytes: min_read_2={min_read_2} < checkpoint_offset={checkpoint_offset}"
        );
        assert!(
            !cp_path.exists(),
            "expected .check_progress to be removed after check completed"
        );
        assert!(bv_path.exists(), "expected .bitv to exist after check completed");

        session2.stop().await;
        drop(restored2);
        drop(session2);

        // 3. Restart session3: verify fastresume does not read more than MAX_FASTRESUME_CHECKS pieces.
        let tracker3 = ReadTracker::with_gate(None);
        let session3 = Session::new_with_opts(
            fixture.data_dir.path().to_path_buf(),
            make_opts(tracker3.clone()),
        )
        .await?;
        let restored3 = session3.get(id.into()).context("restored3 missing")?;
        timeout(Duration::from_secs(20), restored3.wait_until_completed()).await??;
        assert!(restored3.stats().finished);

        let pieces_read_3: HashSet<u32> = tracker3
            .reads()
            .into_iter()
            .map(|r| u32::try_from(r.start / u64::from(TEST_PIECE_LEN)).unwrap())
            .collect();
        assert!(!pieces_read_3.is_empty(), "expected fastresume validation reads");
        assert!(
            pieces_read_3.len() <= MAX_FASTRESUME_CHECKS,
            "fastresume read too many pieces: {} > {}",
            pieces_read_3.len(),
            MAX_FASTRESUME_CHECKS
        );

        session3.stop().await;
        Ok(())
    })
    .await
}

#[tokio::test(flavor = "multi_thread")]
async fn test_resumable_initial_check_manual_pause_and_unpause() -> anyhow::Result<()> {
    run(async {
        const TEST_PIECE_LEN: u32 = 16 * 1024;
        const TOTAL_PIECES: u32 = 16;
        let total_len = (TEST_PIECE_LEN * TOTAL_PIECES) as usize;
        let fixture = create_test_torrent(TEST_PIECE_LEN, TOTAL_PIECES, "rqbit_chk_pause").await?;
        let cp_path = check_progress_path(fixture.persistence_dir.path(), &fixture.info_hash);
        let bv_path = bitv_path(fixture.persistence_dir.path(), &fixture.info_hash);

        let gate = CheckGate::new(u64::from(TEST_PIECE_LEN) * 3);
        let tracker = ReadTracker::with_gate(Some(gate.clone()));

        let session = Session::new_with_opts(
            fixture.data_dir.path().to_path_buf(),
            SessionOptions {
                dht: None,
                persistence: Some(SessionPersistenceConfig::Json {
                    folder: Some(fixture.persistence_dir.path().to_path_buf()),
                }),
                fastresume: true,
                disable_trackers: true,
                disable_local_service_discovery: true,
                default_storage_factory: Some(TrackingStorageFactory::new(tracker.clone()).boxed()),
                ..Default::default()
            },
        )
        .await?;

        let handle =
            add_local_torrent(&session, fixture.torrent_bytes, fixture.data_dir.path()).await?;

        timeout(Duration::from_secs(10), gate.wait_reached()).await?;
        let init = handle.initializing().context("expected initializing state")?;

        session.pause(&handle).await?;
        assert!(init.is_pause_requested());
        gate.release();

        timeout(Duration::from_secs(10), init.wait_check_finished()).await?;
        drop(init);

        assert!(cp_path.exists(), "expected .check_progress after manual pause");
        let saved_cp = CheckProgress::from_bytes(&std::fs::read(&cp_path)?)
            .context("invalid .check_progress")?;
        assert!(
            saved_cp.next_piece >= 2 && saved_cp.next_piece < TOTAL_PIECES,
            "unexpected checkpoint next_piece={}",
            saved_cp.next_piece
        );
        let checkpoint_offset = u64::from(saved_cp.next_piece) * u64::from(TEST_PIECE_LEN);

        tracker.clear_reads();
        session.unpause(&handle).await?;
        timeout(Duration::from_secs(20), handle.wait_until_completed()).await??;

        let stats = handle.stats();
        assert!(stats.finished);
        assert_eq!(stats.progress_bytes, total_len as u64);

        let min_read_after_unpause = tracker
            .min_read_offset()
            .context("expected reads after unpause")?;
        assert!(
            min_read_after_unpause >= checkpoint_offset,
            "unpause re-read earlier piece bytes: min_read={min_read_after_unpause} < checkpoint_offset={checkpoint_offset}"
        );
        assert!(!cp_path.exists());
        assert!(bv_path.exists());

        session.stop().await;
        Ok(())
    })
    .await
}
