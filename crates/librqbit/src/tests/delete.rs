use std::{
    path::{Path, PathBuf},
    sync::{
        Arc,
        atomic::{AtomicBool, AtomicUsize, Ordering},
        mpsc,
    },
    thread::ThreadId,
    time::Duration,
};

use parking_lot::Mutex;

use crate::{
    AddTorrent, AddTorrentOptions, Error, Session, SessionOptions,
    create_torrent,
    spawn_utils::BlockingSpawner,
    storage::{
        BoxStorageFactory, StorageFactory, StorageFactoryExt, TorrentStorage,
        filesystem::FilesystemStorageFactory,
    },
    tests::test_util::{create_new_file_with_random_content, wait_until},
    torrent_state::{ManagedTorrentShared, TorrentMetadata},
};

struct ControlledStorageState {
    entered_remove_tx: Mutex<Option<tokio::sync::oneshot::Sender<ThreadId>>>,
    release_remove_rx: Mutex<Option<mpsc::Receiver<()>>>,
    remove_done_tx: Mutex<Option<tokio::sync::oneshot::Sender<()>>>,
    drop_tx: Mutex<Option<tokio::sync::oneshot::Sender<ThreadId>>>,
    remove_file_calls: AtomicUsize,
    create_calls: AtomicUsize,
    dropped: AtomicBool,
    remove_completed: AtomicBool,
}

impl ControlledStorageState {
    fn new(
        entered_remove_tx: Option<tokio::sync::oneshot::Sender<ThreadId>>,
        release_remove_rx: Option<mpsc::Receiver<()>>,
        remove_done_tx: Option<tokio::sync::oneshot::Sender<()>>,
        drop_tx: Option<tokio::sync::oneshot::Sender<ThreadId>>,
    ) -> Arc<Self> {
        Arc::new(Self {
            entered_remove_tx: Mutex::new(entered_remove_tx),
            release_remove_rx: Mutex::new(release_remove_rx),
            remove_done_tx: Mutex::new(remove_done_tx),
            drop_tx: Mutex::new(drop_tx),
            remove_file_calls: AtomicUsize::new(0),
            create_calls: AtomicUsize::new(0),
            dropped: AtomicBool::new(false),
            remove_completed: AtomicBool::new(false),
        })
    }
}

#[derive(Clone)]
struct ControlledStorageFactory {
    state: Arc<ControlledStorageState>,
}

impl StorageFactory for ControlledStorageFactory {
    type Storage = ControlledStorage;

    fn create(
        &self,
        _shared: &ManagedTorrentShared,
        _metadata: &TorrentMetadata,
    ) -> anyhow::Result<Self::Storage> {
        self.state.create_calls.fetch_add(1, Ordering::SeqCst);
        Ok(ControlledStorage {
            state: Mutex::new(Some(self.state.clone())),
        })
    }

    fn clone_box(&self) -> BoxStorageFactory {
        self.clone().boxed()
    }
}

struct ControlledStorage {
    state: Mutex<Option<Arc<ControlledStorageState>>>,
}

impl Drop for ControlledStorage {
    fn drop(&mut self) {
        if let Some(state) = self.state.get_mut().take() {
            state.dropped.store(true, Ordering::SeqCst);
            if let Some(tx) = state.drop_tx.lock().take() {
                let _ = tx.send(std::thread::current().id());
            }
        }
    }
}

impl TorrentStorage for ControlledStorage {
    fn init(
        &mut self,
        _shared: &ManagedTorrentShared,
        _metadata: &TorrentMetadata,
    ) -> anyhow::Result<()> {
        Ok(())
    }

    fn pread_exact(&self, _file_id: usize, _offset: u64, buf: &mut [u8]) -> anyhow::Result<()> {
        buf.fill(0);
        Ok(())
    }

    fn pwrite_all(&self, _file_id: usize, _offset: u64, _buf: &[u8]) -> anyhow::Result<()> {
        Ok(())
    }

    fn remove_file(&self, _file_id: usize, _filename: &Path) -> anyhow::Result<()> {
        let Some(state) = self.state.lock().clone() else {
            return Ok(());
        };
        state.remove_file_calls.fetch_add(1, Ordering::SeqCst);
        if let Some(tx) = state.entered_remove_tx.lock().take() {
            let _ = tx.send(std::thread::current().id());
        }
        if let Some(rx) = state.release_remove_rx.lock().take() {
            rx.recv_timeout(Duration::from_secs(5))
                .expect("timed out waiting to release blocked remove_file");
        }
        state.remove_completed.store(true, Ordering::SeqCst);
        if let Some(tx) = state.remove_done_tx.lock().take() {
            let _ = tx.send(());
        }
        Ok(())
    }

    fn remove_directory_if_empty(&self, _path: &Path) -> anyhow::Result<()> {
        Ok(())
    }

    fn ensure_file_length(&self, _file_id: usize, _length: u64) -> anyhow::Result<()> {
        Ok(())
    }

    fn take(&self) -> anyhow::Result<Box<dyn TorrentStorage>> {
        Ok(Box::new(Self {
            state: Mutex::new(self.state.lock().take()),
        }))
    }
}

async fn make_session(output_folder: &Path) -> Arc<Session> {
    Session::new_with_opts(
        output_folder.to_path_buf(),
        SessionOptions {
            dht: None,
            listen: None,
            disable_trackers: true,
            disable_local_service_discovery: true,
            ..Default::default()
        },
    )
    .await
    .unwrap()
}

async fn make_single_file_torrent_bytes(dir: &Path) -> bytes::Bytes {
    create_new_file_with_random_content(&dir.join("file.bin"), 4096);
    create_torrent(
        dir,
        crate::CreateTorrentOptions {
            piece_length: Some(16384),
            ..Default::default()
        },
        &BlockingSpawner::new(1),
    )
    .await
    .unwrap()
    .as_bytes()
    .unwrap()
}

async fn make_nested_multifile_torrent_bytes(dir: &Path) -> bytes::Bytes {
    let sub = dir.join("sub");
    let deep = sub.join("deep");
    std::fs::create_dir_all(&deep).unwrap();
    create_new_file_with_random_content(&sub.join("a.bin"), 2048);
    create_new_file_with_random_content(&deep.join("b.bin"), 2048);
    create_torrent(
        dir,
        crate::CreateTorrentOptions {
            piece_length: Some(16384),
            ..Default::default()
        },
        &BlockingSpawner::new(1),
    )
    .await
    .unwrap()
    .as_bytes()
    .unwrap()
}

#[tokio::test(flavor = "current_thread")]
async fn test_delete_nonblocking_on_current_thread_runtime() {
    let tmp = tempfile::tempdir().unwrap();
    let src = tempfile::tempdir().unwrap();
    let torrent_bytes = make_single_file_torrent_bytes(src.path()).await;

    let session = make_session(tmp.path()).await;
    let main_thread = std::thread::current().id();

    let (entered_tx, entered_rx) = tokio::sync::oneshot::channel();
    let (release_tx, release_rx) = mpsc::channel();
    let state = ControlledStorageState::new(Some(entered_tx), Some(release_rx), None, None);

    let handle = session
        .add_torrent(
            AddTorrent::TorrentFileBytes(torrent_bytes),
            Some(AddTorrentOptions {
                paused: true,
                storage_factory: Some(ControlledStorageFactory { state: state.clone() }.boxed()),
                ..Default::default()
            }),
        )
        .await
        .unwrap()
        .into_handle()
        .unwrap();
    let id = handle.id();
    drop(handle);

    let delete_task = {
        let session = session.clone();
        tokio::spawn(async move { session.delete(id.into(), true).await })
    };

    let remove_thread = tokio::time::timeout(Duration::from_secs(5), entered_rx)
        .await
        .expect("remove_file did not start")
        .unwrap();
    assert_ne!(remove_thread, main_thread);

    // Confirm the single-threaded runtime stays responsive while remove_file is blocked.
    tokio::time::sleep(Duration::from_millis(20)).await;
    let count = session.with_torrents(|iter| iter.count());
    assert_eq!(count, 0);

    release_tx.send(()).unwrap();
    delete_task.await.unwrap().unwrap();
    assert!(state.remove_completed.load(Ordering::SeqCst));
}

#[tokio::test(flavor = "current_thread")]
async fn test_delete_detaches_on_future_cancellation() {
    let tmp = tempfile::tempdir().unwrap();
    let src = tempfile::tempdir().unwrap();
    let torrent_bytes = make_single_file_torrent_bytes(src.path()).await;

    let session = make_session(tmp.path()).await;

    let (entered_tx, entered_rx) = tokio::sync::oneshot::channel();
    let (release_tx, release_rx) = mpsc::channel();
    let (remove_done_tx, remove_done_rx) = tokio::sync::oneshot::channel();
    let (drop_tx, drop_rx) = tokio::sync::oneshot::channel();
    let state = ControlledStorageState::new(
        Some(entered_tx),
        Some(release_rx),
        Some(remove_done_tx),
        Some(drop_tx),
    );

    let handle = session
        .add_torrent(
            AddTorrent::TorrentFileBytes(torrent_bytes),
            Some(AddTorrentOptions {
                paused: true,
                storage_factory: Some(ControlledStorageFactory { state: state.clone() }.boxed()),
                ..Default::default()
            }),
        )
        .await
        .unwrap()
        .into_handle()
        .unwrap();
    let id = handle.id();
    drop(handle);

    let main_thread = std::thread::current().id();
    {
        let delete_fut = session.delete(id.into(), true);
        tokio::pin!(delete_fut);
        let entered_res = tokio::select! {
            res = &mut delete_fut => panic!("delete finished unexpectedly before barrier release: {res:?}"),
            res = entered_rx => res.expect("entered_rx dropped"),
        };
        assert_ne!(entered_res, main_thread);
        // Dropping delete_fut here simulates client disconnect / future cancellation.
    }

    tokio::task::yield_now().await;
    release_tx.send(()).unwrap();

    tokio::time::timeout(Duration::from_secs(5), remove_done_rx)
        .await
        .expect("detached remove_file did not finish")
        .unwrap();
    let drop_thread = tokio::time::timeout(Duration::from_secs(5), drop_rx)
        .await
        .expect("detached storage was not dropped")
        .unwrap();
    assert_ne!(drop_thread, main_thread);
    assert!(state.remove_completed.load(Ordering::SeqCst));
    assert!(state.dropped.load(Ordering::SeqCst));
}

#[tokio::test(flavor = "current_thread")]
async fn test_filesystem_remove_file_closes_fd_and_cleans_dirs() {
    let tmp = tempfile::tempdir().unwrap();
    let src = tempfile::tempdir().unwrap();

    // Direct unit check that FilesystemStorage::remove_file closes OpenedFile before unlinking.
    let single_bytes = make_single_file_torrent_bytes(src.path()).await;
    let session = make_session(tmp.path()).await;
    let direct_out = tmp.path().join("direct_sub");
    std::fs::create_dir_all(&direct_out).unwrap();
    let direct_handle = session
        .add_torrent(
            AddTorrent::TorrentFileBytes(single_bytes),
            Some(AddTorrentOptions {
                paused: true,
                overwrite: true,
                output_folder: Some(direct_out.to_str().unwrap().to_owned()),
                ..Default::default()
            }),
        )
        .await
        .unwrap()
        .into_handle()
        .unwrap();
    let direct_id = direct_handle.id();
    let direct_shared = direct_handle.shared.clone();
    let direct_metadata = direct_handle.metadata.load_full().unwrap();
    drop(direct_handle);
    session.delete(direct_id.into(), false).await.unwrap();

    let fs_storage = FilesystemStorageFactory::default()
        .create_and_init(&direct_shared, &direct_metadata)
        .unwrap();
    let rel = &direct_metadata.file_infos[0].relative_filename;
    let direct_file = direct_out.join(rel);
    assert!(direct_file.exists());
    assert!(fs_storage.opened_files[0].lock_read().is_ok());
    fs_storage.remove_file(0, rel).unwrap();
    assert!(!direct_file.exists());
    assert!(matches!(
        fs_storage.opened_files[0].lock_read(),
        Err(Error::FsFileIsNone)
    ));

    // End-to-end delete of a multi-file torrent inside a custom output subfolder.
    let multi_src = tempfile::tempdir().unwrap();
    let torrent_bytes = make_nested_multifile_torrent_bytes(multi_src.path()).await;
    let custom_out = tmp.path().join("custom_sub");
    std::fs::create_dir_all(&custom_out).unwrap();

    let handle = session
        .add_torrent(
            AddTorrent::TorrentFileBytes(torrent_bytes),
            Some(AddTorrentOptions {
                paused: true,
                output_folder: Some(custom_out.to_str().unwrap().to_owned()),
                ..Default::default()
            }),
        )
        .await
        .unwrap()
        .into_handle()
        .unwrap();
    let id = handle.id();
    drop(handle);

    // Wait briefly for initial file creation if needed, then verify files exist.
    wait_until(
        || {
            let has_files = std::fs::read_dir(&custom_out)
                .map(|mut d| d.next().is_some())
                .unwrap_or(false);
            anyhow::ensure!(has_files, "expected files under {custom_out:?}");
            Ok(())
        },
        Duration::from_secs(5),
    )
    .await
    .unwrap();

    session.delete(id.into(), true).await.unwrap();

    assert!(
        !custom_out.exists(),
        "expected empty custom output folder {custom_out:?} to be removed"
    );
    assert!(
        tmp.path().exists(),
        "session root output folder should remain intact"
    );
}

#[tokio::test(flavor = "current_thread")]
async fn test_delete_forget_drops_storage_on_blocking_thread_without_create() {
    let tmp = tempfile::tempdir().unwrap();
    let src = tempfile::tempdir().unwrap();
    let torrent_bytes = make_single_file_torrent_bytes(src.path()).await;

    let session = make_session(tmp.path()).await;
    let main_thread = std::thread::current().id();
    let sentinel = tmp.path().join("sentinel.keep");
    create_new_file_with_random_content(&sentinel, 64);

    let (drop_tx, drop_rx) = tokio::sync::oneshot::channel();
    let state = ControlledStorageState::new(None, None, None, Some(drop_tx));

    let handle = session
        .add_torrent(
            AddTorrent::TorrentFileBytes(torrent_bytes),
            Some(AddTorrentOptions {
                paused: true,
                storage_factory: Some(ControlledStorageFactory { state: state.clone() }.boxed()),
                ..Default::default()
            }),
        )
        .await
        .unwrap()
        .into_handle()
        .unwrap();
    let id = handle.id();
    drop(handle);

    let creates_before = state.create_calls.load(Ordering::SeqCst);
    session.delete(id.into(), false).await.unwrap();

    let drop_thread = tokio::time::timeout(Duration::from_secs(5), drop_rx)
        .await
        .expect("storage was not dropped on forget")
        .unwrap();
    assert_ne!(drop_thread, main_thread);
    assert_eq!(state.create_calls.load(Ordering::SeqCst), creates_before);
    assert_eq!(state.remove_file_calls.load(Ordering::SeqCst), 0);
    assert!(PathBuf::from(&sentinel).exists());
}

#[tokio::test(flavor = "current_thread")]
async fn test_delete_with_missing_metadata_does_not_panic() {
    let tmp = tempfile::tempdir().unwrap();
    let src = tempfile::tempdir().unwrap();
    let torrent_bytes = make_single_file_torrent_bytes(src.path()).await;

    let session = make_session(tmp.path()).await;
    let (drop_tx, drop_rx) = tokio::sync::oneshot::channel();
    let state = ControlledStorageState::new(None, None, None, Some(drop_tx));
    let main_thread = std::thread::current().id();

    let handle = session
        .add_torrent(
            AddTorrent::TorrentFileBytes(torrent_bytes),
            Some(AddTorrentOptions {
                paused: true,
                storage_factory: Some(ControlledStorageFactory { state: state.clone() }.boxed()),
                ..Default::default()
            }),
        )
        .await
        .unwrap()
        .into_handle()
        .unwrap();
    let id = handle.id();
    handle.metadata.store(None);
    drop(handle);

    session.delete(id.into(), true).await.unwrap();

    assert!(session.get(id.into()).is_none());
    assert_eq!(state.remove_file_calls.load(Ordering::SeqCst), 0);
    let drop_thread = tokio::time::timeout(Duration::from_secs(5), drop_rx)
        .await
        .expect("storage was not dropped when metadata was None")
        .unwrap();
    assert_ne!(drop_thread, main_thread);
}
