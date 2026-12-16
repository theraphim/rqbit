use std::{
    any::TypeId,
    collections::HashMap,
    path::{Path, PathBuf},
    sync::atomic::{AtomicUsize, Ordering},
};

use crate::{
    api::TorrentIdOrHash,
    bitv::{BitV, DiskBackedBitV},
    bitv_factory::{BitVFactory, CheckProgress},
    session::TorrentId,
    spawn_utils::BlockingSpawner,
    storage::filesystem::FilesystemStorageFactory,
    torrent_state::ManagedTorrentHandle,
    type_aliases::BF,
};
use anyhow::{Context, bail};
use async_trait::async_trait;
use futures::{StreamExt, stream::BoxStream};
use itertools::Itertools;
use librqbit_core::Id20;
use serde::{Deserialize, Serialize};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tracing::{debug, trace, warn};

use super::{SerializedTorrent, SessionPersistenceStore};

#[derive(Serialize, Deserialize, Default)]
struct SerializedSessionDatabase {
    torrents: HashMap<usize, SerializedTorrent>,
}

pub struct JsonSessionPersistenceStore {
    output_folder: PathBuf,
    db_filename: PathBuf,
    db_content: tokio::sync::RwLock<SerializedSessionDatabase>,
    // IDs must be allocated atomically, as torrents are only inserted into db_content
    // after next_id() returns, so concurrent adds would otherwise get the same ID.
    next_id: AtomicUsize,
    spawner: BlockingSpawner,
}

impl std::fmt::Debug for JsonSessionPersistenceStore {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "JSON database: {:?}", self.output_folder)
    }
}

impl JsonSessionPersistenceStore {
    pub async fn new(output_folder: PathBuf, spawner: BlockingSpawner) -> anyhow::Result<Self> {
        let db_filename = output_folder.join("session.json");
        tokio::fs::create_dir_all(&output_folder)
            .await
            .with_context(|| {
                format!("couldn't create directory {output_folder:?} for session storage")
            })?;

        let db = match tokio::fs::File::open(&db_filename).await {
            Ok(f) => {
                let mut buf = Vec::new();
                let mut rdr = tokio::io::BufReader::new(f);
                rdr.read_to_end(&mut buf).await?;

                serde_json::from_reader(&buf[..]).context("error deserializing session database")?
            }
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => Default::default(),
            Err(e) => {
                return Err(e).context(format!("error opening session file {db_filename:?}"));
            }
        };

        let db: SerializedSessionDatabase = db;
        let next_id = db
            .torrents
            .keys()
            .copied()
            .max()
            .map(|max| max + 1)
            .unwrap_or(0);

        Ok(Self {
            db_filename,
            output_folder,
            db_content: tokio::sync::RwLock::new(db),
            next_id: AtomicUsize::new(next_id),
            spawner,
        })
    }

    async fn to_hash(&self, id: TorrentIdOrHash) -> anyhow::Result<Id20> {
        match id {
            TorrentIdOrHash::Id(id) => self
                .db_content
                .read()
                .await
                .torrents
                .get(&id)
                .map(|v| *v.info_hash())
                .context("not found"),
            TorrentIdOrHash::Hash(h) => Ok(h),
        }
    }

    async fn flush(&self) -> anyhow::Result<()> {
        // we don't need the write lock technically, but we need to stop concurrent modifications
        let db_content = self.db_content.write().await;
        let mut buf = Vec::new();
        serde_json::to_writer(&mut buf, &*db_content).context("error serializing")?;
        trace!(filename = ?self.db_filename, "serialized DB as JSON");

        atomic_write_file(&self.db_filename, &buf).await?;
        trace!(filename = ?self.db_filename, "wrote persistence");
        Ok(())
    }

    fn torrent_bytes_filename(&self, info_hash: &Id20) -> PathBuf {
        self.output_folder.join(format!("{info_hash:?}.torrent"))
    }

    fn bitv_filename(&self, info_hash: &Id20) -> PathBuf {
        self.output_folder.join(format!("{info_hash:?}.bitv"))
    }

    fn check_progress_filename(&self, info_hash: &Id20) -> PathBuf {
        self.output_folder
            .join(format!("{}.check_progress", info_hash.as_string()))
    }

    async fn update_db(
        &self,
        id: TorrentId,
        torrent: &ManagedTorrentHandle,
        write_torrent_file: bool,
    ) -> anyhow::Result<()> {
        if !torrent
            .shared
            .storage_factory
            .is_type_id(TypeId::of::<FilesystemStorageFactory>())
        {
            bail!("storages other than FilesystemStorageFactory are not supported");
        }

        let st = SerializedTorrent {
            trackers: torrent
                .shared()
                .trackers
                .iter()
                .map(|u| u.to_string())
                .collect(),
            info_hash: torrent.info_hash(),
            // we don't serialize this here, but to a file instead.
            torrent_bytes: Default::default(),
            only_files: torrent.only_files().clone(),
            is_paused: torrent.is_paused(),
            output_folder: torrent.shared().options.output_folder.clone(),
            uploaded_bytes: torrent.uploaded_bytes(),
        };

        let torrent_bytes = torrent
            .metadata
            .load()
            .as_ref()
            .map(|i| i.torrent_bytes.clone())
            .unwrap_or_default();

        if write_torrent_file && !torrent_bytes.is_empty() {
            let torrent_bytes_file = self.torrent_bytes_filename(&torrent.info_hash());
            if let Err(e) = atomic_write_file(&torrent_bytes_file, &torrent_bytes).await {
                warn!(error=?e, file=?torrent_bytes_file, "error writing torrent bytes");
            }
        }

        self.db_content.write().await.torrents.insert(id, st);
        self.flush().await?;

        Ok(())
    }
}

#[async_trait::async_trait]
impl BitVFactory for JsonSessionPersistenceStore {
    async fn load(&self, id: TorrentIdOrHash) -> anyhow::Result<Option<Box<dyn BitV>>> {
        let h = self.to_hash(id).await?;
        let filename = self.bitv_filename(&h);
        match DiskBackedBitV::new(filename, self.spawner.clone()).await {
            Ok(bitv) => Ok(Some(bitv.into_dyn())),
            Err(e) => {
                if let Some(e) = e.downcast_ref::<std::io::Error>()
                    && matches!(e.kind(), std::io::ErrorKind::NotFound)
                {
                    return Ok(None);
                }
                return Err(e);
            }
        }
    }

    async fn clear(&self, id: TorrentIdOrHash) -> anyhow::Result<()> {
        let h = self.to_hash(id).await?;
        remove_file_ignoring_not_found(&self.bitv_filename(&h)).await?;
        remove_file_ignoring_not_found(&self.check_progress_filename(&h)).await?;
        Ok(())
    }

    async fn store_initial_check(
        &self,
        id: TorrentIdOrHash,
        b: BF,
    ) -> anyhow::Result<Box<dyn BitV>> {
        let h = self.to_hash(id).await?;
        let filename = self.bitv_filename(&h);
        atomic_write_file(&filename, b.as_raw_slice()).await?;
        remove_file_ignoring_not_found(&self.check_progress_filename(&h)).await?;
        trace!(?filename, "stored initial check bitfield");
        Ok(DiskBackedBitV::new(filename.clone(), self.spawner.clone())
            .await
            .with_context(|| format!("error constructing MmapBitV from file {filename:?}"))?
            .into_dyn())
    }

    async fn load_check_progress(
        &self,
        id: TorrentIdOrHash,
    ) -> anyhow::Result<Option<CheckProgress>> {
        let h = self.to_hash(id).await?;
        let filename = self.check_progress_filename(&h);
        let data = match tokio::fs::read(&filename).await {
            Ok(data) => data,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(None),
            Err(e) => return Err(e).with_context(|| format!("error reading {filename:?}")),
        };
        match CheckProgress::from_bytes(&data) {
            Some(cp) => Ok(Some(cp)),
            None => {
                warn!(?filename, "ignoring malformed check_progress file");
                Ok(None)
            }
        }
    }

    async fn store_check_progress(
        &self,
        id: TorrentIdOrHash,
        progress: &CheckProgress,
    ) -> anyhow::Result<()> {
        let h = self.to_hash(id).await?;
        let filename = self.check_progress_filename(&h);
        atomic_write_file(&filename, &progress.to_bytes()).await?;
        trace!(
            ?filename,
            next_piece = progress.next_piece,
            "stored check progress"
        );
        Ok(())
    }

    async fn clear_check_progress(&self, id: TorrentIdOrHash) -> anyhow::Result<()> {
        let h = self.to_hash(id).await?;
        remove_file_ignoring_not_found(&self.check_progress_filename(&h)).await
    }
}

#[async_trait]
impl SessionPersistenceStore for JsonSessionPersistenceStore {
    async fn next_id(&self) -> anyhow::Result<TorrentId> {
        Ok(self.next_id.fetch_add(1, Ordering::Relaxed))
    }

    async fn delete(&self, id: TorrentId) -> anyhow::Result<()> {
        debug!(?id, "attempting to delete");
        // BIG NOTE: DO NOT inline this variable. Otherwise Rust doesn't drop the lock and it deadlocks
        // when calling flush - because let bindings prolong the duration.
        let removed = self.db_content.write().await.torrents.remove(&id);
        if let Some(t) = removed {
            debug!(?id, "deleted from in-memory db, flushing");
            self.flush().await?;
            for tf in [
                self.torrent_bytes_filename(&t.info_hash),
                self.bitv_filename(&t.info_hash),
                self.check_progress_filename(&t.info_hash),
            ] {
                match tokio::fs::remove_file(&tf).await {
                    Ok(()) => debug!(filename=?tf, "removed"),
                    Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
                    Err(e) => warn!(error=?e, filename=?tf, "error removing"),
                }
            }
        } else {
            bail!("error deleting: didn't find torrent id={id}")
        }

        Ok(())
    }

    async fn get(&self, id: TorrentId) -> anyhow::Result<SerializedTorrent> {
        let mut st = self
            .db_content
            .read()
            .await
            .torrents
            .get(&id)
            .cloned()
            .context("no torrent found")?;
        let mut buf = Vec::new();
        let torrent_bytes_filename = self.torrent_bytes_filename(&st.info_hash);
        let mut torrent_bytes_file = match tokio::fs::File::open(&torrent_bytes_filename).await {
            Ok(f) => f,
            Err(e) => {
                warn!(error=?e, filename=?torrent_bytes_filename, "error opening torrent bytes file");
                return Ok(st);
            }
        };
        if let Err(e) = torrent_bytes_file.read_to_end(&mut buf).await {
            warn!(error=?e, filename=?torrent_bytes_filename, "error reading torrent bytes file");
        } else {
            st.torrent_bytes = buf.into();
        }
        return Ok(st);
    }

    async fn stream_all(
        &self,
    ) -> anyhow::Result<BoxStream<'_, anyhow::Result<(TorrentId, SerializedTorrent)>>> {
        let all_ids = self
            .db_content
            .read()
            .await
            .torrents
            .keys()
            .copied()
            .collect_vec();
        Ok(futures::stream::iter(all_ids)
            .then(move |id| async move { self.get(id).await.map(move |st| (id, st)) })
            .boxed())
    }

    async fn store(&self, id: TorrentId, torrent: &ManagedTorrentHandle) -> anyhow::Result<()> {
        self.update_db(id, torrent, true).await
    }

    async fn update_metadata(
        &self,
        id: TorrentId,
        torrent: &ManagedTorrentHandle,
    ) -> anyhow::Result<()> {
        self.update_db(id, torrent, false).await
    }

    async fn update_uploaded_bytes(&self, updates: &[(TorrentId, u64)]) -> anyhow::Result<()> {
        if updates.is_empty() {
            return Ok(());
        }
        let mut changed = false;
        {
            let mut db = self.db_content.write().await;
            for &(id, uploaded_bytes) in updates {
                if let Some(st) = db.torrents.get_mut(&id)
                    && st.uploaded_bytes != uploaded_bytes
                {
                    st.uploaded_bytes = uploaded_bytes;
                    changed = true;
                }
            }
        }
        if changed {
            self.flush().await?;
        }
        Ok(())
    }
}

async fn sync_parent_dir(path: &Path) {
    #[cfg(unix)]
    if let Some(parent) = path.parent().filter(|p| !p.as_os_str().is_empty()) {
        match tokio::fs::File::open(parent).await {
            Ok(dir) => {
                if let Err(e) = dir.sync_all().await {
                    debug!(?parent, error = %e, "failed to sync parent directory");
                }
            }
            Err(e) => {
                debug!(?parent, error = %e, "failed to open parent directory for sync");
            }
        }
    }
    #[cfg(not(unix))]
    let _ = path;
}

async fn atomic_write_file(path: &Path, data: &[u8]) -> anyhow::Result<()> {
    let mut tmp_os = path.as_os_str().to_os_string();
    tmp_os.push(".tmp");
    let tmp_path = PathBuf::from(tmp_os);

    let write_res: anyhow::Result<()> = async {
        let mut tmp = tokio::fs::OpenOptions::new()
            .create(true)
            .truncate(true)
            .write(true)
            .open(&tmp_path)
            .await
            .with_context(|| format!("error opening {tmp_path:?}"))?;
        tmp.write_all(data)
            .await
            .with_context(|| format!("error writing {tmp_path:?}"))?;
        tmp.sync_all()
            .await
            .with_context(|| format!("error syncing {tmp_path:?}"))?;
        drop(tmp);
        tokio::fs::rename(&tmp_path, path)
            .await
            .with_context(|| format!("error renaming {tmp_path:?} to {path:?}"))?;
        Ok(())
    }
    .await;

    if let Err(e) = write_res {
        let _ = tokio::fs::remove_file(&tmp_path).await;
        return Err(e);
    }

    sync_parent_dir(path).await;
    Ok(())
}

async fn remove_file_ignoring_not_found(path: &Path) -> anyhow::Result<()> {
    match tokio::fs::remove_file(path).await {
        Ok(()) => Ok(()),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(()),
        Err(e) => Err(e).with_context(|| format!("error removing {path:?}")),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn test_atomic_write_file_create_and_overwrite() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("session.json");
        let tmp_path = dir.path().join("session.json.tmp");

        atomic_write_file(&path, b"{\"torrents\":{}}")
            .await
            .unwrap();
        assert_eq!(std::fs::read(&path).unwrap(), b"{\"torrents\":{}}");
        assert!(!tmp_path.exists());

        atomic_write_file(&path, b"{\"torrents\":{\"1\":{}}}")
            .await
            .unwrap();
        assert_eq!(std::fs::read(&path).unwrap(), b"{\"torrents\":{\"1\":{}}}");
        assert!(!tmp_path.exists());
    }

    #[tokio::test]
    async fn test_atomic_write_file_preserves_existing_on_failure() {
        let dir = tempfile::tempdir().unwrap();
        let existing = dir.path().join("session.json");
        atomic_write_file(&existing, b"original").await.unwrap();

        // Failing open due to missing parent directory leaves no stray .tmp file.
        let missing_target = dir.path().join("nonexistent").join("session.json");
        assert!(atomic_write_file(&missing_target, b"new").await.is_err());
        assert!(
            !dir.path()
                .join("nonexistent")
                .join("session.json.tmp")
                .exists()
        );

        // Failing rename (target is an existing directory) removes the .tmp file.
        let target_dir = dir.path().join("is_a_dir");
        std::fs::create_dir(&target_dir).unwrap();
        assert!(atomic_write_file(&target_dir, b"new").await.is_err());
        assert!(!dir.path().join("is_a_dir.tmp").exists());

        // If the temp file itself cannot be opened (pre-existing directory at .tmp),
        // the original target file remains intact.
        let tmp_blocker = dir.path().join("session.json.tmp");
        std::fs::create_dir(&tmp_blocker).unwrap();
        assert!(atomic_write_file(&existing, b"corrupted").await.is_err());
        assert_eq!(std::fs::read(&existing).unwrap(), b"original");
    }

    #[test]
    fn test_deserialize_legacy_session_without_uploaded_bytes() {
        let json = r#"{
            "torrents": {
                "0": {
                    "info_hash": "08ada5a7a6183aae1e09d831df6748d566095a10",
                    "trackers": [],
                    "output_folder": "/tmp/out",
                    "only_files": null,
                    "is_paused": false
                }
            }
        }"#;
        let parsed: SerializedSessionDatabase = serde_json::from_str(json).unwrap();
        let st = parsed.torrents.get(&0).unwrap();
        assert_eq!(st.uploaded_bytes, 0);
        assert!(!st.is_paused);
    }

    #[tokio::test]
    async fn test_update_uploaded_bytes_preserves_is_paused() {
        let dir = tempfile::tempdir().unwrap();
        let initial = r#"{
            "torrents": {
                "1": {
                    "info_hash": "08ada5a7a6183aae1e09d831df6748d566095a10",
                    "trackers": ["http://example.com/announce"],
                    "output_folder": "/tmp/out",
                    "only_files": [0],
                    "is_paused": false
                },
                "2": {
                    "info_hash": "18ada5a7a6183aae1e09d831df6748d566095a11",
                    "trackers": [],
                    "output_folder": "/tmp/out2",
                    "only_files": null,
                    "is_paused": true,
                    "uploaded_bytes": 123
                }
            }
        }"#;
        std::fs::write(dir.path().join("session.json"), initial).unwrap();

        let store =
            JsonSessionPersistenceStore::new(dir.path().to_path_buf(), BlockingSpawner::new(1))
                .await
                .unwrap();

        store
            .update_uploaded_bytes(&[(1, 65536), (2, 123), (999, 500)])
            .await
            .unwrap();

        let reloaded =
            JsonSessionPersistenceStore::new(dir.path().to_path_buf(), BlockingSpawner::new(1))
                .await
                .unwrap();
        let st1 = reloaded.get(1).await.unwrap();
        assert_eq!(st1.uploaded_bytes, 65536);
        assert!(!st1.is_paused);
        assert_eq!(st1.only_files, Some(vec![0]));

        let st2 = reloaded.get(2).await.unwrap();
        assert_eq!(st2.uploaded_bytes, 123);
        assert!(st2.is_paused);
    }

    #[tokio::test]
    async fn test_json_check_progress_lifecycle() {
        let dir = tempfile::tempdir().unwrap();
        let store =
            JsonSessionPersistenceStore::new(dir.path().to_path_buf(), BlockingSpawner::new(1))
                .await
                .unwrap();

        let hash: Id20 = "08ada5a7a6183aae1e09d831df6748d566095a10".parse().unwrap();
        let id = TorrentIdOrHash::Hash(hash);

        assert_eq!(store.load_check_progress(id).await.unwrap(), None);
        store.clear_check_progress(id).await.unwrap();
        store.clear(id).await.unwrap();

        let cp = CheckProgress {
            next_piece: 7,
            have_pieces: vec![0b1101_0010],
        };
        store.store_check_progress(id, &cp).await.unwrap();
        assert_eq!(store.load_check_progress(id).await.unwrap(), Some(cp));

        // Corrupt file should warn and return None instead of failing.
        std::fs::write(store.check_progress_filename(&hash), b"corrupt").unwrap();
        assert_eq!(store.load_check_progress(id).await.unwrap(), None);

        // store_initial_check removes check_progress after writing .bitv.
        let bf = BF::from_boxed_slice(vec![0xff].into_boxed_slice());
        store.store_initial_check(id, bf).await.unwrap();
        assert!(!store.check_progress_filename(&hash).exists());
        assert!(store.bitv_filename(&hash).exists());

        // clear removes both .bitv and .check_progress and tolerates missing files.
        let cp2 = CheckProgress {
            next_piece: 3,
            have_pieces: vec![0x80],
        };
        store.store_check_progress(id, &cp2).await.unwrap();
        store.clear(id).await.unwrap();
        assert!(!store.check_progress_filename(&hash).exists());
        assert!(!store.bitv_filename(&hash).exists());
        store.clear(id).await.unwrap();
    }
}
