use std::{
    sync::{
        Arc,
        atomic::{AtomicBool, AtomicU64, Ordering},
    },
    time::Instant,
};

use anyhow::Context;

use parking_lot::Mutex;
use rand::{RngExt, seq::IteratorRandom};
use size_format::SizeFormatterBinary as SF;
use tokio::sync::Notify;
use tracing::{info, trace, warn};

use crate::{
    api::TorrentIdOrHash,
    bitv::BitV,
    bitv_factory::{BitVFactory, CheckProgress},
    chunk_tracker::{ChunkTracker, compute_selected_pieces},
    file_ops::{FileOps, InitialCheckResult},
    type_aliases::{BF, FileStorage},
};

pub(crate) const MAX_FASTRESUME_CHECKS: usize = 64;

use super::{ManagedTorrentShared, TorrentMetadata, paused::TorrentStatePaused};

pub struct TorrentStateInitializing {
    pub(crate) files: FileStorage,
    pub(crate) shared: Arc<ManagedTorrentShared>,
    pub(crate) metadata: Arc<TorrentMetadata>,
    pub(crate) only_files: Option<Vec<usize>>,
    pub(crate) checked_bytes: AtomicU64,
    pause_requested: AtomicBool,
    check_running: AtomicBool,
    check_progress: Mutex<Option<CheckProgress>>,
    check_finished_notify: Notify,
    previously_errored: bool,
}

impl TorrentStateInitializing {
    pub fn new(
        shared: Arc<ManagedTorrentShared>,
        metadata: Arc<TorrentMetadata>,
        only_files: Option<Vec<usize>>,
        files: FileStorage,
        previously_errored: bool,
    ) -> Self {
        Self {
            shared,
            metadata,
            only_files,
            files,
            checked_bytes: AtomicU64::new(0),
            pause_requested: AtomicBool::new(false),
            check_running: AtomicBool::new(false),
            check_progress: Mutex::new(None),
            check_finished_notify: Notify::new(),
            previously_errored,
        }
    }

    pub fn get_checked_bytes(&self) -> u64 {
        self.checked_bytes
            .load(std::sync::atomic::Ordering::Relaxed)
    }

    pub(crate) fn request_pause(&self) {
        self.pause_requested.store(true, Ordering::Relaxed);
    }

    pub(crate) fn clear_pause_request(&self) {
        self.pause_requested.store(false, Ordering::Relaxed);
    }

    pub(crate) fn is_pause_requested(&self) -> bool {
        self.pause_requested.load(Ordering::Relaxed)
    }

    pub(crate) fn try_start_check(&self) -> bool {
        self.check_running
            .compare_exchange(false, true, Ordering::AcqRel, Ordering::Acquire)
            .is_ok()
    }

    pub(crate) fn is_check_running(&self) -> bool {
        self.check_running.load(Ordering::Acquire)
    }

    pub(crate) fn finish_check(&self) {
        self.check_running.store(false, Ordering::Release);
        self.check_finished_notify.notify_waiters();
    }

    pub(crate) fn check_progress_snapshot(&self) -> Option<CheckProgress> {
        self.check_progress.lock().clone()
    }

    pub(crate) async fn wait_check_finished(&self) {
        loop {
            let notified = self.check_finished_notify.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            if !self.is_check_running() {
                return;
            }
            notified.await;
        }
    }

    async fn validate_fastresume(
        &self,
        bitv_factory: &dyn BitVFactory,
        have_pieces: Option<Box<dyn BitV>>,
    ) -> Option<Box<dyn BitV>> {
        let hp = have_pieces?;
        let actual = hp.as_bytes().len();
        let expected = self.metadata.lengths().piece_bitfield_bytes();
        if actual != expected {
            warn!(
                actual,
                expected,
                "the bitfield loaded isn't of correct length, ignoring it, will do full check"
            );
            return None;
        }

        let is_broken = self
            .shared
            .spawner
            .block_in_place_with_semaphore(|| {
                let fo = crate::file_ops::FileOps::new(
                    &self.metadata.info,
                    &self.files,
                    &self.metadata.file_infos,
                );

                let mut to_validate = BF::from_boxed_slice(
                    vec![0u8; self.metadata.lengths().piece_bitfield_bytes()].into_boxed_slice(),
                );
                let mut queue = hp.as_slice().to_owned();

                // Validate at least one piece from each file, if we claim we have it.
                for fi in self.metadata.file_infos.iter() {
                    let prange = fi.piece_range_usize();
                    let offset = prange.start;
                    for piece_id in hp
                        .as_slice()
                        .get(fi.piece_range_usize())
                        .into_iter()
                        .flat_map(|s| s.iter_ones())
                        .map(|pid| pid + offset)
                        .take(1)
                    {
                        to_validate.set(piece_id, true);
                        queue.set(piece_id, false);
                    }
                }

                // For all the remaining pieces we claim we have, validate them with decreasing probability.
                let queue = queue
                    .iter_ones()
                    .sample(&mut rand::rng(), MAX_FASTRESUME_CHECKS);

                for (tmp_id, piece_id) in queue.into_iter().enumerate() {
                    let denom: u32 = (tmp_id + 1).min(50).try_into().unwrap();
                    if rand::rng().random_ratio(1, denom) {
                        to_validate.set(piece_id, true);
                    }
                }

                let to_validate_count = to_validate.count_ones();
                for (id, piece_id) in to_validate
                    .iter_ones()
                    .filter_map(|id| {
                        self.metadata
                            .lengths()
                            .validate_piece_index(id.try_into().ok()?)
                    })
                    .enumerate()
                {
                    if fo.check_piece(piece_id).is_err() {
                        return true;
                    }

                    #[allow(clippy::cast_possible_truncation)]
                    let progress = (self.metadata.lengths().total_length() as f64
                        / to_validate_count as f64
                        * (id + 1) as f64) as u64;
                    let progress = progress.min(self.metadata.lengths().total_length());
                    self.checked_bytes.store(progress, Ordering::Relaxed);
                }

                false
            })
            .await;

        if is_broken {
            warn!(
                id = ?self.shared.id,
                info_hash = ?self.shared.info_hash,
                "data corrupted, ignoring fastresume data"
            );
            if let Err(e) = bitv_factory.clear(self.shared.id.into()).await {
                warn!(id=?self.shared.id, info_hash = ?self.shared.info_hash, "error clearing bitfield: {e:#}");
            }
            *self.check_progress.lock() = None;
            self.checked_bytes.store(0, Ordering::Relaxed);
            return None;
        }

        Some(hp)
    }

    pub async fn check(&self) -> anyhow::Result<Option<TorrentStatePaused>> {
        if self.is_pause_requested() {
            return Ok(None);
        }

        let id: TorrentIdOrHash = self.shared.info_hash.into();
        let bitv_factory = self
            .shared
            .session
            .upgrade()
            .context("session is dead")?
            .bitv_factory
            .clone();
        let have_pieces = if self.previously_errored {
            if let Err(e) = bitv_factory.clear(id).await {
                warn!(id=?self.shared.id, info_hash = ?self.shared.info_hash, error=?e, "error clearing bitfield");
            }
            *self.check_progress.lock() = None;
            None
        } else {
            bitv_factory
                .load(id)
                .await
                .context("error loading have_pieces")?
        };

        let have_pieces = self.validate_fastresume(&*bitv_factory, have_pieces).await;

        let have_pieces = match have_pieces {
            Some(h) => h,
            None => {
                let mem_cp = self.check_progress.lock().clone();
                let resume_cp = match mem_cp {
                    Some(cp) => Some(cp),
                    None => match bitv_factory.load_check_progress(id).await {
                        Ok(cp) => cp,
                        Err(e) => {
                            warn!(
                                id = ?self.shared.id,
                                info_hash = ?self.shared.info_hash,
                                error = ?e,
                                "error loading check_progress, starting from piece 0"
                            );
                            None
                        }
                    },
                };

                let lengths = self.metadata.lengths();
                let total_pieces = lengths.total_pieces();
                let expected_bytes = lengths.piece_bitfield_bytes();
                let resume_cp = match resume_cp {
                    Some(cp)
                        if cp.next_piece <= total_pieces
                            && cp.have_pieces.len() == expected_bytes =>
                    {
                        Some(cp)
                    }
                    Some(cp) => {
                        warn!(
                            id = ?self.shared.id,
                            info_hash = ?self.shared.info_hash,
                            next_piece = cp.next_piece,
                            total_pieces,
                            bytes = cp.have_pieces.len(),
                            expected_bytes,
                            "ignoring incompatible check_progress, clearing"
                        );
                        *self.check_progress.lock() = None;
                        if let Err(e) = bitv_factory.clear_check_progress(id).await {
                            warn!(
                                id = ?self.shared.id,
                                info_hash = ?self.shared.info_hash,
                                error = ?e,
                                "error clearing invalid check_progress"
                            );
                        }
                        None
                    }
                    None => None,
                };

                if let Some(cp) = resume_cp.as_ref().filter(|cp| cp.next_piece > 0) {
                    if let Some(idx) = lengths.validate_piece_index(cp.next_piece) {
                        self.checked_bytes
                            .store(lengths.piece_offset(idx), Ordering::Relaxed);
                    } else {
                        self.checked_bytes
                            .store(lengths.total_length(), Ordering::Relaxed);
                    }
                    info!(
                        "Resuming initial checksum validation from piece {}/{}...",
                        cp.next_piece, total_pieces
                    );
                } else {
                    info!("Doing initial checksum validation, this might take a while...");
                }

                let check_res = self
                    .shared
                    .spawner
                    .block_in_place_with_semaphore(|| {
                        FileOps::new(&self.metadata.info, &self.files, &self.metadata.file_infos)
                            .initial_check(
                                &self.checked_bytes,
                                &self.pause_requested,
                                resume_cp,
                                |next_piece, bf| {
                                    *self.check_progress.lock() = Some(CheckProgress {
                                        next_piece,
                                        have_pieces: bf.as_raw_slice().to_vec(),
                                    });
                                },
                            )
                    })
                    .await?;

                match check_res {
                    InitialCheckResult::Paused(cp) => {
                        *self.check_progress.lock() = Some(cp.clone());
                        if let Err(e) = bitv_factory.store_check_progress(id, &cp).await {
                            warn!(
                                id = ?self.shared.id,
                                info_hash = ?self.shared.info_hash,
                                error = ?e,
                                "error storing check progress"
                            );
                        }
                        return Ok(None);
                    }
                    InitialCheckResult::Completed(have_pieces) => {
                        *self.check_progress.lock() = None;
                        bitv_factory
                            .store_initial_check(id, have_pieces)
                            .await
                            .context("error storing initial check bitfield")?
                    }
                }
            }
        };

        let selected_pieces = compute_selected_pieces(
            self.metadata.lengths(),
            |idx| {
                self.only_files
                    .as_ref()
                    .map(|o| o.contains(&idx))
                    .unwrap_or(true)
            },
            &self.metadata.file_infos,
        );

        let chunk_tracker = ChunkTracker::new(
            have_pieces.into_dyn(),
            selected_pieces,
            *self.metadata.lengths(),
            &self.metadata.file_infos,
        )
        .context("error creating chunk tracker")?;

        let hns = chunk_tracker.get_hns();

        info!(
            torrent=?self.shared.id,
            "Initial check results: have {}, needed {}, total selected {}",
            SF::new(hns.have_bytes),
            SF::new(hns.needed_bytes),
            SF::new(hns.selected_bytes)
        );

        // Ensure file lengths are correct, and reopen read-only.
        self.shared
            .spawner
            .block_in_place_with_semaphore(|| {
                for (idx, fi) in self.metadata.file_infos.iter().enumerate() {
                    if self
                        .only_files
                        .as_ref()
                        .map(|v| v.contains(&idx))
                        .unwrap_or(true)
                    {
                        let now = Instant::now();
                        if fi.attrs.padding {
                            continue;
                        }
                        if let Err(err) = self.files.ensure_file_length(idx, fi.len) {
                            warn!(
                                id=?self.shared.id, info_hash = ?self.shared.info_hash,
                                "Error setting length for file {:?} to {}: {:#?}",
                                fi.relative_filename, fi.len, err
                            );
                        } else {
                            trace!(
                                "Set length for file {:?} to {} in {:?}",
                                fi.relative_filename,
                                SF::new(fi.len),
                                now.elapsed()
                            );
                        }
                    }
                }
                Ok::<_, anyhow::Error>(())
            })
            .await?;

        let paused = TorrentStatePaused {
            shared: self.shared.clone(),
            metadata: self.metadata.clone(),
            files: self.files.take()?,
            chunk_tracker,
            streams: Arc::new(Default::default()),
        };
        Ok(Some(paused))
    }
}
