use std::{
    marker::PhantomData,
    sync::atomic::{AtomicBool, AtomicU64, Ordering},
    time::{Duration, Instant},
};

use anyhow::Context;
use buffers::{ByteBuf, ByteBufOwned};
use librqbit_core::{
    lengths::{ChunkInfo, ValidPieceIndex},
    torrent_metainfo::ValidatedTorrentMetaV1Info,
};
use peer_binary_protocol::{DoubleBufHelper, Piece};
use sha1w::{ISha1, Sha1};
use tracing::{debug, trace, warn};

use crate::{
    bitv_factory::CheckProgress,
    file_info::FileInfo,
    storage::TorrentStorage,
    type_aliases::{BF, FileInfos, PeerHandle},
};

pub(crate) enum InitialCheckResult {
    Completed(BF),
    Paused(CheckProgress),
}

pub fn update_hash_from_file<Sha1: ISha1>(
    file_id: usize,
    file_info: &FileInfo,
    mut pos: u64,
    files: &dyn TorrentStorage,
    hash: &mut Sha1,
    buf: &mut [u8],
    mut bytes_to_read: usize,
) -> anyhow::Result<()> {
    let mut read = 0;
    while bytes_to_read > 0 {
        let chunk = std::cmp::min(buf.len(), bytes_to_read);
        if file_info.attrs.padding {
            buf[..chunk].fill(0);
        } else {
            files
                .pread_exact(file_id, pos, &mut buf[..chunk])
                .with_context(|| {
                    format!("failed reading chunk of size {chunk}, read so far {read}")
                })?;
        }
        bytes_to_read -= chunk;
        read += chunk;
        pos += chunk as u64;
        hash.update(&buf[..chunk]);
    }
    Ok(())
}

pub(crate) struct FileOps<'a> {
    torrent: &'a ValidatedTorrentMetaV1Info<ByteBufOwned>,
    files: &'a dyn TorrentStorage,
    file_infos: &'a FileInfos,
    phantom_data: PhantomData<Sha1>,
}

impl<'a> FileOps<'a> {
    pub fn new(
        torrent: &'a ValidatedTorrentMetaV1Info<ByteBufOwned>,
        files: &'a dyn TorrentStorage,
        file_infos: &'a FileInfos,
    ) -> Self {
        Self {
            torrent,
            files,
            file_infos,
            phantom_data: PhantomData,
        }
    }

    // Returns the bitvector with pieces we have, or a checkpoint if paused.
    pub fn initial_check(
        &self,
        progress: &AtomicU64,
        pause_requested: &AtomicBool,
        resume: Option<CheckProgress>,
        mut on_checkpoint: impl FnMut(u32, &BF),
    ) -> anyhow::Result<InitialCheckResult> {
        let lengths = self.torrent.lengths();
        let total_pieces = lengths.total_pieces();
        let expected_bytes = lengths.piece_bitfield_bytes();

        let (mut have_pieces, start_piece) = match resume {
            Some(cp) if cp.have_pieces.len() == expected_bytes && cp.next_piece <= total_pieces => {
                let mut bf = BF::from_boxed_slice(cp.have_pieces.into_boxed_slice());
                let start = cp.next_piece as usize;
                if start < bf.len() {
                    bf[start..].fill(false);
                }
                (bf, cp.next_piece)
            }
            _ => (BF::from_boxed_slice(vec![0u8; expected_bytes].into()), 0),
        };

        if start_piece >= total_pieces {
            progress.store(lengths.total_length(), Ordering::Relaxed);
            return Ok(InitialCheckResult::Completed(have_pieces));
        }

        let mut piece_files = Vec::<usize>::new();

        #[derive(Debug)]
        struct CurrentFile<'a> {
            index: usize,
            fi: &'a FileInfo,
            processed_bytes: u64,
            is_broken: bool,
        }
        impl CurrentFile<'_> {
            fn remaining(&self) -> u64 {
                self.fi.len - self.processed_bytes
            }
            fn mark_processed_bytes(&mut self, bytes: u64) {
                self.processed_bytes += bytes
            }
        }
        let mut file_iterator = self
            .file_infos
            .iter()
            .enumerate()
            .map(|(idx, fi)| CurrentFile {
                index: idx,
                fi,
                processed_bytes: 0,
                is_broken: false,
            });

        let mut current_file = file_iterator.next().context("empty input file list")?;

        if start_piece > 0 {
            let start_piece_idx = lengths
                .validate_piece_index(start_piece)
                .context("invalid resume piece index")?;
            let start_offset = lengths.piece_offset(start_piece_idx);
            progress.store(start_offset, Ordering::Relaxed);

            let mut skip_bytes = start_offset;
            while skip_bytes > 0 {
                while current_file.remaining() == 0 {
                    current_file = file_iterator.next().context("broken torrent metadata")?;
                }
                let step = std::cmp::min(current_file.remaining(), skip_bytes);
                current_file.mark_processed_bytes(step);
                skip_bytes -= step;
            }
        } else {
            progress.store(0, Ordering::Relaxed);
        }

        let mut read_buffer = vec![0u8; 65536];
        let mut last_checkpoint = Instant::now();

        for piece_info in lengths.iter_piece_infos().skip(start_piece as usize) {
            if pause_requested.load(Ordering::Relaxed) {
                let next_piece = piece_info.piece_index.get();
                on_checkpoint(next_piece, &have_pieces);
                return Ok(InitialCheckResult::Paused(CheckProgress {
                    next_piece,
                    have_pieces: have_pieces.as_raw_slice().to_vec(),
                }));
            }

            piece_files.clear();
            let mut computed_hash = Sha1::new();
            let mut piece_remaining = piece_info.len as usize;
            let mut some_files_broken = false;

            while piece_remaining > 0 {
                let mut to_read_in_file: usize =
                    std::cmp::min(current_file.remaining(), piece_remaining as u64).try_into()?;

                // Keep changing the current file to next until we find a file that has greater than 0 length.
                while to_read_in_file == 0 {
                    current_file = file_iterator.next().context("broken torrent metadata")?;

                    to_read_in_file =
                        std::cmp::min(current_file.remaining(), piece_remaining as u64)
                            .try_into()?;
                }

                piece_files.push(current_file.index);

                let pos = current_file.processed_bytes;
                piece_remaining -= to_read_in_file;
                current_file.mark_processed_bytes(to_read_in_file as u64);

                if current_file.is_broken {
                    // no need to read.
                    continue;
                }

                if let Err(err) = update_hash_from_file(
                    current_file.index,
                    current_file.fi,
                    pos,
                    self.files,
                    &mut computed_hash,
                    &mut read_buffer,
                    to_read_in_file,
                ) {
                    debug!(
                        "error reading from file {} ({:?}) at {}: {:#}",
                        current_file.index, current_file.fi.relative_filename, pos, &err
                    );
                    current_file.is_broken = true;
                    some_files_broken = true;
                }
            }

            progress.fetch_add(piece_info.len as u64, Ordering::Relaxed);

            if some_files_broken {
                trace!(
                    "piece {} had errors, marking as needed",
                    piece_info.piece_index
                );
            } else if self
                .torrent
                .info()
                .compare_hash(piece_info.piece_index.get(), computed_hash.finish())
                .context("bug: either torrent info broken or we have a bug - piece index invalid")?
            {
                have_pieces.set(piece_info.piece_index.get() as usize, true);
            }

            if last_checkpoint.elapsed() >= Duration::from_secs(1) {
                on_checkpoint(piece_info.piece_index.get() + 1, &have_pieces);
                last_checkpoint = Instant::now();
            }
        }

        Ok(InitialCheckResult::Completed(have_pieces))
    }

    pub fn check_piece(&self, piece_index: ValidPieceIndex) -> anyhow::Result<bool> {
        if cfg!(feature = "_disable_disk_write_net_benchmark") {
            return Ok(true);
        }

        let mut h = Sha1::new();
        let piece_length = self.torrent.lengths().piece_length(piece_index);
        let mut absolute_offset = self.torrent.lengths().piece_offset(piece_index);
        let mut buf = vec![0u8; std::cmp::min(65536, piece_length as usize)];

        let mut piece_remaining_bytes = piece_length as usize;

        for (file_idx, fi) in self.file_infos.iter().enumerate() {
            let file_len = fi.len;
            if absolute_offset > file_len {
                absolute_offset -= file_len;
                continue;
            }
            let file_remaining_len = file_len - absolute_offset;

            let to_read_in_file: usize =
                std::cmp::min(file_remaining_len, piece_remaining_bytes as u64).try_into()?;
            trace!(
                "piece={}, file_idx={}, seeking to {}",
                piece_index, file_idx, absolute_offset,
            );
            update_hash_from_file(
                file_idx,
                fi,
                absolute_offset,
                self.files,
                &mut h,
                &mut buf,
                to_read_in_file,
            )
            .with_context(|| {
                format!(
                    "error reading {to_read_in_file} bytes, file_id: {file_idx} (\"{:?}\")",
                    fi.relative_filename
                )
            })?;

            piece_remaining_bytes -= to_read_in_file;

            if piece_remaining_bytes == 0 {
                break;
            }

            absolute_offset = 0;
        }

        match self
            .torrent
            .info()
            .compare_hash(piece_index.get(), h.finish())
        {
            Some(true) => {
                trace!("piece={} hash matches", piece_index);
                Ok(true)
            }
            Some(false) => {
                let piece_length = self.torrent.lengths().piece_length(piece_index);
                let absolute_offset = self.torrent.lengths().piece_offset(piece_index);
                warn!(
                    piece_length,
                    absolute_offset, "the piece={} hash does not match", piece_index
                );
                Ok(false)
            }
            None => {
                // this is probably a bug?
                warn!("compare_hash() did not find the piece");
                anyhow::bail!("compare_hash() did not find the piece");
            }
        }
    }

    pub fn read_chunk(
        &self,
        who_sent: PeerHandle,
        chunk_info: &ChunkInfo,
        result_buf: &mut [u8],
    ) -> anyhow::Result<()> {
        if result_buf.len() < chunk_info.size as usize {
            anyhow::bail!("read_chunk(): not enough capacity in the provided buffer")
        }
        let mut absolute_offset = self.torrent.lengths().chunk_absolute_offset(chunk_info);
        let mut buf = result_buf;

        for (file_idx, file_info) in self.file_infos.iter().enumerate() {
            let file_len = file_info.len;
            if absolute_offset > file_len {
                absolute_offset -= file_len;
                continue;
            }
            let file_remaining_len = file_len - absolute_offset;
            let to_read_in_file = std::cmp::min(file_remaining_len, buf.len() as u64).try_into()?;

            trace!(
                "piece={}, handle={}, file_idx={}, seeking to {}. To read chunk: {:?}",
                chunk_info.piece_index, who_sent, file_idx, absolute_offset, &chunk_info
            );
            if file_info.attrs.padding {
                buf[..to_read_in_file].fill(0);
            } else {
                self.files
                    .pread_exact(file_idx, absolute_offset, &mut buf[..to_read_in_file])
                    .with_context(|| {
                        format!("error reading {file_idx} bytes, file_id: {to_read_in_file}")
                    })?;
            }

            buf = &mut buf[to_read_in_file..];

            if buf.is_empty() {
                break;
            }

            absolute_offset = 0;
        }

        Ok(())
    }

    pub fn write_chunk(
        &self,
        who_sent: PeerHandle,
        data: &Piece<ByteBuf<'a>>,
        chunk_info: &ChunkInfo,
    ) -> anyhow::Result<()> {
        let mut absolute_offset = self.torrent.lengths().chunk_absolute_offset(chunk_info);
        let mut data = DoubleBufHelper::new(data.data().0, data.data().1);

        for (file_idx, file_info) in self.file_infos.iter().enumerate() {
            let file_len = file_info.len;
            if absolute_offset > file_len {
                absolute_offset -= file_len;
                continue;
            }

            let remaining_len = file_len - absolute_offset;
            let to_write = std::cmp::min(data.len() as u64, remaining_len).try_into()?;

            trace!(
                "piece={}, chunk={:?}, handle={}, begin={}, file={}, writing {} bytes at {}",
                chunk_info.piece_index,
                chunk_info,
                who_sent,
                chunk_info.offset,
                file_idx,
                to_write,
                absolute_offset
            );
            let slices = data.as_ioslices(to_write);
            debug_assert_eq!(slices[0].len() + slices[1].len(), to_write);
            if !file_info.attrs.padding {
                let written = self
                    .files
                    .pwrite_all_vectored(file_idx, absolute_offset, slices)
                    .with_context(|| {
                        format!(
                            "error writing to file {file_idx} (\"{:?}\")",
                            file_info.relative_filename
                        )
                    })?;
                debug_assert_eq!(written, to_write);
            }
            data.advance(to_write);
            if data.is_empty() {
                break;
            }

            absolute_offset = 0;
        }

        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use std::{
        path::Path,
        sync::{
            Arc,
            atomic::{AtomicBool, AtomicU64, Ordering},
        },
    };

    use librqbit_core::torrent_metainfo::{TorrentMetaV1File, TorrentMetaV1Info};
    use parking_lot::Mutex;
    use sha1w::{ISha1, Sha1};

    use super::*;
    use crate::torrent_state::{ManagedTorrentShared, TorrentMetadata};

    struct MemStorage {
        files: Vec<Vec<u8>>,
        file_offsets: Vec<u64>,
        reads: Mutex<Vec<(usize, u64, usize)>>,
        pause_after_abs_offset: Option<(u64, Arc<AtomicBool>)>,
        progress_on_first_read: Mutex<Option<(Arc<AtomicU64>, Option<u64>)>>,
    }

    impl TorrentStorage for MemStorage {
        fn init(
            &mut self,
            _shared: &ManagedTorrentShared,
            _metadata: &TorrentMetadata,
        ) -> anyhow::Result<()> {
            Ok(())
        }

        fn pread_exact(&self, file_id: usize, offset: u64, buf: &mut [u8]) -> anyhow::Result<()> {
            {
                let mut guard = self.progress_on_first_read.lock();
                if let Some((counter, captured @ None)) = guard.as_mut() {
                    *captured = Some(counter.load(Ordering::Relaxed));
                }
            }
            self.reads.lock().push((file_id, offset, buf.len()));
            let start = usize::try_from(offset)?;
            let end = start + buf.len();
            buf.copy_from_slice(&self.files[file_id][start..end]);

            if let Some((threshold, pause_flag)) = &self.pause_after_abs_offset {
                let abs_end = self.file_offsets[file_id] + end as u64;
                if abs_end >= *threshold {
                    pause_flag.store(true, Ordering::Relaxed);
                }
            }
            Ok(())
        }

        fn pwrite_all(&self, _file_id: usize, _offset: u64, _buf: &[u8]) -> anyhow::Result<()> {
            unreachable!()
        }

        fn remove_file(&self, _file_id: usize, _filename: &Path) -> anyhow::Result<()> {
            Ok(())
        }

        fn remove_directory_if_empty(&self, _path: &Path) -> anyhow::Result<()> {
            Ok(())
        }

        fn ensure_file_length(&self, _file_id: usize, _length: u64) -> anyhow::Result<()> {
            Ok(())
        }

        fn take(&self) -> anyhow::Result<Box<dyn TorrentStorage>> {
            unreachable!()
        }
    }

    fn build_multifiles_fixture(
        piece_length: u32,
        expected_files: &[Vec<u8>],
        disk_files: Vec<Vec<u8>>,
    ) -> (
        ValidatedTorrentMetaV1Info<ByteBufOwned>,
        FileInfos,
        MemStorage,
    ) {
        let mut concat = Vec::new();
        for f in expected_files {
            concat.extend_from_slice(f);
        }
        let mut pieces = Vec::new();
        for chunk in concat.chunks(piece_length as usize) {
            let mut h = Sha1::new();
            h.update(chunk);
            pieces.extend_from_slice(&h.finish());
        }

        let info = TorrentMetaV1Info {
            name: Some(b"multi".as_slice().into()),
            pieces: ByteBufOwned::from(pieces),
            piece_length,
            length: None,
            md5sum: None,
            files: Some(
                expected_files
                    .iter()
                    .enumerate()
                    .map(|(i, f)| TorrentMetaV1File {
                        length: f.len() as u64,
                        path: vec![format!("file_{i}.bin").into_bytes().into()],
                        attr: None,
                        sha1: None,
                        symlink_path: None,
                    })
                    .collect(),
            ),
            attr: None,
            sha1: None,
            symlink_path: None,
            private: false,
        }
        .validate()
        .unwrap();

        let file_infos: FileInfos = info
            .iter_file_details_ext()
            .map(|fd| FileInfo {
                relative_filename: fd.details.filename.to_pathbuf(),
                offset_in_torrent: fd.offset,
                piece_range: fd.pieces,
                len: fd.details.len,
                attrs: fd.details.attrs(),
            })
            .collect();
        let file_offsets = file_infos.iter().map(|fi| fi.offset_in_torrent).collect();

        let storage = MemStorage {
            files: disk_files,
            file_offsets,
            reads: Mutex::new(Vec::new()),
            pause_after_abs_offset: None,
            progress_on_first_read: Mutex::new(None),
        };
        (info, file_infos, storage)
    }

    #[test]
    fn test_initial_check_resumes_multifile_with_zero_byte_and_boundaries() {
        let piece_len: u32 = 64;
        // File 0: 0 bytes
        // File 1: 64 bytes (exact piece 0 boundary)
        // File 2: 0 bytes (on piece boundary)
        // File 3: 40 bytes (piece 1 spans file 3 + file 4)
        // File 4: 180 bytes (pieces 1..=4, with truncated last piece of 28 bytes)
        // File 5: 0 bytes
        let expected_files = vec![
            vec![],
            vec![0x11u8; 64],
            vec![],
            vec![0x33u8; 40],
            vec![0x44u8; 180],
            vec![],
        ];
        let mut disk_files = expected_files.clone();
        // Corrupt piece 2 (starts at file 4 offset 24: 64 + 40 = 104, piece 2 is 128..192 -> file 4 offsets 24..88).
        disk_files[4][30] ^= 0xff;

        let (info, file_infos, storage_full) =
            build_multifiles_fixture(piece_len, &expected_files, disk_files.clone());
        let total_len = info.lengths().total_length();
        assert_eq!(info.lengths().total_pieces(), 5);

        let full_progress = AtomicU64::new(0);
        let no_pause = AtomicBool::new(false);
        let full_bf = match FileOps::new(&info, &storage_full, &file_infos)
            .initial_check(&full_progress, &no_pause, None, |_, _| {})
            .unwrap()
        {
            InitialCheckResult::Completed(bf) => bf,
            InitialCheckResult::Paused(_) => panic!("unexpected pause"),
        };
        assert_eq!(full_progress.load(Ordering::Relaxed), total_len);
        assert!(full_bf[0]);
        assert!(full_bf[1]);
        assert!(!full_bf[2]);
        assert!(full_bf[3]);
        assert!(full_bf[4]);

        // Test pausing at exact piece boundary (before piece 1, after reading piece 0 across file 0/1)
        // and pausing mid-way (before piece 3, after piece 2).
        for pause_at_piece in [1u32, 3u32] {
            let pause_flag = Arc::new(AtomicBool::new(false));
            let (_, _, mut storage_p1) =
                build_multifiles_fixture(piece_len, &expected_files, disk_files.clone());
            storage_p1.pause_after_abs_offset = Some((
                u64::from(pause_at_piece) * u64::from(piece_len),
                pause_flag.clone(),
            ));

            let progress_p1 = AtomicU64::new(0);
            let mut checkpoint_seen = None;
            let paused = match FileOps::new(&info, &storage_p1, &file_infos)
                .initial_check(&progress_p1, &pause_flag, None, |next, bf| {
                    checkpoint_seen = Some((next, bf.as_raw_slice().to_vec()));
                })
                .unwrap()
            {
                InitialCheckResult::Paused(cp) => cp,
                InitialCheckResult::Completed(_) => {
                    panic!("expected pause at piece {pause_at_piece}")
                }
            };

            assert_eq!(paused.next_piece, pause_at_piece);
            assert_eq!(
                progress_p1.load(Ordering::Relaxed),
                u64::from(pause_at_piece) * u64::from(piece_len)
            );
            assert_eq!(
                checkpoint_seen,
                Some((paused.next_piece, paused.have_pieces.clone()))
            );

            // Corrupt bits >= next_piece to verify defensive zeroing on resume.
            let mut poisoned = paused.clone();
            let mut bf = BF::from_boxed_slice(poisoned.have_pieces.into_boxed_slice());
            for idx in (pause_at_piece as usize)..bf.len() {
                bf.set(idx, true);
            }
            poisoned.have_pieces = bf.as_raw_slice().to_vec();

            // Resume pass with fresh storage and progress starting at 0 (initial_check must set it).
            let (_, _, storage_p2) =
                build_multifiles_fixture(piece_len, &expected_files, disk_files.clone());
            let progress_p2 = Arc::new(AtomicU64::new(0));
            *storage_p2.progress_on_first_read.lock() = Some((progress_p2.clone(), None));
            let pause_p2 = AtomicBool::new(false);

            let resumed_bf = match FileOps::new(&info, &storage_p2, &file_infos)
                .initial_check(&progress_p2, &pause_p2, Some(poisoned), |_, _| {})
                .unwrap()
            {
                InitialCheckResult::Completed(bf) => bf,
                InitialCheckResult::Paused(_) => panic!("unexpected pause on resume"),
            };

            assert_eq!(resumed_bf, full_bf);
            assert_eq!(progress_p2.load(Ordering::Relaxed), total_len);

            let min_abs_read = storage_p2
                .reads
                .lock()
                .iter()
                .map(|&(fid, off, _)| storage_p2.file_offsets[fid] + off)
                .min()
                .unwrap();
            let expected_start_offset = u64::from(pause_at_piece) * u64::from(piece_len);
            assert_eq!(min_abs_read, expected_start_offset);
            assert_eq!(
                storage_p2.progress_on_first_read.lock().as_ref().unwrap().1,
                Some(expected_start_offset)
            );
        }

        // Test resume when next_piece == total_pieces (already finished checking all pieces).
        let (_, _, storage_done) =
            build_multifiles_fixture(piece_len, &expected_files, disk_files.clone());
        let progress_done = AtomicU64::new(0);
        let done_cp = CheckProgress {
            next_piece: info.lengths().total_pieces(),
            have_pieces: full_bf.as_raw_slice().to_vec(),
        };
        let done_bf = match FileOps::new(&info, &storage_done, &file_infos)
            .initial_check(&progress_done, &no_pause, Some(done_cp), |_, _| {})
            .unwrap()
        {
            InitialCheckResult::Completed(bf) => bf,
            InitialCheckResult::Paused(_) => panic!("unexpected pause"),
        };
        assert_eq!(done_bf, full_bf);
        assert_eq!(progress_done.load(Ordering::Relaxed), total_len);
        assert!(storage_done.reads.lock().is_empty());

        // Test invalid resume (wrong bitfield length / out-of-range next_piece) falls back to 0.
        let (_, _, storage_bad) = build_multifiles_fixture(piece_len, &expected_files, disk_files);
        let progress_bad = AtomicU64::new(999);
        let bad_cp = CheckProgress {
            next_piece: info.lengths().total_pieces() + 1,
            have_pieces: vec![0xff; info.lengths().piece_bitfield_bytes()],
        };
        let bad_bf = match FileOps::new(&info, &storage_bad, &file_infos)
            .initial_check(&progress_bad, &no_pause, Some(bad_cp), |_, _| {})
            .unwrap()
        {
            InitialCheckResult::Completed(bf) => bf,
            InitialCheckResult::Paused(_) => panic!("unexpected pause"),
        };
        assert_eq!(bad_bf, full_bf);
        assert_eq!(progress_bad.load(Ordering::Relaxed), total_len);
    }
}
