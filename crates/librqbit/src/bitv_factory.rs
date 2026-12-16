use crate::{api::TorrentIdOrHash, bitv::BitV, type_aliases::BF};

const CHECK_PROGRESS_MAGIC: [u8; 4] = *b"RQC1";

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CheckProgress {
    pub next_piece: u32,
    pub have_pieces: Vec<u8>,
}

impl CheckProgress {
    pub fn to_bytes(&self) -> Vec<u8> {
        let mut out = Vec::with_capacity(8 + self.have_pieces.len());
        out.extend_from_slice(&CHECK_PROGRESS_MAGIC);
        out.extend_from_slice(&self.next_piece.to_le_bytes());
        out.extend_from_slice(&self.have_pieces);
        out
    }

    pub fn from_bytes(bytes: &[u8]) -> Option<Self> {
        if bytes.len() < 8 || bytes[..4] != CHECK_PROGRESS_MAGIC {
            return None;
        }
        let next_piece = u32::from_le_bytes(bytes[4..8].try_into().ok()?);
        Some(Self {
            next_piece,
            have_pieces: bytes[8..].to_vec(),
        })
    }
}

#[async_trait::async_trait]
pub trait BitVFactory: Send + Sync {
    async fn load(&self, id: TorrentIdOrHash) -> anyhow::Result<Option<Box<dyn BitV>>>;
    async fn clear(&self, id: TorrentIdOrHash) -> anyhow::Result<()>;
    async fn store_initial_check(
        &self,
        id: TorrentIdOrHash,
        b: BF,
    ) -> anyhow::Result<Box<dyn BitV>>;

    async fn load_check_progress(
        &self,
        _id: TorrentIdOrHash,
    ) -> anyhow::Result<Option<CheckProgress>> {
        Ok(None)
    }

    async fn store_check_progress(
        &self,
        _id: TorrentIdOrHash,
        _progress: &CheckProgress,
    ) -> anyhow::Result<()> {
        Ok(())
    }

    async fn clear_check_progress(&self, _id: TorrentIdOrHash) -> anyhow::Result<()> {
        Ok(())
    }
}

pub struct NonPersistentBitVFactory {}

#[async_trait::async_trait]
impl BitVFactory for NonPersistentBitVFactory {
    async fn load(&self, _: TorrentIdOrHash) -> anyhow::Result<Option<Box<dyn BitV>>> {
        Ok(None)
    }

    async fn clear(&self, _id: TorrentIdOrHash) -> anyhow::Result<()> {
        Ok(())
    }

    async fn store_initial_check(
        &self,
        _id: TorrentIdOrHash,
        b: BF,
    ) -> anyhow::Result<Box<dyn BitV>> {
        Ok(Box::new(b))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_check_progress_roundtrip() {
        let cases = [
            CheckProgress {
                next_piece: 0,
                have_pieces: vec![],
            },
            CheckProgress {
                next_piece: 42,
                have_pieces: vec![0b1011_0100, 0x00, 0xff],
            },
            CheckProgress {
                next_piece: u32::MAX,
                have_pieces: vec![0xaa; 16],
            },
        ];

        for case in cases {
            let encoded = case.to_bytes();
            assert_eq!(&encoded[..4], b"RQC1");
            assert_eq!(encoded.len(), 8 + case.have_pieces.len());
            assert_eq!(CheckProgress::from_bytes(&encoded), Some(case));
        }
    }

    #[test]
    fn test_check_progress_rejects_malformed() {
        assert_eq!(CheckProgress::from_bytes(b""), None);
        assert_eq!(CheckProgress::from_bytes(b"RQC1"), None);
        assert_eq!(CheckProgress::from_bytes(b"RQC1\x01\x00\x00"), None);
        assert_eq!(CheckProgress::from_bytes(b"RQC0\x01\x00\x00\x00"), None);
        assert_eq!(CheckProgress::from_bytes(b"BAD!\x01\x00\x00\x00\xff"), None);
    }
}
