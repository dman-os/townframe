//! The download ledger on a directory: one subdirectory per ciphertext holding the decryption
//! header facts (`meta.bin`, a fixed 27-byte layout) and the decrypted plaintext prefix
//! (`spill.bin`).

use std::path::PathBuf;

use big_blobs::encrypt::DownloadLedger;
use big_blobs::encrypt::HeaderFacts;
use big_blobs::encrypt::Padding;
use big_blobs::encrypt::Spill;
use big_blobs::encrypt::SpillStream;
use bytes::Bytes;
use iroh_blobs::Hash;
use tokio::io::AsyncReadExt as _;
use tokio::io::AsyncSeekExt as _;
use tokio::io::AsyncWriteExt as _;
use utils_rs::prelude::Res;
use utils_rs::prelude::eyre;

pub struct FsDownloadLedger {
    root: PathBuf,
}

const LEDGER_META: [u8; 5] = *b"dcbr\x01";
const LEDGER_META_LEN: usize = 27;
/// How much of the spill one read of it pulls.
const SPILL_READ_OCTETS: usize = 64 * 1024;

impl FsDownloadLedger {
    pub fn new(root: impl Into<PathBuf>) -> Self {
        Self { root: root.into() }
    }

    fn dir_for(&self, ct_hash: &Hash) -> PathBuf {
        self.root
            .join(data_encoding::BASE64URL_NOPAD.encode(ct_hash.as_bytes()))
    }

    fn spill_path(&self, ct_hash: &Hash) -> PathBuf {
        self.dir_for(ct_hash).join("spill.bin")
    }

    fn meta_path(&self, ct_hash: &Hash) -> PathBuf {
        self.dir_for(ct_hash).join("meta.bin")
    }
}

struct FileSpill(tokio::fs::File);

#[async_trait::async_trait]
impl Spill for FileSpill {
    async fn append(&mut self, bytes: Bytes) -> std::io::Result<()> {
        self.0.write_all(&bytes).await
    }

    async fn finish(mut self: Box<Self>) -> std::io::Result<()> {
        self.0.flush().await
    }
}

#[async_trait::async_trait]
impl DownloadLedger for FsDownloadLedger {
    async fn meta(&self, c_hash: &Hash) -> Res<Option<(HeaderFacts, Padding)>> {
        let bytes = match tokio::fs::read(self.meta_path(c_hash)).await {
            Ok(read) => read,
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(None),
            Err(error) => return Err(error.into()),
        };
        eyre::ensure!(
            bytes.len() == LEDGER_META_LEN,
            "corrupt download ledger meta"
        );
        eyre::ensure!(
            bytes[..LEDGER_META.len()] == LEDGER_META[..],
            "foreign download ledger meta"
        );
        let salt = bytes[5..21].try_into().expect("16 salt octets");
        let rs = u32::from_be_bytes(bytes[21..25].try_into().expect("4 record size octets"));
        let idlen = bytes[25];
        let padding = match bytes[26] {
            1 => Padding::Padme,
            other => eyre::bail!("unknown padding tag {other}"),
        };
        Ok(Some((HeaderFacts { salt, rs, idlen }, padding)))
    }

    async fn set_meta(&self, c_hash: &Hash, facts: HeaderFacts, padding: Padding) -> Res<()> {
        tokio::fs::create_dir_all(self.dir_for(c_hash)).await?;
        let mut buf = Vec::with_capacity(LEDGER_META_LEN);
        buf.extend_from_slice(&LEDGER_META);
        buf.extend_from_slice(&facts.salt);
        buf.extend_from_slice(&facts.rs.to_be_bytes());
        buf.push(facts.idlen);
        buf.push(match padding {
            Padding::Padme => 1,
        });
        eyre::ensure!(buf.len() == LEDGER_META_LEN, "meta layout drifted");
        let path = self.meta_path(c_hash);
        let tmp = path.with_extension("tmp");
        tokio::fs::write(&tmp, &buf).await?;
        tokio::fs::rename(&tmp, path).await?;
        Ok(())
    }

    async fn spill_len(&self, c_hash: &Hash) -> Res<u64> {
        match tokio::fs::metadata(self.spill_path(c_hash)).await {
            Ok(meta) => Ok(meta.len()),
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(0),
            Err(error) => Err(error.into()),
        }
    }

    async fn open_spill(&self, c_hash: &Hash, keep: Option<u64>) -> Res<Box<dyn Spill>> {
        tokio::fs::create_dir_all(self.dir_for(c_hash)).await?;
        let mut options = tokio::fs::OpenOptions::new();
        options.write(true).create(true);
        // Nothing but a fresh spill may truncate on open: a resumed one is cut to `keep` below.
        options.truncate(keep.is_none());
        let mut file = options.open(self.spill_path(c_hash)).await?;
        if let Some(keep) = keep {
            file.set_len(keep).await?;
            file.seek(std::io::SeekFrom::Start(keep)).await?;
        }
        Ok(Box::new(FileSpill(file)))
    }

    fn read_spill(&self, c_hash: &Hash) -> SpillStream {
        let path = self.spill_path(c_hash);
        Box::pin(futures::stream::try_unfold(None, move |file| {
            let path = path.clone();
            async move {
                let mut file = match file {
                    Some(file) => file,
                    None => tokio::fs::File::open(&path).await?,
                };
                let mut buffer = vec![0_u8; SPILL_READ_OCTETS];
                let read = file.read(&mut buffer).await?;
                if read == 0 {
                    return Ok(None);
                }
                buffer.truncate(read);
                Ok(Some((Bytes::from(buffer), Some(file))))
            }
        }))
    }

    async fn clear(&self, c_hash: &Hash) -> Res<()> {
        match tokio::fs::remove_dir_all(self.dir_for(c_hash)).await {
            Ok(()) => Ok(()),
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(()),
            Err(error) => Err(error.into()),
        }
    }
}

#[cfg(test)]
mod tests {
    use futures::StreamExt as _;

    use super::*;

    async fn spilled(ledger: &FsDownloadLedger, hash: &Hash) -> Vec<u8> {
        let mut out = Vec::new();
        let mut stream = ledger.read_spill(hash);
        while let Some(chunk) = stream.next().await {
            out.extend_from_slice(&chunk.unwrap());
        }
        out
    }

    /// What an interrupted download leaves is what the next attempt reads back: the header
    /// facts, and the spill cut to whole records and appended to, until the ledger is cleared.
    #[tokio::test]
    async fn a_ledger_records_progress_reads_it_back_and_clears() {
        let directory = tempfile::tempdir().unwrap();
        let ledger = FsDownloadLedger::new(directory.path());
        let hash = Hash::new(b"ciphertext");

        assert!(ledger.meta(&hash).await.unwrap().is_none());
        assert_eq!(ledger.spill_len(&hash).await.unwrap(), 0);

        let facts = HeaderFacts {
            salt: [9; 16],
            rs: 4096,
            idlen: 0,
        };
        ledger.set_meta(&hash, facts, Padding::Padme).await.unwrap();
        let (read, padding) = ledger.meta(&hash).await.unwrap().unwrap();
        assert_eq!((read.salt, read.rs, read.idlen), (facts.salt, 4096, 0));
        assert!(matches!(padding, Padding::Padme));

        let mut spill = ledger.open_spill(&hash, None).await.unwrap();
        spill.append(Bytes::from_static(b"abcdef")).await.unwrap();
        spill.finish().await.unwrap();
        assert_eq!(ledger.spill_len(&hash).await.unwrap(), 6);

        // A resumed attempt keeps whole records only and appends after them.
        let mut spill = ledger.open_spill(&hash, Some(4)).await.unwrap();
        spill.append(Bytes::from_static(b"XY")).await.unwrap();
        spill.finish().await.unwrap();
        assert_eq!(spilled(&ledger, &hash).await, b"abcdXY");

        ledger.clear(&hash).await.unwrap();
        assert!(ledger.meta(&hash).await.unwrap().is_none());
        assert_eq!(ledger.spill_len(&hash).await.unwrap(), 0);
        // Clearing what is not there changes nothing.
        ledger.clear(&hash).await.unwrap();
    }
}
