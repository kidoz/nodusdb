//! Durable evidence for an LSM WAL. The manifest owns the generation and
//! copies each final seal, so losing a companion file cannot revoke a seal.
use super::*;
use anyhow::{bail, ensure};
use nodus_common::versioned::{Envelope, decode, encode};
use sha2::{Digest, Sha256};

#[derive(Clone, Debug, Serialize, Deserialize, Eq, PartialEq)]
pub struct WalSeal {
    pub generation: [u8; 16],
    pub segment: u64,
    pub length: u64,
    pub digest: [u8; 32],
}

fn hasher(generation: [u8; 16], segment: u64) -> Sha256 {
    Sha256::new()
        .chain_update(b"NodusDB/WAL/v2")
        .chain_update(generation)
        .chain_update(segment.to_le_bytes())
}

fn hash_prefix(
    path: &Path,
    generation: [u8; 16],
    segment: u64,
    length: u64,
) -> anyhow::Result<Sha256> {
    let mut hash = hasher(generation, segment);
    let mut reader = File::open(path)?.take(length);
    let mut buf = [0; 32768];
    loop {
        let n = reader.read(&mut buf)?;
        if n == 0 {
            break;
        }
        hash.update(&buf[..n]);
    }
    ensure!(
        reader.limit() == 0,
        "short WAL prefix at {}",
        path.display()
    );
    Ok(hash)
}

pub(super) struct Tracker {
    pub segment: u64,
    pub generation: [u8; 16],
    // Updated under the append lock, including the atomic legacy undo path.
    state: Mutex<(u64, Sha256)>,
}
impl Tracker {
    pub fn reset(&self, path: &Path, length: u64) -> anyhow::Result<()> {
        *self.state.lock().unwrap() = (
            length,
            hash_prefix(path, self.generation, self.segment, length)?,
        );
        Ok(())
    }
    pub fn offset(&self) -> u64 {
        self.state.lock().unwrap().0
    }
    pub fn append(&self, frame: &[u8]) {
        let mut state = self.state.lock().unwrap();
        state.0 += frame.len() as u64;
        state.1.update(frame);
    }
}

impl WalSeal {
    fn bytes(&self) -> Vec<u8> {
        let mut data = self.segment.to_le_bytes().to_vec();
        data.extend_from_slice(&self.length.to_le_bytes());
        data.extend_from_slice(&self.generation);
        data.extend_from_slice(&self.digest);
        data.extend_from_slice(&crc32(&data).to_le_bytes());
        encode(2, &data)
    }

    /// Require the exact bytes that rotation certified, including the header.
    pub fn verify_archive(&self, path: &Path, bytes: &[u8]) -> anyhow::Result<()> {
        ensure!(
            Self::read(path, self.segment)? == *self,
            "WAL seal mismatch at {}",
            path.display()
        );
        let hash: [u8; 32] = hasher(self.generation, self.segment)
            .chain_update(bytes)
            .finalize()
            .into();
        ensure!(
            self.length == bytes.len() as u64 && self.digest == hash,
            "sealed WAL content mismatch at {}",
            path.display()
        );
        Ok(())
    }

    pub fn read(path: &Path, segment: u64) -> anyhow::Result<Self> {
        match read_marker(path, segment, true)? {
            Some(Marker::Bound(seal)) => Ok(seal),
            _ => bail!("missing generation-bound WAL marker at {}", path.display()),
        }
    }
}

pub(super) fn marked_end(path: &Path) -> anyhow::Result<Option<u64>> {
    let Some(segment) = path
        .file_name()
        .and_then(|n| n.to_str())
        .and_then(|s| s.strip_suffix(".log"))
        .and_then(|s| s.parse().ok())
    else {
        return Ok(None);
    };
    Ok(read_marker(path, segment, false)?.map(|m| match m {
        Marker::Legacy(n) => n,
        Marker::Bound(seal) => seal.length,
    }))
}

enum Marker {
    Legacy(u64),
    Bound(WalSeal),
}
fn read_marker(path: &Path, segment: u64, required: bool) -> anyhow::Result<Option<Marker>> {
    let marker = path.with_extension("log.sync");
    let file = match File::open(&marker) {
        Ok(f) => f,
        Err(e) if !required && e.kind() == std::io::ErrorKind::NotFound => return Ok(None),
        Err(e) => {
            return Err(e).with_context(|| format!("reading WAL sync marker {}", marker.display()));
        }
    };
    let mut buf = Vec::new();
    file.take(75).read_to_end(&mut buf)?;
    let Envelope::Versioned {
        version,
        payload: p,
    } = decode(&buf)
    else {
        bail!("invalid WAL marker {}", marker.display())
    };
    ensure!(
        matches!((version, p.len()), (1, 20) | (2, 68))
            && p[..8] == segment.to_le_bytes()
            && crc32(&p[..p.len() - 4]).to_le_bytes() == p[p.len() - 4..],
        "invalid WAL sync marker {}",
        marker.display()
    );
    let length = u64::from_le_bytes(p[8..16].try_into()?);
    Ok(Some(if version == 1 {
        Marker::Legacy(length)
    } else {
        Marker::Bound(WalSeal {
            segment,
            length,
            generation: p[16..32].try_into()?,
            digest: p[32..64].try_into()?,
        })
    }))
}

/// Darwin fcntl(2) orders all previously fsynced data on the same device
/// before subsequent writes. The barrier syncs the staged marker itself,
/// so neither the marker nor its WAL prefix can lag the rename. Only the
/// final directory F_FULLFSYNC drains the device and permits an ack.
#[cfg(target_os = "macos")]
fn order_before_rename(wal: &File, marker: &File, dir: &File) -> anyhow::Result<bool> {
    use nix::errno::Errno;
    use nix::fcntl::{FcntlArg, fcntl};
    use std::os::unix::fs::MetadataExt;

    let dev = dir.metadata()?.dev();
    if wal.metadata()?.dev() != dev || marker.metadata()?.dev() != dev {
        return Ok(false);
    }
    nix::unistd::fsync(wal)?;
    match fcntl(marker, FcntlArg::F_BARRIERFSYNC) {
        Ok(_) => Ok(true),
        Err(Errno::EINVAL | Errno::ENOTSUP | Errno::ENOTTY | Errno::EOPNOTSUPP) => Ok(false),
        Err(e) => Err(e.into()),
    }
}

impl FileWalEngine {
    /// Enable tracking on a validated, repaired segment. Restore the running
    /// hash once, never rescan the historical prefix on a normal commit.
    pub fn track_generation(mut self, segment: u64, generation: [u8; 16]) -> anyhow::Result<Self> {
        let length = self.file.lock().unwrap().metadata()?.len();
        let hash = hash_prefix(&self.path, generation, segment, length)?;
        self.tracker = Some(Tracker {
            segment,
            generation,
            state: Mutex::new((length, hash)),
        });
        Ok(self)
    }

    pub(super) fn publish_synced_prefix(&self, file: &File) -> anyhow::Result<()> {
        let Some(tracker) = &self.tracker else {
            file.sync_data()?;
            return Ok(());
        };
        let bytes = {
            let state = tracker.state.lock().unwrap();
            ensure!(
                state.0 == file.metadata()?.len(),
                "WAL length changed outside the writer"
            );
            WalSeal {
                generation: tracker.generation,
                segment: tracker.segment,
                length: state.0,
                digest: state.1.clone().finalize().into(),
            }
            .bytes()
        };
        let dir = self.path.parent().context("missing WAL directory")?;
        let mut stage = tempfile::NamedTempFile::new_in(dir)?;
        stage.write_all(&bytes)?;
        let directory = File::open(dir)?;
        #[cfg(target_os = "macos")]
        let ordered = order_before_rename(file, stage.as_file(), &directory)?;
        #[cfg(not(target_os = "macos"))]
        let ordered = false;
        if !ordered {
            file.sync_data()?;
        }
        #[cfg(test)]
        publication_checkpoint(&self.path, "after-sync");
        if !ordered {
            stage.as_file().sync_all()?;
        }
        #[cfg(test)]
        publication_checkpoint(&self.path, "before-marker");
        stage.persist(self.path.with_extension("log.sync"))?;
        #[cfg(test)]
        publication_checkpoint(&self.path, "after-marker");
        #[cfg(target_os = "macos")]
        if ordered {
            // A plain fsync fallback here could acknowledge volatile data.
            // Propagate even unsupported-operation failures at this point.
            nix::fcntl::fcntl(&directory, nix::fcntl::FcntlArg::F_FULLFSYNC)?;
        }
        if !ordered {
            directory.sync_all()?;
        }
        #[cfg(test)]
        publication_checkpoint(&self.path, "after-directory");
        Ok(())
    }

    pub fn verify_synced_prefix(
        path: &Path,
        segment: u64,
        valid_end: u64,
        required: bool,
    ) -> anyhow::Result<()> {
        match read_marker(path, segment, required)? {
            Some(Marker::Bound(seal)) => seal.verify_prefix(path, valid_end)?,
            Some(Marker::Legacy(n)) => ensure!(
                valid_end >= n,
                "WAL {} ends before synced offset {n}",
                path.display()
            ),
            None => (),
        }
        Ok(())
    }
}
impl WalSeal {
    fn verify_prefix(&self, path: &Path, valid_end: u64) -> anyhow::Result<()> {
        ensure!(
            valid_end >= self.length,
            "WAL {} ends before synced offset {}",
            path.display(),
            self.length
        );
        let digest: [u8; 32] = hash_prefix(path, self.generation, self.segment, self.length)?
            .finalize()
            .into();
        ensure!(
            digest == self.digest,
            "WAL prefix digest mismatch at {}",
            path.display()
        );
        Ok(())
    }
}
impl WalRecoveryScan {
    pub fn verify_bound(
        &self,
        id: u64,
        generation: [u8; 16],
        expected: Option<&WalSeal>,
    ) -> anyhow::Result<()> {
        let seal = WalSeal::read(&self.path, id)?;
        ensure!(
            seal.generation == generation,
            "WAL generation mismatch at {}",
            self.path.display()
        );
        if let Some(expected) = expected {
            ensure!(
                expected == &seal && seal.length == self.file_len,
                "sealed WAL mismatch at {}",
                self.path.display()
            );
        }
        seal.verify_prefix(&self.path, self.valid_end)
    }
}

impl WalRecoveryScan {
    /// LSM recovery is single-writer. A failed evidence write must leave the
    /// source intact. The digest makes a crash before truncation idempotent.
    pub fn preserve_tail(&self, segment: u64) -> anyhow::Result<()> {
        if !self.needs_repair() {
            return Ok(());
        }
        let dir = self.path.parent().context("missing WAL directory")?;
        let mut source = File::open(&self.path)?;
        ensure!(
            source.metadata()?.len() == self.file_len,
            "WAL changed before tail preservation"
        );
        source.seek(SeekFrom::Start(self.valid_end))?;
        let size = self.file_len - self.valid_end;
        ensure!(
            size <= 16 * 1024 * 1024,
            "WAL tail too large to preserve automatically"
        );
        let mut tail = vec![0; size as usize];
        source.read_exact(&mut tail)?;
        let suffix: String = Sha256::digest(&tail)
            .iter()
            .map(|b| format!("{b:02x}"))
            .collect();
        let name = format!("WAL_TAIL_V1-{segment}-{}-{suffix}", self.valid_end);
        let path = dir.join(name);
        if path.try_exists()? {
            ensure!(
                std::fs::metadata(&path)?.len() == size && std::fs::read(&path)? == tail,
                "existing WAL tail evidence differs"
            );
        } else {
            let mut used = size;
            let mut count = 1;
            for entry in std::fs::read_dir(dir)? {
                let entry = entry?;
                if entry
                    .file_name()
                    .to_string_lossy()
                    .starts_with("WAL_TAIL_V1-")
                {
                    used = used.saturating_add(entry.metadata()?.len());
                    count += 1;
                }
            }
            ensure!(
                used <= 64 * 1024 * 1024 && count <= 4096,
                "WAL tail evidence limit reached, move preserved tails to offline storage"
            );
            let mut stage = tempfile::NamedTempFile::new_in(dir)?;
            stage.write_all(&tail)?;
            stage.as_file().sync_all()?;
            stage.persist_noclobber(&path)?;
        }
        File::open(dir)?.sync_all()?;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    fn open(path: &Path) -> FileWalEngine {
        FileWalEngine::new(path)
            .unwrap()
            .track_generation(1, [42; 16])
            .unwrap()
    }
    fn checkpoint(ts: Timestamp) -> WalRecord {
        WalRecord::V1(WalRecordV1::Checkpoint { ts })
    }

    #[test]
    fn interrupted_publication_preserves_previous_or_next_marker() {
        if let Some(path) = std::env::var_os("NODUS_TEST_REPAIR_WAL") {
            let wal = open(Path::new(&path));
            wal.append(checkpoint(2)).unwrap();
            wal.sync().unwrap();
            panic!("publication interruption was not reached")
        }
        for point in [
            "before-sync",
            "after-sync",
            "before-marker",
            "after-marker",
            "after-directory",
        ] {
            let d = tempfile::tempdir().unwrap();
            let path = d.path().join("1.log");
            let wal = open(&path);
            wal.append(checkpoint(1)).unwrap();
            wal.sync().unwrap();
            drop(wal);
            let old = WalSeal::read(&path, 1).unwrap();
            let status=std::process::Command::new(std::env::current_exe().unwrap())
                .args(["--exact","synced_prefix::tests::interrupted_publication_preserves_previous_or_next_marker"])
                .env("NODUS_TEST_REPAIR_WAL",&path).env("NODUS_TEST_REPAIR_BOUNDARY",point).status().unwrap();
            assert_eq!(status.code(), Some(74));
            let new = WalSeal::read(&path, 1).unwrap();
            assert_eq!(
                new != old,
                matches!(point, "after-marker" | "after-directory")
            );
            let scan = FileWalEngine::scan(&path, None).unwrap();
            scan.verify_bound(1, [42; 16], None).unwrap();
            assert_eq!(scan.records().len(), 2);
        }
    }

    #[test]
    fn header_damage_and_non_boundary_seals_are_rejected() {
        let d = tempfile::tempdir().unwrap();
        let path = d.path().join("1.log");
        let wal = open(&path);
        wal.append(checkpoint(1)).unwrap();
        wal.sync().unwrap();
        let mut frame = std::fs::read(&path).unwrap();
        for bit in 0..frame_v2::HEADER * 8 {
            frame[bit / 8] ^= 1 << (bit % 8);
            assert!(
                FileWalEngine::inspect_bytes("1.log", &frame, None).is_err(),
                "bit {bit}"
            );
            frame[bit / 8] ^= 1 << (bit % 8);
        }
        assert!(FileWalEngine::inspect_bytes("2.log", &frame, None).is_err());
        let mut seal = WalSeal::read(&path, 1).unwrap();
        seal.length -= 1;
        seal.digest = hash_prefix(&path, [42; 16], 1, seal.length)
            .unwrap()
            .finalize()
            .into();
        std::fs::write(path.with_extension("log.sync"), seal.bytes()).unwrap();
        assert!(
            wal.recover()
                .unwrap_err()
                .to_string()
                .contains("splits a frame")
        );
        assert_eq!(std::fs::read(path).unwrap(), frame);
    }
}
