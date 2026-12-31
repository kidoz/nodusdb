mod frame_v2;
pub use frame_v2::VerifiedCommit;
mod synced_prefix;
pub use synced_prefix::WalSeal;

use aes_gcm::aead::{Aead, KeyInit};
use aes_gcm::{Aes256Gcm, Key, Nonce};
use anyhow::Context;
use crc32fast::hash as crc32;
use nodus_storage_api::{Timestamp, TxnId};
use rand::Rng;
use serde::{Deserialize, Serialize};
use std::fs::{File, OpenOptions};
use std::io::{BufReader, Cursor, Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};

#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum WalRecordV1 {
    /// First record of a rotated WAL segment, naming the segment it follows.
    /// This makes the WAL-segment lineage explicit so PITR can verify an
    /// unbroken chain of archived segments even though segment ids are sparse
    /// (the file-id counter is shared with SSTables/compaction). `predecessor`
    /// is `None` for the very first segment.
    SegmentHeader {
        predecessor: Option<u64>,
    },
    BeginTxn {
        txn_id: TxnId,
    },
    WriteIntent {
        txn_id: TxnId,
        key: Vec<u8>,
        value: Vec<u8>,
        /// Write time (HLC-scale wall-clock µs), so an intent's age survives
        /// crash replay for the abandoned-intent janitor. Absent in records
        /// written before this field existed; replay stamps those at replay
        /// time (they read as young — the safe direction).
        #[serde(default)]
        started_at: Option<Timestamp>,
    },
    CommitTxn {
        txn_id: TxnId,
        commit_ts: Timestamp,
    },
    CommitTxnBatchV1 {
        commits: Vec<(TxnId, Timestamp)>,
    },
    /// The commit proof covers the transaction's complete final write set.
    VerifiedCommitV2 {
        commits: Vec<VerifiedCommit>,
    },
    AbortTxn {
        txn_id: TxnId,
    },
    DeleteIntent {
        txn_id: TxnId,
        key: Vec<u8>,
        /// See `WriteIntent::started_at`.
        #[serde(default)]
        started_at: Option<Timestamp>,
    },
    Checkpoint {
        ts: Timestamp,
    },
    /// Level six and later. Removes only this owner's uncommitted version
    /// of the key, preserving prior committed versions and sibling writes.
    ClearIntentV6 {
        txn_id: TxnId,
        key: Vec<u8>,
    },
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum WalRecord {
    V1(WalRecordV1),
}

/// On-disk format version of a WAL record payload. Carried in a self-describing
/// envelope so the record encoding can evolve (and a future serializer change)
/// without the serde enum tag being the only version signal — and so an older
/// binary refuses to misreplay a record from a newer format.
const WAL_RECORD_VERSION: u16 = 1;

pub trait WalEngine: Send + Sync {
    fn append(&self, record: WalRecord) -> anyhow::Result<u64>; // returns LSN
    /// All-or-nothing publication of old-format undo records in one segment.
    fn append_legacy_repair(&self, records: Vec<WalRecord>) -> anyhow::Result<()> {
        let [record]: [WalRecord; 1] = records
            .try_into()
            .map_err(|_| anyhow::anyhow!("atomic legacy repair unsupported by WAL"))?;
        self.append(record)?;
        self.sync()
    }
    fn sync(&self) -> anyhow::Result<()>;
    /// Replays supported records. File-backed recovery may repair a torn tail,
    /// but authentication and record-decoding errors must preserve the file.
    /// Run recovery before admitting concurrent appenders.
    fn recover(&self) -> anyhow::Result<Vec<WalRecord>>;
}

pub struct FileWalEngine {
    tracker: Option<synced_prefix::Tracker>,
    file: Arc<Mutex<File>>,
    path: PathBuf,
    cipher: Option<Aes256Gcm>,
}

/// A read-only scan's replayable prefix and pending tail repair. No durable
/// format is represented by this type. Exclude writers and filesystem changes
/// between scanning, validating the containing chain, and repairing its tails.
pub struct WalRecoveryScan {
    path: PathBuf,
    records: Vec<WalRecord>,
    valid_end: u64,
    file_len: u64,
    has_v2: bool,
}

impl WalRecoveryScan {
    pub fn has_v2(&self) -> bool {
        self.has_v2
    }
    /// Complete, authenticated and decoded records preceding any torn tail.
    pub fn records(&self) -> &[WalRecord] {
        &self.records
    }

    /// Verify the durable prefix before allowing any tail repair.
    pub fn verify_synced_prefix(&self, segment: u64, required: bool) -> anyhow::Result<()> {
        FileWalEngine::verify_synced_prefix(&self.path, segment, self.valid_end, required)
    }

    /// Whether incomplete or checksum-failing trailing bytes were found.
    pub fn needs_repair(&self) -> bool {
        self.valid_end < self.file_len
    }

    /// Truncates only the tail identified by this scan, after the caller has
    /// validated every required segment. Refuses a changed file length and
    /// never creates a missing file. This is not an inter-process lock.
    pub fn repair_tail(&self) -> anyhow::Result<()> {
        if self.needs_repair() {
            let file = OpenOptions::new()
                .write(true)
                .open(&self.path)
                .with_context(|| format!("opening WAL {} for tail repair", self.path.display()))?;
            anyhow::ensure!(
                file.metadata()?.len() == self.file_len,
                "WAL {} changed length after scanning; refusing tail repair",
                self.path.display()
            );
            file.set_len(self.valid_end)?;
            file.sync_data()?;
        }
        Ok(())
    }

    /// Move records into an isolated recovery engine while retaining the
    /// repair plan until all transaction proofs pass.
    pub fn take_records(&mut self) -> Vec<WalRecord> {
        std::mem::take(&mut self.records)
    }

    /// Consumes the scan and returns its replayable records.
    pub fn into_records(self) -> Vec<WalRecord> {
        self.records
    }
}

impl FileWalEngine {
    /// Scans without creating or repairing a WAL. Unlike [`Self::inspect`], a
    /// torn tail returns a plan for later repair, allowing an entire required
    /// chain to be validated before any file changes. Authentication, decoding,
    /// and I/O failures are errors rather than repairable tails.
    pub fn scan<P: AsRef<Path>>(path: P, key: Option<[u8; 32]>) -> anyhow::Result<WalRecoveryScan> {
        let cipher = key.map(|k| Aes256Gcm::new(&Key::<Aes256Gcm>::from(k)));
        read_records(path.as_ref(), cipher.as_ref())
    }

    /// Only read the immutable, synced first frame of a rotated segment.
    /// Its active tail can change while the archiver walks the lineage.
    pub fn segment_predecessor(
        path: &Path,
        key: Option<[u8; 32]>,
        allow_legacy_root: bool,
    ) -> anyhow::Result<Option<u64>> {
        let file = File::open(path)?;
        if allow_legacy_root && file.metadata()?.len() == 0 {
            return Ok(None);
        }
        let mut reader = BufReader::new(file);
        let n = read_u32_le(&mut reader)?;
        let size = if n == frame_v2::MAGIC {
            reader.rewind()?;
            let mut h = [0; frame_v2::HEADER];
            reader.read_exact(&mut h)?;
            u64::from(frame_v2::parse(&h, None, 0)?.0) + frame_v2::HEADER as u64
        } else {
            u64::from(n) + 8
        };
        anyhow::ensure!(
            size <= reader.get_ref().metadata()?.len(),
            "incomplete WAL header at {}",
            path.display()
        );
        reader.rewind()?;
        let cipher = key.map(|k| Aes256Gcm::new(&Key::<Aes256Gcm>::from(k)));
        let scan = scan_reader(path, reader, size, cipher.as_ref(), None)?;
        let records = Self::require_complete(scan)?;
        match records.first() {
            Some(WalRecord::V1(WalRecordV1::SegmentHeader { predecessor })) => Ok(*predecessor),
            _ if allow_legacy_root => Ok(None),
            _ => anyhow::bail!("missing WAL segment header at {}", path.display()),
        }
    }

    /// Reads a complete WAL without creating, repairing, or truncating it.
    /// Incomplete and checksum-failing tails are errors. Intended for offline
    /// validation before legacy migration; the caller must exclude writers.
    pub fn inspect<P: AsRef<Path>>(
        path: P,
        key: Option<[u8; 32]>,
    ) -> anyhow::Result<Vec<WalRecord>> {
        Self::require_complete(Self::scan(path, key)?)
    }

    /// Decode an immutable segment received from a backup repository or read
    /// for archival. A partial frame invalidates the entire archive object.
    pub fn inspect_bytes(
        name: &str,
        bytes: &[u8],
        key: Option<[u8; 32]>,
    ) -> anyhow::Result<Vec<WalRecord>> {
        let cipher = key.map(|k| Aes256Gcm::new(&Key::<Aes256Gcm>::from(k)));
        Self::require_complete(scan_reader(
            Path::new(name),
            Cursor::new(bytes),
            bytes.len() as u64,
            cipher.as_ref(),
            None,
        )?)
    }

    fn require_complete(scan: WalRecoveryScan) -> anyhow::Result<Vec<WalRecord>> {
        anyhow::ensure!(
            !scan.needs_repair(),
            "WAL {} at byte offset {}: incomplete or checksum-failing frame; read-only inspection does not repair tails",
            scan.path.display(),
            scan.valid_end
        );
        Ok(scan.into_records())
    }

    pub fn new<P: AsRef<Path>>(path: P) -> anyhow::Result<Self> {
        Self::with_encryption(path, None)
    }

    pub fn with_encryption<P: AsRef<Path>>(path: P, key: Option<[u8; 32]>) -> anyhow::Result<Self> {
        Self::open_file(path.as_ref(), key, OpenOptions::new().create(true))
    }

    /// Creates a new WAL exclusively; refuses any existing directory entry so
    /// rotation cannot append a new header to an unpublished orphan segment.
    pub fn create_new<P: AsRef<Path>>(path: P, key: Option<[u8; 32]>) -> anyhow::Result<Self> {
        Self::open_file(path.as_ref(), key, OpenOptions::new().create_new(true))
    }

    /// Opens an existing WAL for append/recovery without creating a missing
    /// segment. Use when a published manifest already names the file.
    pub fn open_existing<P: AsRef<Path>>(path: P, key: Option<[u8; 32]>) -> anyhow::Result<Self> {
        Self::open_file(path.as_ref(), key, &mut OpenOptions::new())
    }

    fn open_file(
        path: &Path,
        key: Option<[u8; 32]>,
        options: &mut OpenOptions,
    ) -> anyhow::Result<Self> {
        let file = options.append(true).read(true).open(path)?;

        let cipher = key.map(|k| Aes256Gcm::new(&Key::<Aes256Gcm>::from(k)));

        Ok(Self {
            tracker: None,
            file: Arc::new(Mutex::new(file)),
            path: path.to_path_buf(),
            cipher,
        })
    }
}

impl FileWalEngine {
    fn write_frame(&self, file: &mut File, record: WalRecord) -> anyhow::Result<()> {
        // Assemble the original little-endian frame in one buffer. Even a small
        // legacy Raft write appends multiple WAL frames. Writing each header
        // field separately triples the number of file writes on that path.
        // Every persistent LSM writer has a generation and a physical position.
        let v2 = self.tracker.is_some();
        let header = if v2 { frame_v2::HEADER } else { 8 };
        let version = if v2 { 2 } else { WAL_RECORD_VERSION };
        validate_commit_version(&record, v2)?;
        let mut frame = Vec::with_capacity(256);
        frame.extend_from_slice(&[0; frame_v2::HEADER][..header]);
        frame.extend_from_slice(&nodus_common::versioned::encode(version, &[]));
        serde_json::to_writer(&mut frame, &record)?;
        if let Some(cipher) = &self.cipher {
            let mut nonce_bytes = [0u8; 12];
            rand::rng().fill_bytes(&mut nonce_bytes);
            let encrypted = cipher
                .encrypt(&Nonce::from(nonce_bytes), &frame[header..])
                .map_err(|e| anyhow::anyhow!("encryption failed: {e}"))?;
            frame.truncate(header);
            frame.extend_from_slice(&nonce_bytes);
            frame.extend_from_slice(&encrypted);
        }
        let length = u32::try_from(frame.len() - header)?;
        let checksum = crc32(&frame[header..]);
        if v2 {
            let tracker = self
                .tracker
                .as_ref()
                .context("WAL v2 requires tracked segment")?;
            let offset = tracker.offset();
            frame[..header].copy_from_slice(&frame_v2::header(
                length,
                checksum,
                tracker.segment,
                offset,
            )?);
        } else {
            anyhow::ensure!(length != frame_v2::MAGIC, "reserved WAL length");
            frame[..4].copy_from_slice(&length.to_le_bytes());
            frame[4..header].copy_from_slice(&checksum.to_le_bytes());
        }
        file.write_all(&frame)?;
        if let Some(tracker) = &self.tracker {
            tracker.append(&frame);
        }
        Ok(())
    }
}

#[cfg(test)]
fn publication_checkpoint(path: &Path, boundary: &str) {
    if std::env::var_os("NODUS_TEST_REPAIR_WAL").as_deref() == Some(path.as_os_str())
        && std::env::var("NODUS_TEST_REPAIR_BOUNDARY").as_deref() == Ok(boundary)
    {
        std::process::exit(74);
    }
}

impl WalEngine for FileWalEngine {
    fn append(&self, record: WalRecord) -> anyhow::Result<u64> {
        let mut file = self.file.lock().unwrap();
        self.write_frame(&mut file, record)?;
        // Return a dummy LSN for MVP
        Ok(0)
    }

    fn append_legacy_repair(&self, records: Vec<WalRecord>) -> anyhow::Result<()> {
        if records.len() == 1 {
            self.append(records.into_iter().next().expect("single record"))?;
            return self.sync();
        }
        // Older readers understand abort and re-put, but must never recover
        // only the abort prefix. Replace the active file with its byte-identical
        // prefix plus every undo frame in a single rename. Exclude appenders
        // until the new inode is installed as their file handle.
        let mut active = self.file.lock().unwrap();
        let parent = self
            .path
            .parent()
            .filter(|p| !p.as_os_str().is_empty())
            .unwrap_or_else(|| Path::new("."));
        let mut stage = tempfile::NamedTempFile::new_in(parent)?;
        std::fs::set_permissions(stage.path(), active.metadata()?.permissions())?;
        std::io::copy(&mut File::open(&self.path)?, stage.as_file_mut())?;
        for record in records {
            self.write_frame(stage.as_file_mut(), record)?;
            #[cfg(test)]
            publication_checkpoint(&self.path, "staging");
        }
        stage.as_file().sync_all()?;
        let append_handle = OpenOptions::new()
            .read(true)
            .append(true)
            .open(stage.path())?;
        stage.persist(&self.path)?;
        #[cfg(test)]
        publication_checkpoint(&self.path, "published");
        *active = append_handle;
        File::open(parent)?.sync_all()?;
        self.publish_synced_prefix(&active)
    }

    fn sync(&self) -> anyhow::Result<()> {
        let file = self.file.lock().unwrap();
        #[cfg(test)]
        publication_checkpoint(&self.path, "before-sync");
        file.sync_data()?;
        #[cfg(test)]
        publication_checkpoint(&self.path, "after-sync");
        self.publish_synced_prefix(&file)
    }

    fn recover(&self) -> anyhow::Result<Vec<WalRecord>> {
        let _file = self.file.lock().unwrap();
        let scan = read_records(&self.path, self.cipher.as_ref())?;
        if let Some(tracker) = &self.tracker {
            scan.verify_bound(tracker.segment, tracker.generation, None)?;
            scan.preserve_tail(tracker.segment)?;
        }
        scan.repair_tail()?;
        if let Some(tracker) = &self.tracker {
            tracker.reset(&self.path, scan.valid_end)?;
        }
        Ok(scan.into_records())
    }
}

fn read_records(path: &Path, cipher: Option<&Aes256Gcm>) -> anyhow::Result<WalRecoveryScan> {
    let file = File::open(path).with_context(|| format!("reading WAL {}", path.display()))?;
    let file_len = file.metadata()?.len();
    scan_reader(
        path,
        BufReader::new(file),
        file_len,
        cipher,
        synced_prefix::marked_end(path)?,
    )
}

fn read_u32_le(reader: &mut impl Read) -> std::io::Result<u32> {
    let mut bytes = [0; 4];
    reader.read_exact(&mut bytes)?;
    Ok(u32::from_le_bytes(bytes))
}

/// Legacy lengths are outside the checksum. Never trust a damaged length
/// to locate the next header. Search the proposed discard for independently
/// checksummed frames, including encrypted ones (CRC covers stored bytes).
/// Only run on the error path. Bound memory and checksum work and preserve
/// ambiguous oversized suffixes for offline recovery.
fn validate_discard(reader: &mut (impl Read + Seek), start: u64, size: u64) -> anyhow::Result<()> {
    const MAX_REPAIR_BYTES: u64 = 16 * 1024 * 1024;
    anyhow::ensure!(
        size <= MAX_REPAIR_BYTES,
        "ambiguous WAL tail exceeds automatic repair limit"
    );
    reader.seek(SeekFrom::Start(start))?;
    let mut tail = vec![0; size as usize];
    reader.read_exact(&mut tail)?;
    let len = u32::from_le_bytes(tail[..4].try_into()?);
    let crc = u32::from_le_bytes(tail[4..8].try_into()?);
    let payload = &tail[8..];
    // Even the last frame may be intact with a single damaged length bit.
    for bit in 0..32 {
        let corrected = (len ^ (1 << bit)) as usize;
        if corrected != 0 && corrected <= payload.len() && crc32(&payload[..corrected]) == crc {
            anyhow::bail!("damaged WAL frame length; refusing tail repair");
        }
    }
    let mut budget = tail.len() * 32;
    for (offset, header) in payload.windows(8).enumerate() {
        let n = u32::from_le_bytes(header[..4].try_into()?) as usize;
        if n == frame_v2::MAGIC as usize
            && let Some(h) = payload[offset..].get(..frame_v2::HEADER)
            && frame_v2::parse(h.try_into()?, None, start + 8 + offset as u64).is_ok()
        {
            anyhow::bail!("valid WAL v2 successor after damaged frame");
        }
        let remaining = &payload[offset + 8..];
        if n == 0 || n > remaining.len() {
            continue;
        }
        budget = budget
            .checked_sub(n)
            .context("ambiguous WAL tail exceeds checksum work limit")?;
        if crc32(&remaining[..n]) == u32::from_le_bytes(header[4..].try_into()?) {
            anyhow::bail!("valid successor after damaged WAL frame; refusing tail repair");
        }
    }
    Ok(())
}

fn validate_commit_version(record: &WalRecord, v2: bool) -> anyhow::Result<()> {
    match record {
        WalRecord::V1(WalRecordV1::VerifiedCommitV2 { commits }) => {
            anyhow::ensure!(v2 && !commits.is_empty(), "invalid WAL v2 commit");
            let mut seen = std::collections::HashSet::new();
            anyhow::ensure!(
                commits.iter().all(|c| seen.insert(c.txn_id)),
                "duplicate WAL v2 commit"
            );
        }
        WalRecord::V1(WalRecordV1::CommitTxn { .. } | WalRecordV1::CommitTxnBatchV1 { .. })
            if v2 =>
        {
            anyhow::bail!("missing WAL v2 intent proof")
        }
        _ => (),
    }
    Ok(())
}

fn scan_reader(
    path: &Path,
    mut reader: impl Read + Seek,
    file_len: u64,
    cipher: Option<&Aes256Gcm>,
    marked_end: Option<u64>,
) -> anyhow::Result<WalRecoveryScan> {
    let mut records = Vec::new();
    // Offset just past the last fully-valid record. Only a torn frame may
    // reach tail repair; complete-frame authentication/decode errors return
    // without altering the file (a wrong key is not crash residue).
    let mut valid_end: u64 = 0;
    let mut has_v2 = false;
    let mut segment = path
        .file_stem()
        .and_then(|s| s.to_str())
        .and_then(|s| s.parse::<u64>().ok());

    while valid_end < file_len {
        let frame_error = |message: String| {
            anyhow::anyhow!(
                "WAL {} at byte offset {valid_end}: {message}",
                path.display()
            )
        };
        // A short header/payload is an incomplete trailing append. Check
        // available bytes before allocating from an untrusted length.
        if file_len - valid_end < 8 {
            break;
        }
        let first = read_u32_le(&mut reader)?;
        let v2 = first == frame_v2::MAGIC;
        let (len, crc, header) = if v2 {
            if file_len - valid_end < frame_v2::HEADER as u64 {
                break;
            }
            let mut h = [0; frame_v2::HEADER];
            h[..4].copy_from_slice(&first.to_le_bytes());
            reader.read_exact(&mut h[4..])?;
            let (len, crc, id) =
                frame_v2::parse(&h, segment, valid_end).map_err(|e| frame_error(e.to_string()))?;
            segment = Some(id);
            (len, crc, frame_v2::HEADER as u64)
        } else {
            (first, read_u32_le(&mut reader)?, 8)
        };
        if u64::from(len) > file_len - valid_end - header {
            break;
        }
        if has_v2 && !v2 {
            return Err(frame_error("WAL frame version regression".into()));
        }
        if marked_end
            .is_some_and(|end| valid_end < end && end < valid_end + header + u64::from(len))
        {
            return Err(frame_error("WAL sync marker splits a frame".into()));
        }
        let mut buf = vec![0u8; len as usize];
        reader
            .read_exact(&mut buf)
            .map_err(|e| frame_error(format!("failed to read frame payload: {e}")))?;
        if crc32(&buf) != crc {
            if v2 {
                return Err(frame_error("WAL v2 payload checksum mismatch".into()));
            }
            // Torn-sector residue can extend past the last frame. A complete
            // successor frame, however, makes discarding this suffix unsafe.
            let remaining = file_len - valid_end - header - u64::from(len);
            if remaining >= 8 {
                let next = read_u32_le(&mut reader)?;
                if u64::from(next) <= remaining - 8 {
                    return Err(frame_error("checksum mismatch before end of WAL".into()));
                }
            }
            break;
        }

        let data = if let Some(cipher) = cipher {
            // AES-GCM requires a 12-byte nonce and a 16-byte tag even for
            // empty plaintext. A complete CRC-valid frame shorter than that
            // is invalid, not evidence of an incomplete append.
            if buf.len() < 28 {
                return Err(frame_error(
                        "invalid encrypted WAL payload: expected a nonce and authentication tag; check WAL encryption configuration".into(),
                    ));
            }
            let nonce = <&Nonce<_>>::try_from(&buf[..12])
                .map_err(|e| frame_error(format!("invalid WAL nonce: {e}")))?;
            cipher.decrypt(nonce, &buf[12..]).map_err(|_| {
                    frame_error(
                        "WAL authentication failed: check the encryption key/configuration and file integrity".into(),
                    )
                })?
        } else {
            buf
        };

        // Dispatch on the record envelope: parse a supported version or
        // legacy (pre-envelope) bytes; refuse a record from a newer WAL
        // format rather than silently misreplaying it.
        use nodus_common::versioned::{Envelope, decode};
        let record = match decode(&data) {
                Envelope::Versioned { version, payload } if version == (if v2 {2} else {WAL_RECORD_VERSION}) => {
                    serde_json::from_slice(payload).map_err(|error| {
                        frame_error(format!("failed to decode WAL record version {version}: {error}"))
                    })?
                }
                Envelope::Versioned { version, .. } => {
                    return Err(frame_error(format!(
                        "unsupported WAL record version {version}; expected version {} for this frame", if v2 {2} else {WAL_RECORD_VERSION}
                    )));
                }
                Envelope::Legacy(_) if v2=>return Err(frame_error("unversioned WAL v2 record".into())),
                Envelope::Legacy(legacy) => serde_json::from_slice(legacy).map_err(|error| {
                    frame_error(format!(
                        "failed to decode legacy WAL record: {error}; check WAL encryption configuration and file integrity"
                    ))
                })?,
            };
        validate_commit_version(&record, v2)?;
        has_v2 |= v2;
        records.push(record);
        valid_end += header + u64::from(len);
    }

    if file_len - valid_end >= 8 {
        validate_discard(&mut reader, valid_end, file_len - valid_end).with_context(|| {
            format!(
                "WAL {} at byte offset {valid_end}: unsafe tail repair",
                path.display()
            )
        })?;
    }

    // Scanning never repairs. Standalone recovery repairs this plan immediately;
    // LSM first validates every segment and link in its required chain.
    Ok(WalRecoveryScan {
        path: path.to_path_buf(),
        records,
        valid_end,
        file_len,
        has_v2,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use tempfile::NamedTempFile;

    #[test]
    fn test_wal_encryption_roundtrip() {
        let file = NamedTempFile::new().unwrap();
        let path = file.path().to_path_buf();

        let key = [42u8; 32];
        let engine = FileWalEngine::with_encryption(&path, Some(key)).unwrap();

        let record = WalRecord::V1(WalRecordV1::BeginTxn {
            txn_id: TxnId::new(),
        });
        engine.append(record.clone()).unwrap();
        engine.sync().unwrap();

        let recovered = engine.recover().unwrap();
        assert_eq!(recovered.len(), 1);
        if let WalRecord::V1(WalRecordV1::BeginTxn { txn_id }) = &recovered[0] {
            if let WalRecord::V1(WalRecordV1::BeginTxn { txn_id: orig_id }) = record {
                assert_eq!(*txn_id, orig_id);
            }
        } else {
            panic!("Wrong record type recovered");
        }
    }

    #[test]
    fn recovers_encrypted_record_from_aes_gcm_0_10() {
        // Generated with aes-gcm 0.10.3: key [42; 32], nonce [7; 12],
        // plaintext NDBv + version 1 (u16 LE) + {"V1":{"Checkpoint":{"ts":99}}}.
        // Fixed old-codec bytes catch compatibility breaks that a round trip
        // using only the new codec would miss. Payload is nonce + ciphertext + tag.
        let payload = [
            7, 7, 7, 7, 7, 7, 7, 7, 7, 7, 7, 7, 113, 187, 189, 211, 84, 148, 94, 19, 175, 123, 82,
            154, 241, 222, 244, 83, 95, 229, 6, 3, 241, 84, 14, 65, 136, 0, 249, 181, 40, 79, 32,
            40, 199, 149, 137, 102, 3, 178, 179, 112, 225, 52, 220, 106, 18, 36, 106, 44, 192, 233,
            88, 47, 152,
        ];
        let file = NamedTempFile::new().unwrap();
        write_legacy_frame(file.path(), &payload);

        let engine = FileWalEngine::with_encryption(file.path(), Some([42; 32])).unwrap();
        let recovered = engine.recover().unwrap();
        assert_eq!(recovered.len(), 1);
        assert!(matches!(
            recovered[0],
            WalRecord::V1(WalRecordV1::Checkpoint { ts: 99 })
        ));
    }

    #[test]
    fn incorrect_encryption_configuration_preserves_wal_bytes() {
        for (written_key, recovery_key) in [
            (Some([42; 32]), Some([7; 32])),
            (Some([42; 32]), None),
            (None, Some([42; 32])),
        ] {
            let file = NamedTempFile::new().unwrap();
            {
                let writer = FileWalEngine::with_encryption(file.path(), written_key).unwrap();
                writer.append(checkpoint(1)).unwrap();
                writer.append(checkpoint(2)).unwrap();
                writer.sync().unwrap();
            }
            let original = std::fs::read(file.path()).unwrap();
            let wrong = FileWalEngine::with_encryption(file.path(), recovery_key).unwrap();
            let result = wrong.recover();
            assert_eq!(std::fs::read(file.path()).unwrap(), original);
            let error = result.expect_err("incorrect encryption configuration must fail");
            assert!(
                error
                    .to_string()
                    .contains(&file.path().display().to_string())
            );
            assert!(error.to_string().contains("byte offset 0"));
            drop(wrong);

            let correct = FileWalEngine::with_encryption(file.path(), written_key).unwrap();
            assert_eq!(checkpoint_ts(&correct.recover().unwrap()), vec![1, 2]);
            correct.append(checkpoint(3)).unwrap();
            correct.sync().unwrap();
            assert_eq!(checkpoint_ts(&correct.recover().unwrap()), vec![1, 2, 3]);
        }
    }

    #[test]
    fn authentication_failure_after_valid_prefix_preserves_entire_wal() {
        let file = NamedTempFile::new().unwrap();
        let engine = FileWalEngine::with_encryption(file.path(), Some([42; 32])).unwrap();
        engine.append(checkpoint(1)).unwrap();
        engine.sync().unwrap();
        let offset = std::fs::metadata(file.path()).unwrap().len();
        let other = FileWalEngine::with_encryption(file.path(), Some([7; 32])).unwrap();
        other.append(checkpoint(2)).unwrap();
        other.sync().unwrap();
        engine.append(checkpoint(3)).unwrap();
        engine.sync().unwrap();
        let original = std::fs::read(file.path()).unwrap();

        let result = engine.recover();
        assert_eq!(std::fs::read(file.path()).unwrap(), original);
        let message = result.unwrap_err().to_string();
        assert!(message.contains("authentication failed"), "{message}");
        assert!(
            message.contains(&format!("byte offset {offset}")),
            "{message}"
        );
    }

    #[test]
    fn complete_frames_with_short_encrypted_payloads_are_not_truncated() {
        for len in [0, 11, 12, 27] {
            let file = NamedTempFile::new().unwrap();
            write_legacy_frame(file.path(), &vec![0; len]);
            let original = std::fs::read(file.path()).unwrap();
            let engine = FileWalEngine::with_encryption(file.path(), Some([42; 32])).unwrap();
            let result = engine.recover();
            assert_eq!(std::fs::read(file.path()).unwrap(), original);
            assert!(
                result
                    .unwrap_err()
                    .to_string()
                    .contains("encrypted WAL payload")
            );
        }
    }

    #[test]
    fn undecodable_legacy_frames_are_not_skipped_or_truncated() {
        for payload in [
            b"{}".as_slice(),
            b"not JSON",
            br#"{"V1":{"UnknownRecord":{}}}"#,
            b"NDBv\x01",
        ] {
            let file = NamedTempFile::new().unwrap();
            let engine = FileWalEngine::new(file.path()).unwrap();
            engine.append(checkpoint(1)).unwrap();
            engine.sync().unwrap();
            write_legacy_frame(file.path(), payload);
            engine.append(checkpoint(2)).unwrap();
            engine.sync().unwrap();
            let original = std::fs::read(file.path()).unwrap();

            let result = engine.recover();
            assert_eq!(std::fs::read(file.path()).unwrap(), original);
            assert!(
                result
                    .unwrap_err()
                    .to_string()
                    .contains("failed to decode legacy WAL record")
            );
        }
    }

    /// Writes one frame (`[len][crc][payload]`) of raw bytes, as a pre-envelope
    /// WAL writer would have.
    fn write_legacy_frame(path: &Path, payload: &[u8]) {
        let mut file = OpenOptions::new()
            .create(true)
            .append(true)
            .open(path)
            .unwrap();
        file.write_all(&(payload.len() as u32).to_le_bytes())
            .unwrap();
        file.write_all(&crc32(payload).to_le_bytes()).unwrap();
        file.write_all(payload).unwrap();
        file.sync_data().unwrap();
    }

    #[test]
    fn interrupted_legacy_repair_exposes_all_or_none_of_its_frames() {
        if let Some(path) = std::env::var_os("NODUS_TEST_REPAIR_WAL") {
            let wal = FileWalEngine::new(path).unwrap();
            let txn_id = TxnId::new();
            wal.append_legacy_repair(vec![
                WalRecord::V1(WalRecordV1::AbortTxn { txn_id }),
                WalRecord::V1(WalRecordV1::WriteIntent {
                    txn_id,
                    key: b"sibling".to_vec(),
                    value: b"kept".to_vec(),
                    started_at: Some(42),
                }),
            ])
            .unwrap();
            panic!("expected repair checkpoint to terminate process");
        }
        for boundary in ["staging", "published"] {
            let dir = tempfile::tempdir().unwrap();
            let path = dir.path().join("1.log");
            let wal = FileWalEngine::new(&path).unwrap();
            wal.append(checkpoint(10)).unwrap();
            wal.sync().unwrap();
            drop(wal);
            let status = std::process::Command::new(std::env::current_exe().unwrap())
                .args([
                    "--exact",
                    "tests::interrupted_legacy_repair_exposes_all_or_none_of_its_frames",
                ])
                .env("NODUS_TEST_REPAIR_WAL", &path)
                .env("NODUS_TEST_REPAIR_BOUNDARY", boundary)
                .status()
                .unwrap();
            assert_eq!(status.code(), Some(74));
            let records = FileWalEngine::new(&path).unwrap().recover().unwrap();
            let [WalRecord::V1(WalRecordV1::Checkpoint { ts: 10 }), rest @ ..] = records.as_slice()
            else {
                panic!("lost WAL prefix during {boundary}");
            };
            if boundary == "staging" {
                assert!(rest.is_empty());
            } else {
                assert!(matches!(rest, [
                    WalRecord::V1(WalRecordV1::AbortTxn {txn_id: a}),
                    WalRecord::V1(WalRecordV1::WriteIntent {txn_id: b, key, value, started_at: Some(42)})
                ] if a == b && key == b"sibling" && value == b"kept"));
            }
        }
    }

    #[test]
    fn recovers_legacy_unversioned_records() {
        let file = NamedTempFile::new().unwrap();
        let path = file.path().to_path_buf();

        // A pre-envelope record: the raw JSON of the record, framed directly.
        let record = WalRecord::V1(WalRecordV1::CommitTxn {
            txn_id: TxnId::new(),
            commit_ts: 42,
        });
        write_legacy_frame(&path, &serde_json::to_vec(&record).unwrap());

        let recovered = FileWalEngine::new(&path).unwrap().recover().unwrap();
        assert_eq!(recovered.len(), 1);
        assert!(matches!(
            recovered[0],
            WalRecord::V1(WalRecordV1::CommitTxn { commit_ts: 42, .. })
        ));
    }

    #[test]
    fn versioned_records_round_trip_unencrypted() {
        let file = NamedTempFile::new().unwrap();
        let engine = FileWalEngine::new(file.path()).unwrap();
        engine
            .append(WalRecord::V1(WalRecordV1::Checkpoint { ts: 99 }))
            .unwrap();
        engine.sync().unwrap();
        let recovered = engine.recover().unwrap();
        assert_eq!(recovered.len(), 1);
        assert!(matches!(
            recovered[0],
            WalRecord::V1(WalRecordV1::Checkpoint { ts: 99 })
        ));
    }

    #[test]
    fn recover_rejects_a_newer_record_version() {
        let file = NamedTempFile::new().unwrap();
        let path = file.path().to_path_buf();

        // A record from a newer WAL format: a valid frame whose payload is a
        // versioned envelope this binary does not support.
        let future = nodus_common::versioned::encode(WAL_RECORD_VERSION + 1, b"{}");
        write_legacy_frame(&path, &future);

        assert!(FileWalEngine::new(&path).unwrap().recover().is_err());
    }

    #[test]
    fn recover_rejects_undecodable_supported_version_payloads() {
        for payload in [b"{}".as_slice(), br#"{"V1":{"UnknownRecord":{}}}"#] {
            let file = NamedTempFile::new().unwrap();
            let path = file.path().to_path_buf();
            let engine = FileWalEngine::new(&path).unwrap();
            engine.append(checkpoint(1)).unwrap();
            engine.sync().unwrap();
            let data = nodus_common::versioned::encode(WAL_RECORD_VERSION, payload);
            write_legacy_frame(&path, &data);
            engine.append(checkpoint(2)).unwrap();
            engine.sync().unwrap();

            let original = std::fs::read(&path).unwrap();
            let error = engine.recover().unwrap_err();
            assert_eq!(std::fs::read(&path).unwrap(), original);
            assert!(
                error
                    .to_string()
                    .contains("failed to decode WAL record version 1")
            );
        }
    }

    // -----------------------------------------------------------------------
    // Simulated power loss. A real power cut preserves exactly what fsync
    // returned over, may keep any prefix of the unsynced tail, and may leave
    // the final write torn. These tests reproduce those on-disk states by
    // truncating the segment file at every byte boundary of the unsynced
    // region, then running the real `recover` over the result.
    // -----------------------------------------------------------------------

    fn checkpoint(ts: Timestamp) -> WalRecord {
        WalRecord::V1(WalRecordV1::Checkpoint { ts })
    }

    /// The `ts` of every recovered `Checkpoint` record, for equality assertions
    /// (the record enums do not derive `PartialEq`).
    fn checkpoint_ts(records: &[WalRecord]) -> Vec<Timestamp> {
        records
            .iter()
            .map(|r| match r {
                WalRecord::V1(WalRecordV1::Checkpoint { ts }) => *ts,
                other => panic!("unexpected record: {other:?}"),
            })
            .collect()
    }

    /// Rewrites `path` to the crash image: the first `keep` bytes of `image`,
    /// plus `garbage` bytes of torn-write residue.
    fn apply_power_cut(path: &Path, image: &[u8], keep: usize, garbage: usize) {
        let mut crashed = image[..keep].to_vec();
        crashed.extend(std::iter::repeat_n(0xA5u8, garbage));
        std::fs::write(path, &crashed).unwrap();
        File::open(path).unwrap().sync_all().unwrap();
    }

    #[test]
    fn power_cut_preserves_exactly_the_synced_prefix() {
        let file = NamedTempFile::new().unwrap();
        let path = file.path().to_path_buf();
        let synced_len;
        let image;
        {
            let engine = FileWalEngine::new(&path).unwrap();
            engine.append(checkpoint(1)).unwrap();
            engine.append(checkpoint(2)).unwrap();
            engine.sync().unwrap();
            // Everything the fsync returned over is durable; anything appended
            // afterwards is the unsynced tail a power cut may drop or tear.
            synced_len = std::fs::metadata(&path).unwrap().len() as usize;
            engine.append(checkpoint(3)).unwrap();
            image = std::fs::read(&path).unwrap();
            assert!(synced_len < image.len());
        }

        // A power cut may preserve any prefix of the unsynced tail: cut at
        // every byte boundary of that region.
        for keep in synced_len..=image.len() {
            apply_power_cut(&path, &image, keep, 0);
            let recovered = FileWalEngine::new(&path).unwrap().recover().unwrap();
            let expected = if keep == image.len() {
                vec![1, 2, 3]
            } else {
                vec![1, 2]
            };
            assert_eq!(
                checkpoint_ts(&recovered),
                expected,
                "cut at byte {keep} of {}",
                image.len()
            );
        }
    }

    #[test]
    fn power_cut_with_garbled_tail_recovers_the_synced_prefix() {
        let file = NamedTempFile::new().unwrap();
        let path = file.path().to_path_buf();
        let synced_len;
        let image;
        {
            let engine = FileWalEngine::new(&path).unwrap();
            engine.append(checkpoint(1)).unwrap();
            engine.sync().unwrap();
            synced_len = std::fs::metadata(&path).unwrap().len() as usize;
            engine.append(checkpoint(2)).unwrap();
            image = std::fs::read(&path).unwrap();
        }

        // A torn write can also leave garbage behind (a partial sector), not
        // just a short file: a few residue bytes past any cut point must be
        // rejected by the frame CRC, never replayed.
        for keep in (synced_len..image.len()).step_by(7) {
            apply_power_cut(&path, &image, keep, 11);
            let recovered = FileWalEngine::new(&path).unwrap().recover().unwrap();
            assert_eq!(checkpoint_ts(&recovered), vec![1], "cut at byte {keep}");
        }
        // A bit flip inside a fully-present but never-synced frame: the record
        // is corrupt, so it is dropped with the rest of the tail.
        let mut flipped = image.clone();
        flipped[synced_len + 9] ^= 0xFF;
        std::fs::write(&path, &flipped).unwrap();
        let recovered = FileWalEngine::new(&path).unwrap().recover().unwrap();
        assert_eq!(checkpoint_ts(&recovered), vec![1]);
    }

    #[test]
    fn recover_truncates_a_torn_tail_so_later_appends_stay_replayable() {
        let file = NamedTempFile::new().unwrap();
        let path = file.path().to_path_buf();
        let engine = FileWalEngine::new(&path).unwrap();
        engine.append(checkpoint(1)).unwrap();
        engine.sync().unwrap();
        let valid_len = std::fs::metadata(&path).unwrap().len();

        // Crash mid-append: a torn frame claims 1000 payload bytes and stops.
        {
            let mut f = OpenOptions::new().append(true).open(&path).unwrap();
            f.write_all(&1000u32.to_le_bytes()).unwrap();
            f.write_all(&[1, 2, 3, 4]).unwrap();
            f.sync_all().unwrap();
        }

        // Recovery replays the valid prefix and truncates the tear, so the
        // segment can keep serving as the active log.
        assert_eq!(checkpoint_ts(&engine.recover().unwrap()), vec![1]);
        assert_eq!(
            std::fs::metadata(&path).unwrap().len(),
            valid_len,
            "torn tail must be truncated"
        );

        // A record appended after the tear must survive the next recovery —
        // without truncation it would sit behind undecodable bytes and every
        // later replay would stop at the same tear.
        engine.append(checkpoint(2)).unwrap();
        engine.sync().unwrap();
        drop(engine);
        let recovered = FileWalEngine::new(&path).unwrap().recover().unwrap();
        assert_eq!(checkpoint_ts(&recovered), vec![1, 2]);
    }

    #[test]
    fn encrypted_incomplete_tail_is_repaired_before_later_appends() {
        let file = NamedTempFile::new().unwrap();
        let key = Some([42; 32]);
        let synced_len;
        let image;
        {
            let engine = FileWalEngine::with_encryption(file.path(), key).unwrap();
            engine.append(checkpoint(1)).unwrap();
            engine.sync().unwrap();
            synced_len = std::fs::metadata(file.path()).unwrap().len() as usize;
            engine.append(checkpoint(2)).unwrap();
            image = std::fs::read(file.path()).unwrap();
        }
        for keep in synced_len..image.len() {
            apply_power_cut(file.path(), &image, keep, 0);
            let engine = FileWalEngine::with_encryption(file.path(), key).unwrap();
            assert_eq!(checkpoint_ts(&engine.recover().unwrap()), vec![1]);
            assert_eq!(std::fs::read(file.path()).unwrap(), image[..synced_len]);
            engine.append(checkpoint(3)).unwrap();
            engine.sync().unwrap();
            drop(engine);
            let reopened = FileWalEngine::with_encryption(file.path(), key).unwrap();
            assert_eq!(checkpoint_ts(&reopened.recover().unwrap()), vec![1, 3]);
        }
    }

    #[test]
    fn damaged_lengths_never_discard_complete_frames() {
        for key in [None, Some([42; 32])] {
            let file = NamedTempFile::new().unwrap();
            let wal = FileWalEngine::with_encryption(file.path(), key).unwrap();
            wal.append(checkpoint(1)).unwrap();
            let offset = file.as_file().metadata().unwrap().len() as usize;
            wal.append(checkpoint(2)).unwrap();
            wal.sync().unwrap();
            let last = std::fs::read(file.path()).unwrap();
            wal.append(checkpoint(3)).unwrap();
            wal.sync().unwrap();
            let all = std::fs::read(file.path()).unwrap();
            for original in [&last, &all] {
                for bit in 0..32 {
                    let mut image = original.clone();
                    image[offset + bit / 8] ^= 1 << (bit % 8);
                    std::fs::write(file.path(), &image).unwrap();
                    assert!(wal.recover().is_err(), "bit {bit}");
                    assert_eq!(std::fs::read(file.path()).unwrap(), image);
                }
            }
            // Multiple damaged bits defeat length correction but a later
            // complete frame still rules out automatic tail truncation.
            let mut image = all;
            image[offset..offset + 4].copy_from_slice(&u32::MAX.to_le_bytes());
            std::fs::write(file.path(), &image).unwrap();
            assert!(wal.recover().is_err());
            assert_eq!(std::fs::read(file.path()).unwrap(), image);
        }
    }

    #[test]
    fn inspection_rejects_torn_and_corrupt_tails_without_repair() {
        for key in [None, Some([42; 32])] {
            let file = NamedTempFile::new().unwrap();
            let engine = FileWalEngine::with_encryption(file.path(), key).unwrap();
            engine.append(checkpoint(1)).unwrap();
            engine.sync().unwrap();
            let original = std::fs::read(file.path()).unwrap();
            drop(engine);
            let mut torn = original.clone();
            torn.extend_from_slice(&[1, 2]);
            let mut corrupt = original.clone();
            corrupt[9] ^= 0x80;
            for image in [torn, corrupt] {
                std::fs::write(file.path(), &image).unwrap();
                assert!(FileWalEngine::inspect(file.path(), key).is_err());
                assert_eq!(std::fs::read(file.path()).unwrap(), image);
            }
            std::fs::write(file.path(), original).unwrap();
            assert_eq!(
                checkpoint_ts(&FileWalEngine::inspect(file.path(), key).unwrap()),
                vec![1]
            );
        }
    }

    #[test]
    fn inspection_does_not_create_missing_wal() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("missing.log");
        assert!(FileWalEngine::inspect(&path, None).is_err());
        assert!(!path.exists());
    }

    #[test]
    fn scan_defers_tail_repair_until_explicitly_requested() {
        let file = NamedTempFile::new().unwrap();
        let engine = FileWalEngine::new(file.path()).unwrap();
        engine.append(checkpoint(1)).unwrap();
        engine.sync().unwrap();
        let valid = std::fs::read(file.path()).unwrap();
        let mut torn = valid.clone();
        torn.extend_from_slice(&[1, 2, 3]);
        std::fs::write(file.path(), &torn).unwrap();

        let scan = FileWalEngine::scan(file.path(), None).unwrap();
        assert!(scan.needs_repair());
        assert_eq!(checkpoint_ts(scan.records()), vec![1]);
        assert_eq!(std::fs::read(file.path()).unwrap(), torn);
        scan.repair_tail().unwrap();
        assert_eq!(std::fs::read(file.path()).unwrap(), valid);
        engine.append(checkpoint(2)).unwrap();
        engine.sync().unwrap();
        assert_eq!(checkpoint_ts(&engine.recover().unwrap()), vec![1, 2]);
    }

    #[test]
    fn deferred_tail_repair_refuses_a_changed_file_length() {
        let file = NamedTempFile::new().unwrap();
        let engine = FileWalEngine::new(file.path()).unwrap();
        engine.append(checkpoint(1)).unwrap();
        engine.sync().unwrap();
        let mut torn = std::fs::read(file.path()).unwrap();
        torn.extend_from_slice(&[1, 2, 3]);
        std::fs::write(file.path(), torn).unwrap();
        let scan = FileWalEngine::scan(file.path(), None).unwrap();
        // Simulate a caller violating recovery's exclusive-access requirement.
        engine.append(checkpoint(2)).unwrap();
        engine.sync().unwrap();
        let changed = std::fs::read(file.path()).unwrap();
        assert!(
            scan.repair_tail()
                .unwrap_err()
                .to_string()
                .contains("changed length")
        );
        assert_eq!(std::fs::read(file.path()).unwrap(), changed);
    }

    #[test]
    fn open_existing_never_creates_a_missing_wal_and_preserves_append_support() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("required.log");
        let key = Some([42; 32]);
        assert!(FileWalEngine::open_existing(&path, key).is_err());
        assert!(!path.exists());
        {
            let writer = FileWalEngine::with_encryption(&path, key).unwrap();
            writer.append(checkpoint(1)).unwrap();
            writer.sync().unwrap();
        }
        let writer = FileWalEngine::open_existing(&path, key).unwrap();
        assert_eq!(checkpoint_ts(&writer.recover().unwrap()), vec![1]);
        writer.append(checkpoint(2)).unwrap();
        writer.sync().unwrap();
        assert_eq!(checkpoint_ts(&writer.recover().unwrap()), vec![1, 2]);
    }

    #[test]
    fn exclusive_creation_never_appends_to_an_existing_segment() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("new.log");
        let writer = FileWalEngine::create_new(&path, None).unwrap();
        writer.append(checkpoint(1)).unwrap();
        writer.sync().unwrap();
        drop(writer);
        let original = std::fs::read(&path).unwrap();
        assert!(FileWalEngine::create_new(&path, None).is_err());
        assert_eq!(std::fs::read(&path).unwrap(), original);
    }
}
