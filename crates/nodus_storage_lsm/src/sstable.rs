//! Block-based, indexed SSTable.
//!
//! On-disk layout (format v2):
//! ```text
//!   [data region]   contiguous entries, key-sorted, grouped into ~4 KiB blocks
//!   [index block]   one (first_key, offset, len) per data block — sparse index
//!   [bloom block]   bloom filter over all keys
//!   [integrity v1]  optional magic, index digest and metadata digest
//!   [footer]        fixed 32 bytes locating the index and bloom blocks
//! ```
//! Each entry is `[key_len: u32][key][val_len: u32][bincode(VersionChain)]`.
//!
//! `get` reads the footer, checks the bloom filter (skip the file entirely if the
//! key is definitely absent), binary-searches the index for the one block that
//! could hold the key, and scans just that block — O(log #blocks) seeks instead
//! of the previous O(#entries) full-file linear scan, with compact binary values
//! instead of JSON.

mod chain_codec;
mod integrity;
use sha2::{Digest, Sha256};

use anyhow::{Context, Result, bail};
use bytes::Bytes;
use nodus_mvcc::VersionChain;
use std::fs::File;
use std::io::{Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};

const MAGIC: u32 = 0x4E4F_5353; // "NOSS"
const FORMAT_VERSION: u32 = 2;
/// Target uncompressed size of a data block before starting a new one.
const BLOCK_SIZE: usize = 4096;
/// `index_offset(u64) index_len(u32) bloom_offset(u64) bloom_len(u32) magic(u32) version(u32)`.
const FOOTER_LEN: u64 = 32;

#[derive(Debug)]
pub struct Sstable {
    pub path: PathBuf,
}

/// Sparse index entry: a data block's first key and byte extent.
struct BlockHandle {
    first_key: Vec<u8>,
    offset: u64,
    len: u32,
    digest: Option<[u8; 32]>,
}

/// FNV-1a (64-bit) — a fast, *stable-across-process* hash, required because the
/// bloom filter is persisted and re-read after restart.
fn fnv1a(data: &[u8], seed: u64) -> u64 {
    let mut hash = 0xcbf2_9ce4_8422_2325 ^ seed;
    for &b in data {
        hash ^= b as u64;
        hash = hash.wrapping_mul(0x0000_0100_0000_01b3);
    }
    hash
}

/// A simple bloom filter with double-hashing.
struct Bloom {
    num_bits: u64,
    num_hashes: u32,
    bits: Vec<u8>,
}

impl Bloom {
    fn new(num_keys: usize) -> Self {
        // ~10 bits/key keeps the false-positive rate around 1%.
        let num_bits = std::cmp::max(64, num_keys.saturating_mul(10)) as u64;
        Self {
            num_bits,
            num_hashes: 7,
            bits: vec![0u8; (num_bits as usize).div_ceil(8)],
        }
    }

    fn positions(&self, key: &[u8]) -> impl Iterator<Item = usize> + '_ {
        let h1 = fnv1a(key, 0);
        let h2 = fnv1a(key, 0x9e37_79b9_7f4a_7c15) | 1; // odd, so it strides the table
        (0..self.num_hashes as u64)
            .map(move |i| (h1.wrapping_add(i.wrapping_mul(h2)) % self.num_bits) as usize)
    }

    fn add(&mut self, key: &[u8]) {
        let positions: Vec<usize> = self.positions(key).collect();
        for pos in positions {
            self.bits[pos / 8] |= 1 << (pos % 8);
        }
    }

    fn maybe_contains(&self, key: &[u8]) -> bool {
        self.positions(key).all(|pos| {
            self.bits
                .get(pos / 8)
                .is_some_and(|byte| byte & (1 << (pos % 8)) != 0)
        })
    }

    fn encode(&self) -> Vec<u8> {
        let mut out = Vec::with_capacity(12 + self.bits.len());
        out.extend_from_slice(&self.num_bits.to_le_bytes());
        out.extend_from_slice(&self.num_hashes.to_le_bytes());
        out.extend_from_slice(&self.bits);
        out
    }

    fn decode(buf: &[u8]) -> Result<Self> {
        if buf.len() < 12 {
            bail!("corrupt bloom block");
        }
        let num_bits = u64::from_le_bytes(buf[0..8].try_into().context("corrupt bloom block")?);
        let num_hashes = u32::from_le_bytes(buf[8..12].try_into().context("corrupt bloom block")?);
        if num_bits == 0 || num_bits.div_ceil(8) != (buf.len() - 12) as u64 {
            bail!("corrupt bloom block");
        }
        if !(1..=64).contains(&num_hashes) {
            bail!("corrupt bloom block");
        }
        Ok(Self {
            num_bits,
            num_hashes,
            bits: buf[12..].to_vec(),
        })
    }
}

fn put_u32(buf: &mut Vec<u8>, v: u32) {
    buf.extend_from_slice(&v.to_le_bytes());
}

/// Reads `len` bytes at `offset`, but first verifies the range lies within the
/// file. This bounds the allocation: a corrupt length read from the footer or
/// index can never request a multi-gigabyte buffer (or read past EOF).
fn read_range(file: &mut File, offset: u64, len: usize) -> Result<Vec<u8>> {
    let file_len = file.seek(SeekFrom::End(0))?;
    let end = offset
        .checked_add(len as u64)
        .ok_or_else(|| anyhow::anyhow!("sstable: range offset+len overflow"))?;
    if end > file_len {
        bail!("sstable: range {offset}+{len} exceeds file length {file_len}");
    }
    file.seek(SeekFrom::Start(offset))?;
    let mut buf = vec![0u8; len];
    file.read_exact(&mut buf)?;
    Ok(buf)
}

/// A bounds-checked cursor over an in-memory buffer. Every read validates the
/// requested length against what remains, so parsing untrusted on-disk records
/// returns an error instead of panicking on a truncated or corrupt file.
struct ByteReader<'a> {
    buf: &'a [u8],
    pos: usize,
}

impl<'a> ByteReader<'a> {
    fn new(buf: &'a [u8]) -> Self {
        Self { buf, pos: 0 }
    }

    fn remaining(&self) -> usize {
        self.buf.len() - self.pos
    }

    fn take(&mut self, n: usize) -> Result<&'a [u8]> {
        let end = self
            .pos
            .checked_add(n)
            .ok_or_else(|| anyhow::anyhow!("sstable: record length overflow"))?;
        if end > self.buf.len() {
            bail!(
                "sstable: truncated record (need {n}, have {})",
                self.remaining()
            );
        }
        let slice = &self.buf[self.pos..end];
        self.pos = end;
        Ok(slice)
    }

    fn take_u32(&mut self) -> Result<u32> {
        Ok(u32::from_le_bytes(self.take(4)?.try_into().unwrap()))
    }

    fn take_u64(&mut self) -> Result<u64> {
        Ok(u64::from_le_bytes(self.take(8)?.try_into().unwrap()))
    }
}

impl Sstable {
    pub fn build<P: AsRef<Path>>(
        path: P,
        data: &std::collections::BTreeMap<Bytes, VersionChain>,
    ) -> Result<Self> {
        Self::build_sorted(
            path.as_ref(),
            data.iter().map(|(k, v)| Ok((k.clone(), v.clone()))),
            Some(data.len()),
        )
    }

    /// Keep one encoded block plus the sparse index and Bloom filter. The
    /// frozen v2 layout and durable temp-file publication are unchanged.
    pub(super) fn build_sorted(
        path: &Path,
        rows: impl Iterator<Item = Result<(Bytes, VersionChain)>>,
        known_count: Option<usize>,
    ) -> Result<Self> {
        let tmp_path = path.with_extension("sst.tmp");
        let mut file = std::io::BufWriter::new(File::create(&tmp_path)?);
        let mut bloom = known_count.map(Bloom::new);
        let mut block = Vec::new();
        let mut index = Vec::new();
        let mut count = 0usize;
        let mut offset = 0u64;
        let mut first = None;
        for row in rows {
            let (key, chain) = row?;
            count += 1;
            if let Some(b) = &mut bloom {
                b.add(&key);
            }
            if first.is_none() {
                first = Some(key.to_vec());
            }
            put_u32(
                &mut block,
                u32::try_from(key.len()).context("sstable: key too large")?,
            );
            block.extend_from_slice(&key);
            let at = block.len();
            put_u32(&mut block, 0);
            chain_codec::encode(&chain, &mut block);
            let len = u32::try_from(block.len() - at - 4).context("sstable: chain too large")?;
            block[at..at + 4].copy_from_slice(&len.to_le_bytes());
            if block.len() >= BLOCK_SIZE {
                let first_key = first.take().context("missing block start")?;
                let len = u32::try_from(block.len()).context("sstable: block too large")?;
                index.push(BlockHandle {
                    first_key,
                    offset,
                    len,
                    digest: Some(Sha256::digest(&block).into()),
                });
                file.write_all(&block)?;
                offset += u64::from(len);
                block.clear();
            }
        }
        if let Some(first_key) = first {
            let len = u32::try_from(block.len()).context("sstable: block too large")?;
            index.push(BlockHandle {
                first_key,
                offset,
                len,
                digest: Some(Sha256::digest(&block).into()),
            });
            file.write_all(&block)?;
            offset += u64::from(len);
        }
        let bloom = match bloom {
            Some(filter) => filter,
            None => {
                // Compaction does not know the surviving key count. Revisit
                // only the staged keys to size the filter exactly, without
                // retaining all keys or decoding version chains twice.
                file.flush()?;
                let mut input = std::io::BufReader::new(File::open(&tmp_path)?);
                let mut filter = Bloom::new(count);
                let mut len = [0; 4];
                for _ in 0..count {
                    input.read_exact(&mut len)?;
                    let n = u32::from_le_bytes(len) as usize;
                    anyhow::ensure!(n <= block.capacity(), "invalid staged SSTable key length");
                    block.resize(n, 0);
                    input.read_exact(&mut block)?;
                    filter.add(&block);
                    input.read_exact(&mut len)?;
                    input.seek_relative(i64::from(u32::from_le_bytes(len)))?;
                }
                anyhow::ensure!(
                    input.stream_position()? == offset,
                    "invalid staged SSTable extent"
                );
                filter
            }
        };
        let mut out = Vec::new();
        put_u32(&mut out, u32::try_from(index.len())?);
        for bh in &index {
            put_u32(&mut out, u32::try_from(bh.first_key.len())?);
            out.extend_from_slice(&bh.first_key);
            out.extend_from_slice(&bh.offset.to_le_bytes());
            put_u32(&mut out, bh.len);
        }
        // Older v2 readers stop after the declared number of block handles.
        // Keep the new checksums outside those handles.
        for bh in index {
            out.extend_from_slice(&bh.digest.context("missing SSTable block checksum")?);
        }
        let index_hash = Sha256::digest(&out);
        let index_len = u32::try_from(out.len())?;
        file.write_all(&out)?;
        let bloom_offset = offset + u64::from(index_len);
        let encoded = bloom.encode();
        let bloom_len = u32::try_from(encoded.len())?;
        file.write_all(&encoded)?;
        out.clear();
        out.extend_from_slice(&offset.to_le_bytes());
        put_u32(&mut out, index_len);
        out.extend_from_slice(&bloom_offset.to_le_bytes());
        put_u32(&mut out, bloom_len);
        put_u32(&mut out, MAGIC);
        put_u32(&mut out, FORMAT_VERSION);
        integrity::write(&mut file, &index_hash, &encoded, &out)?;
        file.write_all(&out)?;
        file.flush()?;
        file.get_ref().sync_all()?;
        drop(file);
        std::fs::rename(&tmp_path, path)?;
        if let Some(dir) = path.parent() {
            File::open(if dir.as_os_str().is_empty() {
                Path::new(".")
            } else {
                dir
            })?
            .sync_all()?;
        }
        Ok(Self {
            path: path.to_path_buf(),
        })
    }

    pub fn open<P: AsRef<Path>>(path: P) -> Self {
        Self {
            path: path.as_ref().to_path_buf(),
        }
    }

    fn read_footer(file: &mut File) -> Result<Footer> {
        let file_len = file.seek(SeekFrom::End(0))?;
        if file_len < FOOTER_LEN {
            bail!("truncated sstable footer: {file_len} bytes");
        }
        let buf = read_range(file, file_len - FOOTER_LEN, FOOTER_LEN as usize)?;
        let magic = u32::from_le_bytes(buf[24..28].try_into().unwrap());
        let version = u32::from_le_bytes(buf[28..32].try_into().unwrap());
        if magic != MAGIC || version != FORMAT_VERSION {
            bail!("unrecognized sstable format (magic={magic:#x}, version={version})");
        }
        let mut footer = Footer {
            index_offset: u64::from_le_bytes(buf[0..8].try_into().unwrap()),
            index_len: u32::from_le_bytes(buf[8..12].try_into().unwrap()),
            bloom_offset: u64::from_le_bytes(buf[12..20].try_into().unwrap()),
            bloom_len: u32::from_le_bytes(buf[20..24].try_into().unwrap()),
            index_hash: None,
            bloom: None,
        };
        integrity::load(file, &mut footer, &buf, file_len - FOOTER_LEN)?;
        Ok(footer)
    }

    fn read_index(file: &mut File, footer: &Footer) -> Result<Vec<BlockHandle>> {
        let buf = read_range(file, footer.index_offset, footer.index_len as usize)?;
        if let Some(expected) = footer.index_hash {
            integrity::verify(&buf, &expected, "index")?;
        }
        let mut reader = ByteReader::new(&buf);
        let num_blocks = reader.take_u32()? as usize;
        // Each block entry is at least 16 bytes (klen + offset + len), so a valid
        // index of N blocks occupies >= 16*N bytes. Reject an impossible count
        // before reserving, so a corrupt length can't drive a huge allocation.
        if num_blocks.saturating_mul(16) > buf.len() {
            bail!(
                "sstable: index claims {num_blocks} blocks but is only {} bytes",
                buf.len()
            );
        }
        let mut index = Vec::with_capacity(num_blocks);
        for _ in 0..num_blocks {
            let klen = reader.take_u32()? as usize;
            let first_key = reader.take(klen)?.to_vec();
            let offset = reader.take_u64()?;
            let len = reader.take_u32()?;
            index.push(BlockHandle {
                first_key,
                offset,
                len,
                digest: None,
            });
        }
        let mut next = 0;
        for bh in &mut index {
            anyhow::ensure!(
                bh.offset == next && bh.len > 0,
                "sstable: invalid block extent"
            );
            next = next
                .checked_add(u64::from(bh.len))
                .context("sstable: extent overflow")?;
            if footer.index_hash.is_some() {
                bh.digest = Some(reader.take(32)?.try_into()?);
            }
        }
        anyhow::ensure!(
            next == footer.index_offset && reader.remaining() == 0,
            "sstable: inconsistent index"
        );
        Ok(index)
    }

    pub fn get(&self, key: &[u8]) -> Result<Option<VersionChain>> {
        let mut file = File::open(&self.path)?;
        let footer = Self::read_footer(&mut file)?;

        // Bloom: skip the whole file if the key is definitely not present.
        if !footer
            .bloom
            .as_ref()
            .context("missing SSTable Bloom filter")?
            .maybe_contains(key)
        {
            return Ok(None);
        }

        // Locate the one block that could contain the key: the last block whose
        // first key is <= the search key.
        let index = Self::read_index(&mut file, &footer)?;
        let candidate = index.partition_point(|bh| bh.first_key.as_slice() <= key);
        if candidate == 0 {
            return Ok(None);
        }
        let block = &index[candidate - 1];

        // Scan just that block.
        let buf = block.read(&mut file)?;
        let mut reader = ByteReader::new(&buf);
        while reader.remaining() >= 4 {
            let klen = reader.take_u32()? as usize;
            let entry_key = reader.take(klen)?;
            let vlen = reader.take_u32()? as usize;
            let val = reader.take(vlen)?;
            if entry_key == key {
                return chain_codec::decode(val).map(Some);
            }
        }
        Ok(None)
    }

    pub fn iter(&self) -> Result<SstableIterator> {
        self.scan_from(&[], None)
    }

    /// Starts at the block containing `start`. The caller filters earlier
    /// keys from that block. No blocks starting at or above `end` are read.
    pub fn range_iter(&self, start: &[u8], end: Bytes) -> Result<SstableIterator> {
        self.scan_from(start, Some(end))
    }

    fn scan_from(&self, start: &[u8], end: Option<Bytes>) -> Result<SstableIterator> {
        let mut file = File::open(&self.path)?;
        let footer = Self::read_footer(&mut file)?;
        let index = Self::read_index(&mut file, &footer)?;
        let first = index
            .partition_point(|bh| bh.first_key.as_slice() <= start)
            .saturating_sub(1);
        Ok(SstableIterator {
            file,
            blocks: index.into_iter().skip(first),
            buf: vec![],
            pos: 0,
            end,
            done: false,
        })
    }
}

struct Footer {
    index_offset: u64,
    index_len: u32,
    bloom_offset: u64,
    bloom_len: u32,
    index_hash: Option<[u8; 32]>,
    bloom: Option<Bloom>,
}

impl BlockHandle {
    fn read(&self, file: &mut File) -> Result<Vec<u8>> {
        let buf = read_range(file, self.offset, self.len as usize)?;
        if let Some(expected) = self.digest {
            integrity::verify(&buf, &expected, "data block")?;
        }
        Ok(buf)
    }
}

/// A block must pass its checksum before any of its rows can be returned.
pub struct SstableIterator {
    file: File,
    blocks: std::iter::Skip<std::vec::IntoIter<BlockHandle>>,
    buf: Vec<u8>,
    pos: usize,
    end: Option<Bytes>,
    done: bool,
}

impl SstableIterator {
    fn read_entry(&mut self) -> Result<Option<(Bytes, VersionChain)>> {
        if self.pos == self.buf.len() {
            let Some(block) = self.blocks.next() else {
                return Ok(None);
            };
            if self
                .end
                .as_ref()
                .is_some_and(|end| block.first_key.as_slice() >= end.as_ref())
            {
                return Ok(None);
            }
            self.buf = block.read(&mut self.file)?;
            self.pos = 0;
        }
        let mut reader = ByteReader::new(&self.buf[self.pos..]);
        let klen = reader.take_u32()? as usize;
        let key = reader.take(klen)?;
        if self.end.as_ref().is_some_and(|end| key >= end.as_ref()) {
            return Ok(None);
        }
        let vlen = reader.take_u32()? as usize;
        let chain = chain_codec::decode(reader.take(vlen)?)?;
        self.pos += reader.pos;
        Ok(Some((Bytes::copy_from_slice(key), chain)))
    }
}

impl Iterator for SstableIterator {
    type Item = Result<(Bytes, VersionChain)>;

    fn next(&mut self) -> Option<Self::Item> {
        if self.done {
            return None;
        }
        let result = self.read_entry();
        self.done = !matches!(result, Ok(Some(_)));
        result.transpose()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::BTreeMap;
    use tempfile::TempDir;

    fn build_sample(path: &Path) {
        let mut data = BTreeMap::new();
        data.insert(Bytes::from_static(b"k1"), VersionChain::default());
        data.insert(Bytes::from_static(b"k2"), VersionChain::default());
        Sstable::build(path, &data).unwrap();
    }

    #[test]
    fn valid_sstable_round_trips() {
        let dir = TempDir::new().unwrap();
        let path = dir.path().join("t.sst");
        build_sample(&path);
        let sst = Sstable::open(&path);
        assert!(sst.get(b"k1").unwrap().is_some());
        assert!(sst.get(b"missing").unwrap().is_none());
        assert_eq!(sst.iter().unwrap().count(), 2);
    }

    #[test]
    fn corrupt_index_length_errors_instead_of_panicking() {
        let dir = TempDir::new().unwrap();
        let path = dir.path().join("t.sst");
        build_sample(&path);

        // Footer (last 32 bytes): index_offset(8) index_len(4) ... Overwrite the
        // index length with a value past EOF; the read must be rejected.
        let mut bytes = std::fs::read(&path).unwrap();
        let n = bytes.len();
        bytes[n - 24..n - 20].copy_from_slice(&u32::MAX.to_le_bytes());
        std::fs::write(&path, &bytes).unwrap();

        assert!(Sstable::open(&path).get(b"k1").is_err());
    }

    #[test]
    fn corrupt_block_count_errors_instead_of_panicking() {
        let dir = TempDir::new().unwrap();
        let path = dir.path().join("t.sst");
        build_sample(&path);

        // Drive the index's block count to a huge value; parsing must reject it
        // rather than panic or reserve an enormous vector.
        let mut bytes = std::fs::read(&path).unwrap();
        let n = bytes.len();
        let index_offset = u64::from_le_bytes(bytes[n - 32..n - 24].try_into().unwrap()) as usize;
        bytes[index_offset..index_offset + 4].copy_from_slice(&u32::MAX.to_le_bytes());
        std::fs::write(&path, &bytes).unwrap();

        assert!(Sstable::open(&path).get(b"k1").is_err());
    }

    #[test]
    fn bloom_decode_validates_header_and_length() {
        let mut bloom = Bloom::new(32);
        for i in 0..32 {
            bloom.add(format!("key-{i}").as_bytes());
        }
        let encoded = bloom.encode();
        let decoded = Bloom::decode(&encoded).unwrap();
        assert_eq!(decoded.num_bits, bloom.num_bits);
        assert_eq!(decoded.num_hashes, bloom.num_hashes);
        assert_eq!(decoded.bits, bloom.bits);
        for i in 0..32 {
            assert!(decoded.maybe_contains(format!("key-{i}").as_bytes()));
        }

        assert!(Bloom::decode(&encoded[..11]).is_err());

        let mut zero_bits = Vec::new();
        zero_bits.extend_from_slice(&0u64.to_le_bytes());
        zero_bits.extend_from_slice(&7u32.to_le_bytes());
        assert!(Bloom::decode(&zero_bits).is_err());

        let mut extra_byte = encoded.clone();
        extra_byte.push(0);
        assert!(Bloom::decode(&extra_byte).is_err());
        let mut missing_byte = encoded.clone();
        missing_byte.pop();
        assert!(Bloom::decode(&missing_byte).is_err());

        let mut huge_bits = zero_bits.clone();
        huge_bits[0..8].copy_from_slice(&u64::MAX.to_le_bytes());
        huge_bits.extend_from_slice(&[0u8; 8]);
        assert!(Bloom::decode(&huge_bits).is_err());

        for num_hashes in [0u32, 65, u32::MAX] {
            let mut bad = encoded.clone();
            bad[8..12].copy_from_slice(&num_hashes.to_le_bytes());
            assert!(Bloom::decode(&bad).is_err());
        }
        for num_hashes in [1u32, 64] {
            let mut boundary = encoded.clone();
            boundary[8..12].copy_from_slice(&num_hashes.to_le_bytes());
            assert!(Bloom::decode(&boundary).is_ok());
        }
    }

    #[test]
    fn bloom_maybe_contains_tolerates_truncated_in_memory_bits() {
        let bloom = Bloom {
            num_bits: 64,
            num_hashes: 7,
            bits: vec![0],
        };
        assert!(!bloom.maybe_contains(b"absent"));
    }
}
