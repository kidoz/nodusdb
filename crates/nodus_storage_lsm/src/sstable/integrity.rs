//! Optional v1 integrity extension of SSTable v2. Earlier readers use the
//! original Bloom extent and seek to the fixed footer from EOF, skipping
//! this trailer. No data bytes or block handle fields have moved.
use super::*;

const TAG: &[u8; 8] = b"NOSSCHK1";
const SIZE: u64 = 8 + 32 + 32;

fn metadata_hash(index_hash: &[u8], bloom: &[u8], footer: &[u8]) -> [u8; 32] {
    Sha256::new()
        .chain_update(TAG)
        .chain_update(index_hash)
        .chain_update(bloom)
        .chain_update(footer)
        .finalize()
        .into()
}

pub(super) fn write(
    out: &mut impl Write,
    index_hash: &[u8],
    bloom: &[u8],
    footer: &[u8],
) -> Result<()> {
    out.write_all(TAG)?;
    out.write_all(index_hash)?;
    out.write_all(&metadata_hash(index_hash, bloom, footer))?;
    Ok(())
}

pub(super) fn verify(buf: &[u8], expected: &[u8; 32], region: &str) -> Result<()> {
    let actual: [u8; 32] = Sha256::digest(buf).into();
    anyhow::ensure!(actual == *expected, "sstable: {region} checksum mismatch");
    Ok(())
}

pub(super) fn load(
    file: &mut File,
    f: &mut Footer,
    footer: &[u8],
    footer_start: u64,
) -> Result<()> {
    anyhow::ensure!(
        f.index_offset.checked_add(u64::from(f.index_len)) == Some(f.bloom_offset),
        "sstable: invalid index extent"
    );
    let end = f
        .bloom_offset
        .checked_add(u64::from(f.bloom_len))
        .context("sstable: Bloom extent overflow")?;
    let gap = footer_start
        .checked_sub(end)
        .context("sstable: invalid Bloom extent")?;
    anyhow::ensure!(
        matches!(gap, 0 | SIZE),
        "sstable: invalid integrity trailer length"
    );
    let bloom = read_range(file, f.bloom_offset, f.bloom_len as usize)?;
    if gap != 0 {
        let trailer = read_range(file, end, SIZE as usize)?;
        anyhow::ensure!(&trailer[..8] == TAG, "sstable: unknown integrity trailer");
        let index_hash = &trailer[8..40];
        anyhow::ensure!(
            metadata_hash(index_hash, &bloom, footer) == trailer[40..],
            "sstable: metadata checksum mismatch"
        );
        f.index_hash = Some(index_hash.try_into()?);
    }
    f.bloom = Some(Bloom::decode(&bloom)?);
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::BTreeMap;

    #[test]
    fn every_region_is_checked_before_returning_corrupt_rows() {
        let dir = tempfile::tempdir().unwrap();
        let data = BTreeMap::from([(Bytes::from_static(b"key"), VersionChain::default())]);
        let table = Sstable::build(dir.path().join("t.sst"), &data).unwrap();
        let bytes = std::fs::read(&table.path).unwrap();
        for pos in 0..bytes.len() {
            let mut damaged = bytes.clone();
            damaged[pos] ^= 1;
            std::fs::write(&table.path, damaged).unwrap();
            assert!(table.get(b"key").is_err(), "point lookup at byte {pos}");
            assert!(
                table
                    .iter()
                    .and_then(|mut rows| rows.next().transpose())
                    .is_err(),
                "iteration at byte {pos}"
            );
            assert!(
                table
                    .range_iter(b"k", Bytes::from_static(b"z"))
                    .and_then(|mut rows| rows.next().transpose())
                    .is_err(),
                "range at byte {pos}"
            );
        }
    }

    #[test]
    fn extension_preserves_old_read_offsets_and_reads_legacy_files() {
        let dir = tempfile::tempdir().unwrap();
        let data = BTreeMap::from([(Bytes::from_static(b"key"), VersionChain::default())]);
        let table = Sstable::build(dir.path().join("legacy.sst"), &data).unwrap();
        let bytes = std::fs::read(&table.path).unwrap();
        let mut footer = bytes[bytes.len() - 32..].to_vec();
        let index = u64::from_le_bytes(footer[..8].try_into().unwrap()) as usize;
        let bloom = u64::from_le_bytes(footer[12..20].try_into().unwrap()) as usize;
        let end = bloom + u32::from_le_bytes(footer[20..24].try_into().unwrap()) as usize;
        assert!(
            Bloom::decode(&bytes[bloom..end])
                .unwrap()
                .maybe_contains(b"key")
        );
        let mut old = ByteReader::new(&bytes[index..bloom]);
        assert_eq!(old.take_u32().unwrap(), 1);
        assert_eq!(old.take_u32().unwrap(), 3);
        assert_eq!(old.take(3).unwrap(), b"key");
        assert_eq!(old.take_u64().unwrap(), 0);
        assert_eq!(old.take_u32().unwrap() as usize, index);
        assert_eq!(old.remaining(), 32);
        let mut legacy = bytes[..bloom - 32].to_vec();
        footer[8..12].copy_from_slice(&((legacy.len() - index) as u32).to_le_bytes());
        footer[12..20].copy_from_slice(&(legacy.len() as u64).to_le_bytes());
        legacy.extend_from_slice(&bytes[bloom..end]);
        legacy.extend_from_slice(&footer);
        std::fs::write(&table.path, legacy).unwrap();
        assert!(table.get(b"key").unwrap().is_some());
        assert_eq!(
            table.iter().unwrap().next().unwrap().unwrap().0.as_ref(),
            b"key"
        );
    }

    #[test]
    fn damaged_later_block_is_detected_only_when_read() {
        let dir = tempfile::tempdir().unwrap();
        let data = (0..1000)
            .map(|i| (Bytes::from(format!("k{i:04}")), VersionChain::default()))
            .collect();
        let table = Sstable::build(dir.path().join("blocks.sst"), &data).unwrap();
        let mut file = File::open(&table.path).unwrap();
        let f = Sstable::read_footer(&mut file).unwrap();
        let blocks = Sstable::read_index(&mut file, &f).unwrap();
        let mut bytes = std::fs::read(&table.path).unwrap();
        bytes[blocks.last().unwrap().offset as usize + 4] ^= 1;
        std::fs::write(&table.path, bytes).unwrap();
        assert!(table.get(b"k0000").unwrap().is_some());
        assert_eq!(
            table
                .range_iter(b"", Bytes::from_static(b"k0002"))
                .unwrap()
                .collect::<Result<Vec<_>>>()
                .unwrap()
                .len(),
            2
        );
        assert!(table.get(b"k0999").is_err());
        assert!(table.iter().unwrap().any(|r| r.is_err()));
    }
}
