//! Frozen SSTable v2 value layout (Bincode 2 standard, via Serde).
//! Keep this independent of changes to the in-memory structs. Changing these
//! bytes requires a new SSTable version and a mixed-version writer gate.

use super::ByteReader;
use anyhow::{Result, bail, ensure};
use nodus_mvcc::{MvccValue, VersionChain};
use nodus_storage_api::TxnId;
use uuid::Uuid;

// Unsigned integers through 250 are literal. Larger values carry a width
// marker followed by the little-endian integer. No field here exceeds u64.
fn put_uint(out: &mut Vec<u8>, value: u64) {
    match value {
        0..=250 => out.push(value as u8),
        251..=0xffff => {
            out.push(251);
            out.extend_from_slice(&(value as u16).to_le_bytes());
        }
        0x1_0000..=0xffff_ffff => {
            out.push(252);
            out.extend_from_slice(&(value as u32).to_le_bytes());
        }
        _ => {
            out.push(253);
            out.extend_from_slice(&value.to_le_bytes());
        }
    }
}

fn uint(reader: &mut ByteReader<'_>) -> Result<u64> {
    Ok(match reader.take(1)?[0] {
        x @ 0..=250 => u64::from(x),
        251 => u64::from(u16::from_le_bytes(reader.take(2)?.try_into()?)),
        252 => u64::from(reader.take_u32()?),
        253 => reader.take_u64()?,
        tag => bail!("sstable: invalid v2 integer marker {tag}"),
    })
}

fn flag(reader: &mut ByteReader<'_>) -> Result<bool> {
    match reader.take(1)?[0] {
        0 => Ok(false),
        1 => Ok(true),
        tag => bail!("sstable: invalid v2 flag {tag}"),
    }
}

pub(super) fn encode(chain: &VersionChain, out: &mut Vec<u8>) {
    put_uint(out, chain.versions.len() as u64);
    for item in &chain.versions {
        out.push(u8::from(item.value.is_some()));
        if let Some(value) = &item.value {
            put_uint(out, value.len() as u64);
            out.extend_from_slice(value);
        }
        put_uint(out, item.version);
        out.push(u8::from(item.txn_id.is_some()));
        if let Some(id) = item.txn_id {
            // UUID's Serde representation includes a byte-string length.
            out.push(16);
            out.extend_from_slice(id.0.as_bytes());
        }
        out.push(u8::from(item.is_intent));
    }
}

pub(super) fn decode(bytes: &[u8]) -> Result<VersionChain> {
    let mut reader = ByteReader::new(bytes);
    let count = usize::try_from(uint(&mut reader)?)?;
    // Even a tombstone needs two option tags, a timestamp and an intent flag.
    ensure!(
        count <= reader.remaining() / 4,
        "sstable: impossible v2 version count"
    );
    let mut versions = Vec::new();
    for _ in 0..count {
        let value = if flag(&mut reader)? {
            let len = usize::try_from(uint(&mut reader)?)?;
            Some(reader.take(len)?.to_vec())
        } else {
            None
        };
        let version = uint(&mut reader)?;
        let txn_id = if flag(&mut reader)? {
            ensure!(
                uint(&mut reader)? == 16,
                "sstable: invalid v2 transaction ID length"
            );
            Some(TxnId(Uuid::from_slice(reader.take(16)?)?))
        } else {
            None
        };
        versions.push(MvccValue {
            value,
            version,
            txn_id,
            is_intent: flag(&mut reader)?,
        });
    }
    ensure!(reader.remaining() == 0, "sstable: trailing v2 chain bytes");
    Ok(VersionChain { versions })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn compare(chain: VersionChain) {
        let mut bytes = Vec::new();
        encode(&chain, &mut bytes);
        let config = bincode_next::config::standard();
        let reference = bincode_next::serde::encode_to_vec(&chain, config).unwrap();
        assert_eq!(bytes, reference);
        assert_eq!(decode(&reference).unwrap().versions, chain.versions);
        let (decoded, used): (VersionChain, _) =
            bincode_next::serde::decode_from_slice(&bytes, config).unwrap();
        assert_eq!(used, bytes.len());
        assert_eq!(decoded.versions, chain.versions);
    }

    #[test]
    fn v2_serde_boundaries() {
        let tombstone = MvccValue {
            value: None,
            version: 7,
            txn_id: None,
            is_intent: false,
        };
        for count in [0, 250, 251, 256] {
            compare(VersionChain {
                versions: vec![tombstone.clone(); count],
            });
        }
        for version in [
            0,
            1,
            250,
            251,
            65535,
            65536,
            4294967295,
            4294967296,
            1712345678901234,
            u64::MAX,
        ] {
            for size in [
                None,
                Some(0),
                Some(1),
                Some(16),
                Some(250),
                Some(251),
                Some(65535),
                Some(65536),
            ] {
                for is_intent in [true, false] {
                    let item = MvccValue {
                        value: size.map(|n| vec![0xab; n]),
                        version,
                        txn_id: is_intent.then_some(TxnId(Uuid::from_bytes([0x42; 16]))),
                        is_intent,
                    };
                    compare(VersionChain {
                        versions: vec![item.clone()],
                    });
                    compare(VersionChain {
                        versions: vec![tombstone.clone(), item],
                    });
                }
            }
        }
    }

    #[test]
    fn legacy_bytes_and_invalid_frames() {
        // Tombstone then an empty write intent with a UUID and a u64 timestamp.
        let bytes = [
            2, 0, 7, 0, 0, 1, 0, 253, 255, 255, 255, 255, 255, 255, 255, 255, 1, 16, 0, 1, 2, 3, 4,
            5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 1,
        ];
        let chain = decode(&bytes).unwrap();
        assert_eq!(chain.versions[0].value, None);
        let intent = chain.active_intent().unwrap();
        assert_eq!(intent.value.as_deref(), Some([].as_slice()));
        assert_eq!(intent.version, u64::MAX);
        assert_eq!(intent.txn_id.unwrap().0.as_bytes(), &bytes[18..34]);
        let mut output = Vec::new();
        encode(&chain, &mut output);
        assert_eq!(output, bytes);
        for end in 0..bytes.len() {
            assert!(decode(&bytes[..end]).is_err());
        }
        for (index, invalid) in [
            (0, 250),
            (1, 2),
            (6, 240),
            (7, 254),
            (16, 2),
            (17, 15),
            (34, 2),
        ] {
            let mut bad = bytes;
            bad[index] = invalid;
            assert!(decode(&bad).is_err());
        }
        output.push(0);
        assert!(decode(&output).is_err());
    }
}
