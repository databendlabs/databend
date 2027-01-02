// Copyright 2021 Datafuse Labs
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

//! Apache Iceberg Format Version 3 Puffin `deletion-vector-v1` binary codec and range loader.
//!
//! Binary layout per the Apache Iceberg Puffin specification (`deletion-vector-v1`):
//! - `[0..4)`:   `total_data_len` (`u32` big-endian) = `4 + roaring_portable_bytes.len()`
//! - `[4..8)`:   magic bytes `[0xD1, 0xD3, 0x39, 0x64]` (`0xD1D33964`)
//! - `[8..8+N)`: 64-bit portable Roaring bitmap (`RoaringTreemap::serialize_into`: `u64` LE bucket
//!   count followed by `(u32 LE high_key, portable 32-bit RoaringBitmap)*`)
//! - `[8+N..12+N)`: CRC-32 checksum (`u32` big-endian) over `[4..8+N)` (magic + vector payload).

use std::sync::Arc;

use databend_common_base::base::GlobalInstance;
use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use databend_storages_common_cache::CacheFill;
use databend_storages_common_cache::CacheKind;
use databend_storages_common_cache::CacheManager;
use databend_storages_common_cache::DiskCachedStorage;
use databend_storages_common_cache::kinds::column;
use databend_storages_common_io::ReadSettings as IoReadSettings;
use opendal::Operator;
use roaring::RoaringTreemap;

use crate::parquet_reader::chunk_cache::ParquetChunkCache;

/// 4-byte magic header (`D1 D3 39 64`) of an Apache Iceberg `deletion-vector-v1` Puffin blob.
pub const DELETION_VECTOR_V1_MAGIC: [u8; 4] = [0xD1, 0xD3, 0x39, 0x64];

/// Minimum valid `deletion-vector-v1` blob byte length:
/// 4B length + 4B magic + 8B empty `RoaringTreemap` bucket count + 4B CRC-32 = 20 bytes.
const MIN_DV_BLOB_BYTES: usize = 20;

/// Encodes a 64-bit `RoaringTreemap` of deleted physical row positions into an uncompressed
/// Apache Iceberg `deletion-vector-v1` Puffin blob payload.
pub fn encode_deletion_vector_v1_blob(bitmap: &RoaringTreemap) -> Result<Vec<u8>> {
    let serialized_len = bitmap.serialized_size();
    let payload_with_magic_len = 4usize
        .checked_add(serialized_len)
        .and_then(|len| u32::try_from(len).ok())
        .ok_or_else(|| {
            ErrorCode::StorageOther("Iceberg deletion-vector-v1 payload exceeds u32 byte limit")
        })?;
    let total_blob_len = 4usize + (payload_with_magic_len as usize) + 4usize;
    let mut buf = Vec::with_capacity(total_blob_len);
    buf.extend_from_slice(&payload_with_magic_len.to_be_bytes());
    buf.extend_from_slice(&DELETION_VECTOR_V1_MAGIC);
    bitmap.serialize_into(&mut buf).map_err(|e| {
        ErrorCode::StorageOther(format!("Failed to serialize Iceberg deletion vector: {e}"))
    })?;
    let crc = crc32fast::hash(&buf[4..]);
    buf.extend_from_slice(&crc.to_be_bytes());
    debug_assert_eq!(buf.len(), total_blob_len);
    Ok(buf)
}

/// Decodes and CRC-validates an Apache Iceberg `deletion-vector-v1` Puffin blob payload into a
/// 64-bit `RoaringTreemap` of deleted physical row positions.
pub fn decode_deletion_vector_v1_blob(bytes: &[u8]) -> Result<RoaringTreemap> {
    if bytes.len() < MIN_DV_BLOB_BYTES {
        return Err(ErrorCode::ParquetFileInvalid(format!(
            "Iceberg deletion-vector-v1 blob is truncated ({} bytes < {MIN_DV_BLOB_BYTES})",
            bytes.len()
        )));
    }
    let declared_len = u32::from_be_bytes([bytes[0], bytes[1], bytes[2], bytes[3]]) as usize;
    let expected_total_len = declared_len.checked_add(8).ok_or_else(|| {
        ErrorCode::ParquetFileInvalid("Iceberg deletion-vector-v1 declared length overflow")
    })?;
    if declared_len < 4 || expected_total_len != bytes.len() {
        return Err(ErrorCode::ParquetFileInvalid(format!(
            "Iceberg deletion-vector-v1 length mismatch: header declares {declared_len} payload bytes (total {expected_total_len}), got {} bytes",
            bytes.len()
        )));
    }
    if bytes[4..8] != DELETION_VECTOR_V1_MAGIC {
        return Err(ErrorCode::ParquetFileInvalid(format!(
            "Invalid Iceberg deletion-vector-v1 magic bytes: {:02X?}",
            &bytes[4..8]
        )));
    }
    let crc_offset = bytes.len() - 4;
    let expected_crc = u32::from_be_bytes([
        bytes[crc_offset],
        bytes[crc_offset + 1],
        bytes[crc_offset + 2],
        bytes[crc_offset + 3],
    ]);
    let actual_crc = crc32fast::hash(&bytes[4..crc_offset]);
    if actual_crc != expected_crc {
        return Err(ErrorCode::ParquetFileInvalid(format!(
            "Iceberg deletion-vector-v1 CRC-32 mismatch: expected {expected_crc:#010x}, computed {actual_crc:#010x}"
        )));
    }
    let mut cursor = &bytes[8..crc_offset];
    let bitmap = RoaringTreemap::deserialize_from(&mut cursor).map_err(|e| {
        ErrorCode::ParquetFileInvalid(format!(
            "Invalid portable Roaring bitmap in Iceberg deletion-vector-v1: {e}"
        ))
    })?;
    if !cursor.is_empty() {
        return Err(ErrorCode::ParquetFileInvalid(format!(
            "Iceberg deletion-vector-v1 has {} trailing unconsumed bytes",
            cursor.len()
        )));
    }
    Ok(bitmap)
}

/// Fetches a single `[content_offset .. content_offset + content_size_in_bytes)` Puffin byte range
/// from object storage and decodes its `deletion-vector-v1` bitmap.
pub(crate) async fn read_deletion_vector_blob(
    op: Operator,
    path: &str,
    content_offset: u64,
    content_size_in_bytes: u64,
) -> Result<Arc<RoaringTreemap>> {
    if content_size_in_bytes < MIN_DV_BLOB_BYTES as u64 {
        return Err(ErrorCode::ParquetFileInvalid(format!(
            "Iceberg deletion vector {path} has invalid content_size_in_bytes {content_size_in_bytes}"
        )));
    }
    let end_offset = content_offset
        .checked_add(content_size_in_bytes)
        .ok_or_else(|| {
            ErrorCode::ParquetFileInvalid(format!(
                "Iceberg deletion vector {path} byte range overflow ({content_offset} + {content_size_in_bytes})"
            ))
        })?;
    let bytes = if GlobalInstance::try_get::<Arc<CacheManager>>().is_some()
        && ParquetChunkCache::is_cacheable_operator(&op)
    {
        let storage = DiskCachedStorage::new(op);
        let units = [(0u32, content_offset..end_offset)];
        let read = storage
            .read_units(
                CacheKind::of::<column::Data>(),
                path,
                &units,
                CacheFill::ReadWrite,
                &IoReadSettings::default(),
            )
            .await
            .map_err(|e| {
                ErrorCode::StorageOther(format!(
                    "Failed to read Iceberg deletion vector {path} [{content_offset}..{end_offset}): {e}"
                ))
            })?;
        read.unit(0).ok_or_else(|| {
            ErrorCode::Internal(format!(
                "Iceberg deletion vector {path} [{content_offset}..{end_offset}) unit missing"
            ))
        })?
    } else {
        let buf = op
            .read_with(path)
            .range(content_offset..end_offset)
            .await
            .map_err(|e| {
                ErrorCode::StorageOther(format!(
                    "Failed to read Iceberg deletion vector {path} [{content_offset}..{end_offset}): {e}"
                ))
            })?;
        buf.to_bytes()
    };
    let bitmap = decode_deletion_vector_v1_blob(&bytes)?;
    Ok(Arc::new(bitmap))
}

pub(crate) fn estimate_dv_treemap_bytes(bitmap: &RoaringTreemap) -> usize {
    bitmap.serialized_size().saturating_add(128)
}

#[cfg(test)]
mod tests {
    use opendal::services::Memory;

    use super::*;

    #[test]
    fn test_deletion_vector_v1_roundtrip_including_64bit_positions() {
        let mut expected = RoaringTreemap::new();
        expected.insert(0);
        expected.insert(7);
        expected.insert(42);
        expected.insert_range(10_000..10_256);
        // Exercise 64-bit positions across multiple 32-bit high-key buckets (> 2^32).
        expected.insert((1u64 << 32) + 5);
        expected.insert((3u64 << 32) + 99_999);

        let blob = encode_deletion_vector_v1_blob(&expected).unwrap();
        assert_eq!(&blob[4..8], &DELETION_VECTOR_V1_MAGIC);
        let declared_len = u32::from_be_bytes([blob[0], blob[1], blob[2], blob[3]]) as usize;
        assert_eq!(declared_len + 8, blob.len());

        let decoded = decode_deletion_vector_v1_blob(&blob).unwrap();
        assert_eq!(decoded, expected);
    }

    #[test]
    fn test_deletion_vector_v1_rejects_corrupted_length_magic_crc_and_truncation() {
        let mut bitmap = RoaringTreemap::new();
        bitmap.insert(11);
        bitmap.insert(29);
        let valid = encode_deletion_vector_v1_blob(&bitmap).unwrap();

        // Truncated blob
        assert!(decode_deletion_vector_v1_blob(&valid[..MIN_DV_BLOB_BYTES - 1]).is_err());

        // Corrupted length prefix
        let mut bad_len = valid.clone();
        bad_len[3] = bad_len[3].wrapping_add(1);
        let err = decode_deletion_vector_v1_blob(&bad_len).unwrap_err();
        assert!(err.message().contains("length mismatch"), "{err}");

        // Corrupted magic bytes
        let mut bad_magic = valid.clone();
        bad_magic[4] ^= 0xFF;
        let err = decode_deletion_vector_v1_blob(&bad_magic).unwrap_err();
        assert!(err.message().contains("magic bytes"), "{err}");

        // Corrupted payload bit triggers CRC-32 mismatch
        let mut bad_crc = valid.clone();
        bad_crc[10] ^= 0x01;
        let err = decode_deletion_vector_v1_blob(&bad_crc).unwrap_err();
        assert!(err.message().contains("CRC-32 mismatch"), "{err}");
    }

    #[tokio::test]
    async fn test_read_deletion_vector_blob_slices_exact_puffin_range() {
        let op = Operator::new(Memory::default()).unwrap().finish();
        let mut b1 = RoaringTreemap::new();
        b1.insert(3);
        b1.insert(9);
        let mut b2 = RoaringTreemap::new();
        b2.insert(1);
        b2.insert(100);

        let blob1 = encode_deletion_vector_v1_blob(&b1).unwrap();
        let blob2 = encode_deletion_vector_v1_blob(&b2).unwrap();

        // Simulate a Puffin file: 4B `PFA1` magic + blob1 + blob2 + fake footer.
        let mut puffin_bytes = Vec::new();
        puffin_bytes.extend_from_slice(b"PFA1");
        let off1 = puffin_bytes.len() as u64;
        puffin_bytes.extend_from_slice(&blob1);
        let off2 = puffin_bytes.len() as u64;
        puffin_bytes.extend_from_slice(&blob2);
        puffin_bytes.extend_from_slice(b"PFA1{}PFA1");

        op.write("data/dv.puffin", puffin_bytes).await.unwrap();

        let read1 =
            read_deletion_vector_blob(op.clone(), "data/dv.puffin", off1, blob1.len() as u64)
                .await
                .unwrap();
        let read2 = read_deletion_vector_blob(op, "data/dv.puffin", off2, blob2.len() as u64)
            .await
            .unwrap();
        assert_eq!(*read1, b1);
        assert_eq!(*read2, b2);
    }
}
