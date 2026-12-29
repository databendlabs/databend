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

use std::borrow::Cow;
use std::io::Error;
use std::io::ErrorKind;
use std::io::Read;
use std::marker::PhantomData;

use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use databend_common_frozen_api::FrozenAPI;
use databend_common_io::prelude::BinaryRead;
use serde::Deserialize;
use serde::Serialize;
use serde::de::DeserializeOwned;
#[cfg(feature = "dev")]
use snap::raw::Decoder as SnapDecoder;
#[cfg(feature = "dev")]
use snap::raw::Encoder as SnapEncoder;
use zstd::Decoder as ZstdDecoder;

/// Largest content size a ZSTD frame header may claim for a single allocation.
const MAX_PREALLOC_META_BYTES: u64 = 256 * 1024 * 1024;

// Formerly defined in internal_columns.rs, for dependency reasons, we move it here.
// The "_row_id" of internal column assumes that the max block count of a segment is 2^11
// (during compaction, a more modest constraint is used : 2 * 1000 -1)
pub const NUM_BLOCK_ID_BITS: usize = 11;
pub const MAX_SEGMENT_BLOCK_NUMBER: usize = 1 << NUM_BLOCK_ID_BITS;

#[repr(u8)]
#[derive(serde::Serialize, serde::Deserialize, Default, Debug, Clone, PartialEq, FrozenAPI)]
pub enum MetaCompression {
    None = 0,
    #[default]
    Zstd = 1,
    Snappy = 2,
}

impl TryFrom<u8> for MetaCompression {
    type Error = ErrorCode;

    fn try_from(value: u8) -> std::result::Result<Self, Self::Error> {
        match value {
            0 => Ok(MetaCompression::None),
            1 => Ok(MetaCompression::Zstd),
            2 => Ok(MetaCompression::Snappy),
            other => Err(ErrorCode::UnknownFormat(format!(
                "unsupported compression: {}",
                other
            ))),
        }
    }
}

pub fn compress(compression: &MetaCompression, data: Vec<u8>) -> Result<Vec<u8>> {
    match compression {
        MetaCompression::None => Ok(data),
        // A single-shot frame records its content size, which lets `decompress`
        // allocate the output once. Streaming readers decode it unchanged.
        MetaCompression::Zstd => {
            let mut compressed = zstd::bulk::compress(&data, 0)?;
            // The buffer is reserved for the worst case, and may stay cached
            // as raw block metadata.
            compressed.shrink_to_fit();
            Ok(compressed)
        }
        #[cfg(feature = "dev")]
        MetaCompression::Snappy => Ok(SnapEncoder::new()
            .compress_vec(&data)
            .map_err(|e| Error::new(ErrorKind::InvalidData, e))?),
        #[cfg(not(feature = "dev"))]
        _ => Err(ErrorCode::UnknownFormat(format!(
            "unsupported compression: {:?}",
            compression
        ))),
    }
}

pub fn decompress<'a>(
    compression: &MetaCompression,
    data: impl Into<Cow<'a, [u8]>>,
) -> Result<Vec<u8>> {
    let data = data.into();
    match compression {
        MetaCompression::None => Ok(data.into_owned()),
        MetaCompression::Zstd => {
            // The size comes from the file, so bound the allocation it implies.
            // Older writers streamed frames without a size. Decode those, and any
            // input the single-shot path rejects, as a stream.
            if let Ok(Some(size)) = zstd::zstd_safe::get_frame_content_size(&data)
                && size <= MAX_PREALLOC_META_BYTES
                && let Ok(decompressed) = zstd::bulk::decompress(&data, size as usize)
            {
                return Ok(decompressed);
            }
            let mut decoder = ZstdDecoder::new(&data[..])?;
            let mut decompressed_data = Vec::new();
            decoder
                .read_to_end(&mut decompressed_data)
                .map_err(|e| Error::new(ErrorKind::InvalidData, e))?;
            Ok(decompressed_data)
        }
        #[cfg(feature = "dev")]
        MetaCompression::Snappy => Ok(SnapDecoder::new()
            .decompress_vec(&data)
            .map_err(|e| Error::new(ErrorKind::InvalidData, e))?),
        #[cfg(not(feature = "dev"))]
        _ => Err(ErrorCode::UnknownFormat(format!(
            "unsupported compression: {:?}",
            compression
        ))),
    }
}

#[repr(u8)]
#[derive(serde::Serialize, serde::Deserialize, Debug, Clone, PartialEq, FrozenAPI)]
pub enum MetaEncoding {
    Bincode = 1,
    MessagePack = 2,
    Json = 3,
}

impl TryFrom<u8> for MetaEncoding {
    type Error = ErrorCode;

    fn try_from(value: u8) -> std::result::Result<Self, Self::Error> {
        match value {
            1 => Ok(MetaEncoding::Bincode),
            2 => Ok(MetaEncoding::MessagePack),
            3 => Ok(MetaEncoding::Json),
            other => Err(ErrorCode::UnknownFormat(format!(
                "unsupported encoding: {}",
                other
            ))),
        }
    }
}

pub fn encode<T: Serialize>(encoding: &MetaEncoding, data: &T) -> Result<Vec<u8>> {
    match encoding {
        MetaEncoding::Bincode => {
            Ok(bincode_v1::serialize(data).map_err(|e| Error::new(ErrorKind::InvalidData, e))?)
        }
        MetaEncoding::MessagePack => {
            // using to_vec_named to keep the format backward compatible
            let bytes = rmp_serde::to_vec_named(&data)
                .map_err(|e| Error::new(ErrorKind::InvalidData, e))?;
            Ok(bytes)
        }
        MetaEncoding::Json => Ok(serde_json::to_vec(&data)?),
    }
}

pub fn decode<'a, T: Deserialize<'a>>(encoding: &MetaEncoding, data: &'a [u8]) -> Result<T> {
    Ok(match encoding {
        MetaEncoding::Bincode => {
            bincode_v1::deserialize(data).map_err(|e| Error::new(ErrorKind::InvalidData, e))
        }
        MetaEncoding::MessagePack => {
            rmp_serde::from_slice(data).map_err(|e| Error::new(ErrorKind::InvalidData, e))
        }
        MetaEncoding::Json => {
            serde_json::from_slice::<T>(data).map_err(|e| Error::new(ErrorKind::InvalidData, e))
        }
    }?)
}

pub fn read_and_deserialize<R, T>(
    reader: &mut R,
    size: u64,
    encoding: &MetaEncoding,
    compression: &MetaCompression,
) -> Result<T>
where
    R: Read,
    T: DeserializeOwned,
{
    let mut compressed_data = vec![0; size as usize];
    reader.read_exact(&mut compressed_data)?;

    let decompressed_data = decompress(compression, compressed_data)?;

    decode(encoding, &decompressed_data)
}

pub struct SegmentHeader {
    pub version: u64,
    pub encoding: MetaEncoding,
    pub compression: MetaCompression,
    pub blocks_size: u64,
    pub summary_size: u64,
}

pub fn decode_segment_header<R>(reader: &mut R) -> Result<SegmentHeader>
where R: Read {
    let version = reader.read_scalar::<u64>()?;
    let encoding = MetaEncoding::try_from(reader.read_scalar::<u8>()?)?;
    let compression = MetaCompression::try_from(reader.read_scalar::<u8>()?)?;
    let blocks_size: u64 = reader.read_scalar::<u64>()?;
    let summary_size: u64 = reader.read_scalar::<u64>()?;
    Ok(SegmentHeader {
        version,
        encoding,
        compression,
        blocks_size,
        summary_size,
    })
}

pub fn load_json<T>(r: impl Read, _v: &PhantomData<T>) -> Result<T>
where T: DeserializeOwned {
    Ok(serde_json::from_reader(r)?)
}

#[cfg(test)]
mod tests {
    use std::io::Write;

    use super::*;

    fn payload() -> Vec<u8> {
        (0..200_000u32)
            .flat_map(|i| (i % 977).to_le_bytes())
            .collect()
    }

    #[test]
    fn test_zstd_reads_streamed_frames_from_older_writers() {
        let raw = payload();
        let mut encoder = zstd::Encoder::new(Vec::new(), 0).unwrap();
        encoder.write_all(&raw).unwrap();
        let streamed = encoder.finish().unwrap();
        assert_eq!(
            zstd::zstd_safe::get_frame_content_size(&streamed).unwrap(),
            None
        );
        assert_eq!(decompress(&MetaCompression::Zstd, streamed).unwrap(), raw);
    }

    #[test]
    fn test_zstd_round_trip_records_size() {
        for raw in [vec![], b"x".to_vec(), payload()] {
            let compressed = compress(&MetaCompression::Zstd, raw.clone()).unwrap();
            assert_eq!(compressed.capacity(), compressed.len());
            assert_eq!(
                zstd::zstd_safe::get_frame_content_size(&compressed).unwrap(),
                Some(raw.len() as u64)
            );
            let mut decoder = zstd::Decoder::new(&compressed[..]).unwrap();
            let mut streamed = Vec::new();
            decoder.read_to_end(&mut streamed).unwrap();
            assert_eq!(streamed, raw);
            assert_eq!(decompress(&MetaCompression::Zstd, compressed).unwrap(), raw);
        }
    }

    #[test]
    fn test_zstd_rejects_a_frame_larger_than_its_header() {
        let mut frame = zstd::bulk::compress(&payload(), 0).unwrap();
        // Descriptor 0xA0: a 4-byte content size follows it at bytes 5..9.
        assert_eq!(frame[4], 0xA0);
        frame[5..9].copy_from_slice(&10u32.to_le_bytes());
        assert!(decompress(&MetaCompression::Zstd, frame).is_err());
    }
}
