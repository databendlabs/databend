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

use std::fmt::Debug;
use std::io::Read;
use std::io::Write;
use std::sync::Arc;

use databend_common_base::base::ProgressValues;
use databend_common_base::base::SpillProgress;
use databend_common_exception::ErrorCode;
use databend_common_exception::Result;

use crate::sessions::QueryContext;
use crate::sessions::TableContextProgress;

#[inline]
fn write_u8(bytes: &mut impl Write, v: u8) -> std::io::Result<()> {
    bytes.write_all(&[v])
}

#[inline]
fn write_u64_be(bytes: &mut impl Write, v: u64) -> std::io::Result<()> {
    bytes.write_all(&v.to_be_bytes())
}

#[inline]
fn read_u8(bytes: &mut impl Read) -> std::io::Result<u8> {
    let mut buf = [0u8; 1];
    bytes.read_exact(&mut buf)?;
    Ok(buf[0])
}

#[inline]
fn read_u64_be(bytes: &mut impl Read) -> std::io::Result<u64> {
    let mut buf = [0u8; 8];
    bytes.read_exact(&mut buf)?;
    Ok(u64::from_be_bytes(buf))
}

#[allow(clippy::enum_variant_names)]
#[derive(Debug)]
pub enum ProgressInfo {
    MemoryUsage(usize, usize),
    ScanProgress(ProgressValues),
    WriteProgress(ProgressValues),
    ResultProgress(ProgressValues),
    SpillTotalStats(SpillProgress),
}

impl ProgressInfo {
    pub fn inc(&self, source_target: &str, ctx: &Arc<QueryContext>) {
        match self {
            ProgressInfo::ScanProgress(values) => ctx.get_scan_progress().incr(values),
            ProgressInfo::WriteProgress(values) => ctx.get_write_progress().incr(values),
            ProgressInfo::ResultProgress(values) => ctx.get_result_progress().incr(values),
            ProgressInfo::SpillTotalStats(values) => {
                ctx.set_cluster_spill_progress(source_target, values.clone())
            }
            ProgressInfo::MemoryUsage(_, _) => unreachable!(),
        };
    }

    pub fn write<T: Write>(self, bytes: &mut T) -> Result<()> {
        let (info_type, values) = match self {
            ProgressInfo::ScanProgress(values) => (1_u8, values),
            ProgressInfo::WriteProgress(values) => (2_u8, values),
            ProgressInfo::ResultProgress(values) => (3_u8, values),
            ProgressInfo::SpillTotalStats(values) => {
                write_u8(bytes, 4)?;
                write_u64_be(bytes, values.file_nums as u64)?;
                write_u64_be(bytes, values.bytes as u64)?;
                return Ok(());
            }
            ProgressInfo::MemoryUsage(memory_usage, peek_memory_usage) => {
                write_u8(bytes, 5)?;
                write_u64_be(bytes, memory_usage as u64)?;
                write_u64_be(bytes, peek_memory_usage as u64)?;
                return Ok(());
            }
        };

        write_u8(bytes, info_type)?;
        write_u64_be(bytes, values.rows as u64)?;
        write_u64_be(bytes, values.bytes as u64)?;
        Ok(())
    }

    pub fn read<T: Read>(bytes: &mut T) -> Result<ProgressInfo> {
        let info_type = read_u8(bytes)?;

        if info_type == 4 {
            let nums = read_u64_be(bytes)? as usize;
            let bytes = read_u64_be(bytes)? as usize;
            return Ok(ProgressInfo::SpillTotalStats(SpillProgress::new(
                nums, bytes,
            )));
        }

        if info_type == 5 {
            let memory_usage = read_u64_be(bytes)? as usize;
            let peek_memory_usage = read_u64_be(bytes)? as usize;
            return Ok(ProgressInfo::MemoryUsage(memory_usage, peek_memory_usage));
        }

        let rows = read_u64_be(bytes)? as usize;
        let bytes = read_u64_be(bytes)? as usize;

        match info_type {
            1 => Ok(ProgressInfo::ScanProgress(ProgressValues { rows, bytes })),
            2 => Ok(ProgressInfo::WriteProgress(ProgressValues { rows, bytes })),
            3 => Ok(ProgressInfo::ResultProgress(ProgressValues { rows, bytes })),
            _ => Err(ErrorCode::Unimplemented(format!(
                "Unimplemented progress info type, {}",
                info_type
            ))),
        }
    }
}
