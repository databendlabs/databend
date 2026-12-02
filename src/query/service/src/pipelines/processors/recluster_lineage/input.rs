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

//! Where the column chunks of the inputs of a task are.

use databend_common_catalog::plan::ReclusterTask;
use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use databend_common_expression::ColumnId;
use databend_common_storages_fuse::FuseBlockPartInfo;
use databend_common_storages_fuse::io::BlockReader;
use databend_storages_common_table_meta::meta::Compression;

/// The column chunk of one Parquet leaf in one input block.
pub(super) struct LeafChunk {
    pub(super) column_id: ColumnId,
    /// Index of the file in [`RunInput::files`].
    pub(super) file: usize,
    pub(super) offset: u64,
    pub(super) len: u64,
    pub(super) compression: Compression,
    /// Whether the leaf is inside an array or a map, see [`BlockReader::field_leaves`].
    pub(super) repeated: bool,
}

/// One input block of the task, an ordered run.
pub(super) struct RunInput {
    /// Index of the block among the parts of the task, which also count the blocks without
    /// rows.
    pub(super) part: u32,
    pub(super) files: Vec<String>,
    pub(super) rows: usize,
    /// The leaf chunks of every field of the table schema, by field; none for a field the
    /// block does not store, which reads as its default value.
    pub(super) fields: Vec<Vec<LeafChunk>>,
    /// The estimated bytes of the rows in memory.
    pub(super) bytes: usize,
}

/// The input blocks of a task with rows, and the fields the key merge reads.
pub(super) struct TaskInput {
    pub(super) runs: Vec<RunInput>,
    pub(super) key_fields: Vec<usize>,
}

impl TaskInput {
    pub(super) fn try_create(
        task: &ReclusterTask,
        reader: &BlockReader,
        num_fields: usize,
        key_fields: Vec<usize>,
    ) -> Result<Self> {
        let leaves = (0..num_fields)
            .map(|field| reader.field_leaves(field))
            .collect::<Vec<_>>();
        // Bytes in memory per byte stored, to estimate the bytes of the rows of a run.
        let expansion = match task.total_compressed {
            0 => 1.0,
            compressed => task.total_bytes as f64 / compressed as f64,
        };
        let mut runs = Vec::with_capacity(task.parts.len());
        for (part_index, part) in task.parts.partitions.iter().enumerate() {
            let part = FuseBlockPartInfo::from_part(part)?;
            if part.nums_rows == 0 {
                continue;
            }
            let files = part.data_files();
            let mut fields = Vec::with_capacity(num_fields);
            let mut stored = 0u64;
            for field_leaves in &leaves {
                let mut chunks = Vec::with_capacity(field_leaves.len());
                for (column_id, repeated) in field_leaves {
                    let Some((file, meta)) = files
                        .iter()
                        .enumerate()
                        .find_map(|(i, file)| Some((i, file.col_metas.get(column_id)?)))
                    else {
                        continue;
                    };
                    let (offset, len) = meta.offset_length();
                    stored += len;
                    chunks.push(LeafChunk {
                        column_id: *column_id,
                        file,
                        offset,
                        len,
                        compression: files[file].compression,
                        repeated: *repeated,
                    });
                }
                if !chunks.is_empty() && chunks.len() != field_leaves.len() {
                    return Err(ErrorCode::Internal(format!(
                        "recluster input block {} stores {} of the {} leaves of a field",
                        part.location,
                        chunks.len(),
                        field_leaves.len()
                    )));
                }
                fields.push(chunks);
            }
            runs.push(RunInput {
                part: u32::try_from(part_index)
                    .map_err(|_| ErrorCode::Internal("too many recluster input blocks"))?,
                files: files.iter().map(|file| file.location.to_string()).collect(),
                rows: part.nums_rows,
                fields,
                bytes: (stored as f64 * expansion) as usize,
            });
        }
        if u32::try_from(runs.len()).is_err()
            || runs.iter().any(|run| u32::try_from(run.rows).is_err())
        {
            return Err(ErrorCode::Internal(
                "recluster task too large for a lineage",
            ));
        }
        Ok(Self { runs, key_fields })
    }
}
