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

pub(crate) mod chunk_cache;
mod predicate;
mod read_policy;
pub(crate) mod reader;
pub mod row_group;
pub(crate) mod row_pos;
mod topk;
pub(crate) mod utils;

pub use read_policy::*;
pub use reader::InmMemoryFile;
pub use reader::ParquetFileReader;
pub use reader::ParquetReaderBuilder;
pub use reader::ParquetWholeFileReader;
pub use reader::RowGroupReader;
pub use reader::decode_deletion_vector_v1_blob;
pub use reader::encode_deletion_vector_v1_blob;
pub use row_group::InMemoryRowGroup;
pub use row_group::RowGroupCore;
pub use row_group::cached_range_full_read;
pub use utils::BatchReadPlan;
pub use utils::DataBlockIterator;
pub use utils::compute_output_read_plan;
pub use utils::transform_record_batch;
