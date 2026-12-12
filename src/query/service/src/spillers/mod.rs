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

mod adapter;
mod async_buffer;
mod block_reader;
mod block_writer;
mod inner;
mod partition_buffer;
mod serialize;
mod sort;
#[cfg(test)]
mod test_memory;

pub use adapter::*;
pub use async_buffer::BufferWriter;
pub use async_buffer::SpillTarget;
pub use async_buffer::SpillsBufferPool;
pub use async_buffer::SpillsDataReader;
pub use async_buffer::SpillsDataWriter;
pub use block_writer::*;
pub use databend_common_pipeline_transforms::traits::Location;
pub use inner::*;
pub use partition_buffer::PartitionBuffer;
pub use partition_buffer::PartitionBufferFetchOption;
pub use serialize::Layout;
pub(crate) use serialize::LocalIpcZstdLayout;
pub(crate) use serialize::deserialize_local_ipc_zstd;
pub(crate) use serialize::serialize_local_ipc_zstd_with_level;
pub use sort::SortSpillerImpl;
