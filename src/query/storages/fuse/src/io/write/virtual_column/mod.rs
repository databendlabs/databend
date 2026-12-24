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

//! Virtual column write-path engine: JSONB path trie filled by the leaf visitors
//! of `jsonb`, zero-copy `TapeCell` columnar tape & type inference, streaming
//! Parquet sidecar builder, and bounded JSON path frequency statistics collector.

mod builder;
mod columnar_tape;
mod parquet_sink;
mod path_statistics;
mod path_trie;
mod variant_column;

pub use builder::VirtualColumnBuildMode;
pub use builder::VirtualColumnBuilder;
pub use builder::VirtualColumnState;
pub use path_statistics::JsonPathStatisticsBuilder;
