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

#![allow(internal_features)]
#![allow(
    clippy::collapsible_if,
    clippy::redundant_iter_cloned,
    clippy::unnecessary_unwrap,
    clippy::uninlined_format_args
)]
#![allow(clippy::large_enum_variant)]
#![allow(clippy::useless_asref)]
#![allow(clippy::diverging_sub_expression)]
#![feature(core_intrinsics)]
#![allow(incomplete_features)]
#![feature(deref_patterns)]
// FIXME: Remove this once the deprecated code is removed
#![allow(deprecated)]

mod parquet_part;
mod read_schema;
mod read_settings;
mod utils;

mod bloom_pruner;
mod copy_into_table;
mod file_order;
pub mod parquet_reader;
mod parquet_table;
mod partition;
mod pruning;
mod row_group_pruner;
mod row_group_queue;
mod row_group_serde;
mod row_lineage;
mod runtime_filter;
mod source;
mod statistics;
mod transformer;
mod variant_binary;
mod variant_codec;
mod variant_shredding;

mod meta;
mod parquet_variant_table;
mod schema;

pub use copy_into_table::ParquetTableForCopy;
pub use meta::read_metadata_and_inline_bytes_cached;
pub use meta::read_metas_in_parallel_for_copy;
pub use parquet_part::DeleteTask;
pub use parquet_part::DeleteType;
pub use parquet_part::ParquetFileColumnBounds;
pub use parquet_part::ParquetFileMeta;
pub use parquet_part::ParquetFilePart;
pub use parquet_part::ParquetFileStats;
pub use parquet_part::ParquetPart;
pub use parquet_part::assign_row_id_file_indices;
pub use parquet_part::extract_row_id_file_paths;
pub use parquet_reader::BatchReadPlan;
pub use parquet_reader::InMemoryRowGroup;
pub use parquet_reader::InmMemoryFile;
pub use parquet_reader::ParquetFileReader;
pub use parquet_reader::ParquetReaderBuilder;
pub use parquet_reader::ParquetWholeFileReader;
pub use parquet_reader::compute_output_read_plan;
pub use parquet_reader::decode_deletion_vector_v1_blob;
pub use parquet_reader::encode_deletion_vector_v1_blob;
pub use parquet_reader::read_all;
pub use parquet_reader::transform_record_batch;
pub use parquet_table::ParquetTable;
pub use parquet_variant_table::ParquetVariantTable;
// for it test
pub use pruning::ParquetPruner;
pub use read_schema::ParquetReadSchema;
pub use read_schema::ParquetSchemaResolver;
pub use read_settings::ReadSettings;
pub use row_group_pruner::RowGroupPruner;
pub use row_group_queue::RowGroupQueue;
pub use row_group_serde::deserialize_row_group_meta;
pub use row_group_serde::deserialize_row_group_meta_from_bytes;
pub use row_group_serde::serialize_row_group_meta;
pub use row_group_serde::serialize_row_group_meta_to_bytes;
pub use row_lineage::ICEBERG_PHYSICAL_LAST_UPDATED_SEQ_FIELD_ID;
pub use row_lineage::ICEBERG_PHYSICAL_ROW_ID_FIELD_ID;
pub use source::ParquetSource;
pub use source::ParquetSourceType;
pub use variant_codec::is_databend_variant_field;
pub use variant_codec::is_parquet_variant_struct_field;
pub use variant_codec::jsonb_array_to_parquet_variant;
pub use variant_codec::jsonb_array_to_parquet_variant_with_mask;
pub use variant_codec::parquet_variant_array_to_jsonb;
pub use variant_codec::parquet_variant_struct_field;
pub use variant_shredding::FileVariantShredPlan;
