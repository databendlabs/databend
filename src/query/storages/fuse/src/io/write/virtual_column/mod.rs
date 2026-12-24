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
//! of `jsonb`, zero-copy `TapeCell` columnar tape & type inference, Parquet sidecar builder,
//! and bounded JSON path frequency statistics collector.

mod builder;
mod columnar_tape;
mod path_statistics;
mod path_trie;

pub use builder::VirtualColumnBuildMode;
pub use builder::VirtualColumnBuilder;
pub use builder::VirtualColumnState;
use databend_common_column::bitmap::Bitmap;
use databend_common_expression::BlockEntry;
use databend_common_expression::Column;
use databend_common_expression::TableDataType;
use databend_common_expression::TableField;
use databend_common_expression::TableSchemaRef;
use databend_common_expression::types::BinaryColumn;
pub use path_statistics::JsonPathStatisticsBuilder;

pub(super) fn extract_variant_fields(schema: &TableSchemaRef) -> (Vec<TableField>, Vec<usize>) {
    let mut fields = Vec::new();
    let mut offsets = Vec::new();
    for (i, field) in schema.fields().iter().enumerate() {
        if field.data_type().remove_nullable() == TableDataType::Variant {
            fields.push(field.clone());
            offsets.push(i);
        }
    }
    (fields, offsets)
}

#[inline]
pub(super) fn clamp_policy_limit(configured: usize, max_default: usize) -> usize {
    if configured == 0 {
        max_default
    } else {
        configured.min(max_default)
    }
}

#[inline]
pub(super) fn fast_variant_column(entry: &BlockEntry) -> Option<(&BinaryColumn, Option<&Bitmap>)> {
    match entry {
        BlockEntry::Column(Column::Variant(bin)) => Some((bin, None)),
        BlockEntry::Column(Column::Nullable(inner)) => match inner.column() {
            Column::Variant(bin) => Some((bin, Some(inner.validity()))),
            _ => None,
        },
        _ => None,
    }
}
