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

use std::fmt::Display;
use std::fmt::Formatter;

use databend_common_expression::FieldIndex;
use databend_common_expression::RemoteExpr;
use databend_common_expression::Scalar;
use databend_common_expression::Symbol;
use databend_common_expression::aggregate_function::AggregateBoundOrderByItem;
use databend_common_expression::types::DataType;

use crate::plans::UDFField;
use crate::plans::UDFType;

pub type MatchExpr = Vec<(Option<RemoteExpr>, Option<Vec<(FieldIndex, RemoteExpr)>>)>;

#[derive(Clone, Debug, Eq, PartialEq, serde::Serialize, serde::Deserialize)]
pub struct AggregateFunctionSignature {
    pub name: String,
    pub udaf: Option<(UDFType, Vec<UDFField>)>,
    pub return_type: DataType,
    pub params: Vec<Scalar>,
    pub args: Vec<DataType>,
    pub order_by: Vec<AggregateBoundOrderByItem>,
}

#[derive(Clone, Debug, Eq, PartialEq, serde::Serialize, serde::Deserialize)]
pub struct AggregateFunctionDesc {
    pub sig: AggregateFunctionSignature,
    pub output_column: Symbol,
    /// Bound indices of arguments. Only used in partial aggregation.
    pub arg_indices: Vec<Symbol>,
    pub display: String,
}

#[derive(Clone, Debug, Eq, PartialEq, serde::Serialize, serde::Deserialize)]
pub struct SortDesc {
    pub asc: bool,
    pub nulls_first: bool,
    pub order_by: Symbol,
    pub display_name: String,
}

#[derive(Clone, Debug, serde::Serialize, serde::Deserialize)]
pub struct OnConflictField {
    pub table_field: databend_common_expression::TableField,
    pub field_index: databend_common_expression::FieldIndex,
}

#[derive(serde::Serialize, serde::Deserialize, Clone, Debug, PartialEq, Eq)]
pub enum FragmentKind {
    // Init-partition
    Init,
    // Partitioned by hash
    Normal,
    // Broadcast
    Expansive,
    Merge,
    // Ping-pong based hash shuffle (used by hash join)
    GlobalShuffle,
}

#[derive(Clone, Debug, serde::Serialize, serde::Deserialize, Copy)]
pub enum MutationKind {
    Delete,
    Update,
    Replace,
    Recluster,
    Insert,
    Compact,
    MergeInto,
    /// refresh index, virtual column.
    Refresh,
}

impl MutationKind {
    /// Whether the blocks written get every index of the table. New data leaves the `ASYNC`
    /// indexes to a later refresh; maintenance has read all columns already, so building them
    /// along saves the refresh from reading its output again.
    pub fn builds_async_indexes(&self) -> bool {
        matches!(self, MutationKind::Compact | MutationKind::Recluster)
    }
}

impl Display for MutationKind {
    fn fmt(&self, f: &mut Formatter) -> std::fmt::Result {
        match self {
            MutationKind::Delete => write!(f, "Delete"),
            MutationKind::Insert => write!(f, "Insert"),
            MutationKind::Recluster => write!(f, "Recluster"),
            MutationKind::Update => write!(f, "Update"),
            MutationKind::Replace => write!(f, "Replace"),
            MutationKind::Compact => write!(f, "Compact"),
            MutationKind::MergeInto => write!(f, "MergeInto"),
            MutationKind::Refresh => write!(f, "Refresh"),
        }
    }
}
