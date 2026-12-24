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

use std::sync::Arc;

use async_trait::async_trait;
use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use databend_common_expression::DataBlock;
use databend_common_expression::QuerySpecificValues;

use crate::DefinitionScope;
use crate::MetadataRef;
use crate::Symbol;
use crate::optimizer::ir::PlannedQuery;

#[async_trait]
pub trait QueryExecutor: Send + Sync {
    async fn execute_query_with_sql_string(&self, sql: &str) -> Result<Vec<DataBlock>>;

    /// Execute a materialized CTE producer in its definition's scope, without
    /// changing the enclosing session.
    async fn execute_query_in_scope(
        &self,
        sql: &str,
        scope: DefinitionScope,
    ) -> Result<Vec<DataBlock>> {
        if !scope.is_session() {
            return Err(ErrorCode::Unimplemented(
                "Query executor does not support a stored query binding context",
            ));
        }
        self.execute_query_with_sql_string(sql).await
    }

    /// Execute a locally planned query while planning and return its blocks projected to
    /// `output_columns`, or `None` when the executor declines to run it, e.g. because reading
    /// it would exceed the planning-time budget.
    async fn execute_planned_query(
        &self,
        _planned: PlannedQuery,
        _metadata: MetadataRef,
        _output_columns: &[Symbol],
    ) -> Result<Option<Vec<DataBlock>>> {
        Ok(None)
    }
}

/// Records each query it runs: a result read while planning is valid only for the current
/// query, so the planner cache must not store the plan built from it.
pub(crate) struct RecordingQueryExecutor {
    inner: Arc<dyn QueryExecutor>,
    query_specific_values: QuerySpecificValues,
}

impl RecordingQueryExecutor {
    pub(crate) fn wrap(
        inner: Arc<dyn QueryExecutor>,
        query_specific_values: QuerySpecificValues,
    ) -> Arc<dyn QueryExecutor> {
        Arc::new(Self {
            inner,
            query_specific_values,
        })
    }
}

#[async_trait]
impl QueryExecutor for RecordingQueryExecutor {
    async fn execute_query_with_sql_string(&self, sql: &str) -> Result<Vec<DataBlock>> {
        self.query_specific_values.record();
        self.inner.execute_query_with_sql_string(sql).await
    }

    async fn execute_query_in_scope(
        &self,
        sql: &str,
        scope: DefinitionScope,
    ) -> Result<Vec<DataBlock>> {
        self.query_specific_values.record();
        self.inner.execute_query_in_scope(sql, scope).await
    }

    async fn execute_planned_query(
        &self,
        planned: PlannedQuery,
        metadata: MetadataRef,
        output_columns: &[Symbol],
    ) -> Result<Option<Vec<DataBlock>>> {
        self.inner
            .execute_planned_query(planned, metadata, output_columns)
            .await
    }
}
