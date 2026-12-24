// Copyright 2023 Databend Cloud
//
// Licensed under the Elastic License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     https://www.elastic.co/licensing/elastic-license
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

use databend_common_exception::ErrorCode;
use databend_common_expression::DataBlock;
use databend_common_sql::Planner;
use databend_enterprise_query::test_kits::context::EESetup;
use databend_query::interpreters::InterpreterFactory;
use databend_query::test_kits::TestFixture;
use futures::TryStreamExt;

// SQL cannot replace a stream between binding DROP STREAM and running it.
#[tokio::test(flavor = "multi_thread")]
async fn test_drop_stream_keeps_bound_stream() -> anyhow::Result<()> {
    let fixture = TestFixture::setup_with_custom(EESetup::new()).await?;
    fixture
        .execute_command("CREATE TABLE t(a INT) CHANGE_TRACKING = true")
        .await?;
    fixture
        .execute_command("CREATE STREAM s ON TABLE t")
        .await?;

    let ctx = fixture.new_query_ctx().await?;
    let (plan, _) = Planner::new(ctx.clone()).plan_sql("DROP STREAM s").await?;
    fixture
        .execute_command("CREATE OR REPLACE STREAM s ON TABLE t")
        .await?;

    let interpreter = InterpreterFactory::get(ctx.clone(), &plan).await?;
    let result = async {
        let stream = interpreter.execute(ctx).await?;
        stream.try_collect::<Vec<DataBlock>>().await
    }
    .await;
    assert_eq!(
        result.err().map(|e| e.code()),
        Some(ErrorCode::UNKNOWN_STREAM)
    );
    // The replacement is still there.
    fixture.execute_command("DROP STREAM s").await?;
    Ok(())
}
