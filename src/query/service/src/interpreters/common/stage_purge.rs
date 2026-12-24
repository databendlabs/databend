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

use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use databend_common_exception::ResultExt;
use databend_common_meta_app::principal::StageInfo;
use databend_common_storage::ensure_valid_stage_prefix_name;
use databend_storages_common_io::Files;
use futures_util::StreamExt;
use opendal::ErrorKind;

use crate::sessions::TableContext;

/// Purge a managed stage before mutating its metadata.
/// Callers own any metadata sequence checks and must exclude external stages.
pub(crate) async fn purge_stage(ctx: Arc<dyn TableContext>, stage: &StageInfo) -> Result<()> {
    ensure_valid_stage_prefix_name(&stage.stage_name)?;
    let prefix = stage.stage_prefix();
    let check_aborting = || {
        ctx.check_aborting()
            .with_context(|| "while purging stage files")
    };
    check_aborting()?;

    let op = ctx.get_application_level_data_operator()?.operator();
    let lister = match op
        .lister_with(prefix.trim_start_matches('/'))
        .recursive(true)
        .await
    {
        Ok(lister) => lister,
        Err(err) if err.kind() == ErrorKind::NotFound => return check_aborting(),
        Err(err) => return Err(err.into()),
    };

    let files = Files::create(ctx.clone(), op);
    // Only paths are needed. A concurrent purge may remove entries before a stat.
    let paths = lister.filter_map(|entry| async move {
        match entry {
            Ok(entry) if entry.metadata().is_file() => Some(Ok(entry.path().to_owned())),
            Ok(_) => None,
            // Do not mistake a partial listing for a complete purge.
            Err(err) => Some(Err(ErrorCode::from(err))),
        }
    });
    let mut batches = Box::pin(paths.chunks(1000));
    while let Some(batch) = batches.next().await {
        check_aborting()?;
        files
            .remove_file_in_batch(&batch.into_iter().collect::<Result<Vec<_>>>()?)
            .await?;
    }
    check_aborting()
}
