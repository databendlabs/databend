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

use std::time::Duration;

use databend_common_base::runtime::profile::Profile;
use databend_common_base::runtime::profile::ProfileStatisticsName;

use crate::SpillTarget;

fn record_spill_profile(
    locality: SpillTarget,
    elapsed: Duration,
    bytes: usize,
    local_count: ProfileStatisticsName,
    local_bytes: ProfileStatisticsName,
    local_time: ProfileStatisticsName,
    remote_count: ProfileStatisticsName,
    remote_bytes: ProfileStatisticsName,
    remote_time: ProfileStatisticsName,
) {
    match locality {
        SpillTarget::Local => {
            Profile::record_usize_profile(local_count, 1);
            Profile::record_usize_profile(local_bytes, bytes);
            Profile::record_usize_profile(local_time, elapsed.as_millis() as usize);
        }
        SpillTarget::Remote => {
            Profile::record_usize_profile(remote_count, 1);
            Profile::record_usize_profile(remote_bytes, bytes);
            Profile::record_usize_profile(remote_time, elapsed.as_millis() as usize);
        }
    }
}

pub fn record_write_profile(locality: SpillTarget, elapsed: Duration, write_bytes: usize) {
    record_spill_profile(
        locality,
        elapsed,
        write_bytes,
        ProfileStatisticsName::LocalSpillWriteCount,
        ProfileStatisticsName::LocalSpillWriteBytes,
        ProfileStatisticsName::LocalSpillWriteTime,
        ProfileStatisticsName::RemoteSpillWriteCount,
        ProfileStatisticsName::RemoteSpillWriteBytes,
        ProfileStatisticsName::RemoteSpillWriteTime,
    );
}

pub fn record_read_profile(locality: SpillTarget, elapsed: Duration, read_bytes: usize) {
    record_spill_profile(
        locality,
        elapsed,
        read_bytes,
        ProfileStatisticsName::LocalSpillReadCount,
        ProfileStatisticsName::LocalSpillReadBytes,
        ProfileStatisticsName::LocalSpillReadTime,
        ProfileStatisticsName::RemoteSpillReadCount,
        ProfileStatisticsName::RemoteSpillReadBytes,
        ProfileStatisticsName::RemoteSpillReadTime,
    );
}
