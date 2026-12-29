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

use databend_common_expression::TableDataType;
use databend_common_meta_app::schema::secondary_index::SecondaryIndexHead;
use databend_common_meta_app::schema::secondary_index::SecondaryIndexSnapshot;
use databend_common_protos::pb;

use crate::FromToProto;
use crate::Incompatible;
use crate::VER;
use crate::reader_check_msg;

impl FromToProto for SecondaryIndexHead {
    type PB = pb::SecondaryIndexHead;

    fn get_pb_ver(p: &Self::PB) -> u64 {
        p.ver
    }

    fn from_pb(p: Self::PB) -> Result<Self, Incompatible> {
        reader_check_msg(p.ver, p.min_reader_ver)?;
        Ok(Self {
            key_type: TableDataType::from_pb(
                p.key_type
                    .ok_or_else(|| Incompatible::new("missing secondary index key type"))?,
            )?,
            gc_before_ms: p.gc_before_ms,
            snapshot: p.snapshot.map(|s| SecondaryIndexSnapshot {
                format_version: s.format_version,
                manifest: s.manifest,
                segments: s.segments,
                blocks: s.blocks,
                blocks_footer_offset: s.blocks_footer_offset,
            }),
        })
    }

    fn to_pb(&self) -> Self::PB {
        pb::SecondaryIndexHead {
            ver: VER,
            min_reader_ver: 197,
            key_type: Some(self.key_type.to_pb()),
            gc_before_ms: self.gc_before_ms,
            snapshot: self.snapshot.as_ref().map(|s| pb::SecondaryIndexSnapshot {
                format_version: s.format_version,
                manifest: s.manifest.clone(),
                segments: s.segments.clone(),
                blocks: s.blocks.clone(),
                blocks_footer_offset: s.blocks_footer_offset,
            }),
        }
    }
}
