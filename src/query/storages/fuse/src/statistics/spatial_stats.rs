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

use databend_common_exception::Result;
use databend_common_expression::ScalarRef;
use databend_common_expression::types::geometry::extract_bbox_and_srid;
use databend_common_io::Bbox;
use databend_common_io::UNKNOWN_SRID;
use databend_storages_common_table_meta::meta::SpatialStatistics;
use log::debug;

#[derive(Clone)]
pub struct SpatialStatsBuilder {
    min_x: f64,
    min_y: f64,
    max_x: f64,
    max_y: f64,
    srid: Option<i32>,
    has_null: bool,
    has_value: bool,
    has_empty_rect: bool,
    srid_mixed: bool,
}

impl Default for SpatialStatsBuilder {
    fn default() -> Self {
        Self::new()
    }
}

impl SpatialStatsBuilder {
    pub fn new() -> Self {
        Self {
            min_x: 0.0,
            min_y: 0.0,
            max_x: 0.0,
            max_y: 0.0,
            srid: None,
            has_null: false,
            has_value: false,
            has_empty_rect: false,
            srid_mixed: false,
        }
    }

    pub fn update_value(&mut self, value: ScalarRef) -> Result<()> {
        let Some((bbox, srid)) = extract_bbox_and_srid(value)? else {
            self.has_null = true;
            return Ok(());
        };

        self.update_rect_with_srid(bbox, srid);
        Ok(())
    }

    pub fn update_rect_with_srid(&mut self, bbox: Option<Bbox>, srid: i32) {
        if !self.update_srid(srid) {
            return;
        }
        if let Some(bbox) = bbox {
            self.update_rect(bbox);
        } else {
            self.has_empty_rect = true;
        }
    }

    pub fn srid(&self) -> Option<i32> {
        self.srid
    }

    pub fn is_srid_mixed(&self) -> bool {
        self.srid_mixed
    }

    pub fn is_valid(&self) -> bool {
        !self.srid_mixed && self.has_value
    }

    pub fn finalize(self) -> SpatialStatistics {
        let is_valid = self.is_valid();
        let srid = self.srid.unwrap_or(UNKNOWN_SRID);
        if is_valid {
            SpatialStatistics {
                min_x: self.min_x.into(),
                min_y: self.min_y.into(),
                max_x: self.max_x.into(),
                max_y: self.max_y.into(),
                srid,
                has_null: self.has_null,
                has_empty_rect: self.has_empty_rect,
                is_valid,
            }
        } else {
            SpatialStatistics {
                min_x: 1.0.into(),
                min_y: 1.0.into(),
                max_x: (-1.0).into(),
                max_y: (-1.0).into(),
                srid: UNKNOWN_SRID,
                has_null: self.has_null,
                has_empty_rect: self.has_empty_rect,
                is_valid: false,
            }
        }
    }

    fn update_srid(&mut self, srid: i32) -> bool {
        if let Some(prev) = self.srid {
            if prev != srid {
                debug!("Mixed SRID {} and {}", prev, srid);
                self.srid_mixed = true;
                return false;
            }
        } else {
            self.srid = Some(srid);
        }
        true
    }

    fn update_rect(&mut self, bbox: Bbox) {
        let (min_x, min_y, max_x, max_y) = bbox.corners();
        if self.has_value {
            self.min_x = self.min_x.min(min_x);
            self.min_y = self.min_y.min(min_y);
            self.max_x = self.max_x.max(max_x);
            self.max_y = self.max_y.max(max_y);
        } else {
            self.min_x = min_x;
            self.min_y = min_y;
            self.max_x = max_x;
            self.max_y = max_y;
            self.has_value = true;
        }
    }
}

#[cfg(test)]
mod tests {
    use databend_common_expression::ScalarRef;
    use databend_common_io::geometry::geometry_from_str;

    use super::SpatialStatsBuilder;

    #[test]
    fn test_spatial_stats_builder_mixed_srid() -> databend_common_exception::Result<()> {
        let mut builder = SpatialStatsBuilder::new();
        let ewkb_4326 = geometry_from_str("SRID=4326;POINT(1 1)", None)?;
        let ewkb_3857 = geometry_from_str("SRID=3857;POINT(2 2)", None)?;

        builder.update_value(ScalarRef::Geometry(ewkb_4326.as_slice()))?;
        assert!(!builder.is_srid_mixed());
        let stat = builder.clone().finalize();
        assert!(stat.is_valid);
        assert_eq!(stat.srid, 4326);

        builder.update_value(ScalarRef::Geometry(ewkb_3857.as_slice()))?;
        assert!(builder.is_srid_mixed());
        let stat = builder.finalize();
        assert!(!stat.is_valid);
        assert!(stat.is_unindexable());
        assert_eq!(stat.srid, 0);
        Ok(())
    }

    #[test]
    fn test_spatial_stats_builder_empty_geometry() -> databend_common_exception::Result<()> {
        let mut builder = SpatialStatsBuilder::new();
        let ewkb_empty = geometry_from_str("POINT EMPTY", None)?;
        builder.update_value(ScalarRef::Geometry(ewkb_empty.as_slice()))?;
        assert!(!builder.is_srid_mixed());
        let stat = builder.finalize();
        assert!(!stat.is_valid);
        assert!(stat.is_unindexable());
        assert!(stat.has_empty_rect);
        assert!(
            !databend_storages_common_table_meta::meta::SpatialStatistics::default()
                .is_unindexable(),
            "legacy SRID-0 POINT(0 0) defaultable bounds must not look proven-unindexable"
        );
        assert_eq!(stat.srid, 0);
        Ok(())
    }
}
