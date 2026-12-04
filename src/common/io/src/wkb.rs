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

const WKB_XDR: u8 = 0;
const WKB_NDR: u8 = 1;
const WKB_Z: u32 = 0x8000_0000;
const WKB_M: u32 = 0x4000_0000;
const WKB_SRID: u32 = 0x2000_0000;
const WKB_TYPE_MASK: u32 = 0xFF;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Endian {
    Big,
    Little,
}

fn read_array<const N: usize>(raw: &mut &[u8]) -> Result<[u8; N], String> {
    let Some((head, tail)) = raw.split_first_chunk::<N>() else {
        return Err(format!("Unexpected EOF reading {N} bytes"));
    };
    *raw = tail;
    Ok(*head)
}

pub fn read_wkb_header(mut raw: &[u8]) -> Result<WkbInfo, String> {
    let [byte_order] = read_array(&mut raw)?;
    let endian = match byte_order {
        WKB_XDR => Endian::Big,
        WKB_NDR => Endian::Little,
        _ => return Err("Unexpected byte order.".to_string()),
    };

    let type_bytes = read_array::<4>(&mut raw)?;
    let type_id = match endian {
        Endian::Little => u32::from_le_bytes(type_bytes),
        Endian::Big => u32::from_be_bytes(type_bytes),
    };

    let srid = if type_id & WKB_SRID != 0 {
        let srid_bytes = read_array::<4>(&mut raw)?;
        Some(match endian {
            Endian::Little => i32::from_le_bytes(srid_bytes),
            Endian::Big => i32::from_be_bytes(srid_bytes),
        })
    } else {
        None
    };

    let base_type = match type_id & WKB_TYPE_MASK {
        1 => WkbType::Point,
        2 => WkbType::LineString,
        3 => WkbType::Polygon,
        4 => WkbType::MultiPoint,
        5 => WkbType::MultiLineString,
        6 => WkbType::MultiPolygon,
        7 => WkbType::GeometryCollection,
        _ => return Err("Unknown Geometry Type".to_string()),
    };

    Ok(WkbInfo {
        endian,
        base_type,
        has_z: type_id & WKB_Z != 0,
        has_m: type_id & WKB_M != 0,
        srid,
    })
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WkbType {
    Point = 1,
    LineString = 2,
    Polygon = 3,
    MultiPoint = 4,
    MultiLineString = 5,
    MultiPolygon = 6,
    GeometryCollection = 7,
}

#[derive(Debug, PartialEq, Eq)]
pub struct WkbInfo {
    pub endian: Endian,
    pub base_type: WkbType,
    pub has_z: bool,
    pub has_m: bool,
    pub srid: Option<i32>,
}

pub const POINT_SIZE: usize = 21;

pub fn make_point(x: f64, y: f64) -> Vec<u8> {
    let mut bytes = Vec::with_capacity(POINT_SIZE);
    bytes.push(WKB_NDR);
    bytes.extend_from_slice(&(WkbType::Point as u32).to_le_bytes());
    bytes.extend_from_slice(&x.to_le_bytes());
    bytes.extend_from_slice(&y.to_le_bytes());
    bytes
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_make_point_and_read_wkb_header() {
        let point = make_point(-74.0, 40.7);
        assert_eq!(point.len(), POINT_SIZE);
        let info = read_wkb_header(&point).unwrap();
        assert_eq!(info, WkbInfo {
            endian: Endian::Little,
            base_type: WkbType::Point,
            has_z: false,
            has_m: false,
            srid: None,
        });

        // Big-endian EWKB Point with SRID 4326 and Z flag
        let mut be = vec![WKB_XDR];
        be.extend_from_slice(&(1u32 | WKB_SRID | WKB_Z).to_be_bytes());
        be.extend_from_slice(&4326i32.to_be_bytes());
        let be_info = read_wkb_header(&be).unwrap();
        assert_eq!(be_info, WkbInfo {
            endian: Endian::Big,
            base_type: WkbType::Point,
            has_z: true,
            has_m: false,
            srid: Some(4326),
        });

        assert!(read_wkb_header(&[]).is_err());
        assert!(read_wkb_header(&[2]).is_err());
        assert!(read_wkb_header(&[WKB_NDR, 1, 0]).is_err());
    }
}
