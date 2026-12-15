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

use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use databend_common_expression::DataBlock;
use databend_common_expression::ScalarRef;
use databend_common_expression::TableSchemaRef;
use databend_common_expression::types::VectorScalarRef;
use databend_common_expression::types::date::date_from_days;
use databend_common_expression::types::interval::interval_to_string;
use databend_common_expression::types::number::NumberScalar;
use databend_common_expression::types::timestamp::timestamp_from_micros;
use databend_common_expression::types::timestamp_ntz::CIVIL_TZ;
use databend_common_io::deserialize_bitmap;
use databend_common_io::prelude::OutputFormatSettings;
use geozero::ToJson;
use geozero::wkb::Ewkb;
use serde_json::Map as JsonMap;
use serde_json::Value as JsonValue;

use crate::output_format::OutputFormat;

pub struct JSONOutputFormat {
    schema: TableSchemaRef,
    first_block: bool,
    first_row: bool,
    rows: usize,
    format_settings: OutputFormatSettings,
}

impl JSONOutputFormat {
    pub fn create(schema: TableSchemaRef, format_settings: OutputFormatSettings) -> Self {
        Self {
            schema,
            first_block: true,
            first_row: true,
            rows: 0,
            format_settings,
        }
    }

    fn format_schema(&self) -> Result<Vec<u8>> {
        let fields = self.schema.fields();
        if fields.is_empty() {
            return Ok(b"\"meta\":[]".to_vec());
        }
        let mut res = b"\"meta\":[".to_vec();
        for field in fields {
            res.push(b'{');
            res.extend_from_slice(b"\"name\":\"");
            res.extend_from_slice(field.name().as_bytes());
            res.extend_from_slice(b"\",\"type\":\"");
            res.extend_from_slice(field.data_type().wrapped_display().as_bytes());
            res.extend_from_slice(b"\"}");
            res.push(b',');
        }
        res.pop();
        res.extend_from_slice(b"]");
        Ok(res)
    }
}

/// Parses the GeoJSON text of a geometry or geography value.
fn geo_json_to_json(geo_json: geozero::error::Result<String>) -> Result<JsonValue> {
    let geo_json = geo_json.map_err(|e| ErrorCode::BadBytes(format!("Invalid ewkb value, {e}")))?;
    let value = jsonb::parse_value(geo_json.as_bytes())
        .map_err(|e| ErrorCode::Internal(format!("Invalid GeoJSON text, {e}")))?;
    Ok(value.into())
}

fn scalar_to_json(s: ScalarRef<'_>, format: &OutputFormatSettings) -> Result<JsonValue> {
    match s {
        ScalarRef::Null => Ok(JsonValue::Null),
        ScalarRef::Boolean(v) => Ok(JsonValue::Bool(v)),
        ScalarRef::Number(v) => Ok(match v {
            NumberScalar::Int8(v) => JsonValue::Number(v.into()),
            NumberScalar::Int16(v) => JsonValue::Number(v.into()),
            NumberScalar::Int32(v) => JsonValue::Number(v.into()),
            NumberScalar::Int64(v) => JsonValue::Number(v.into()),
            NumberScalar::UInt8(v) => JsonValue::Number(v.into()),
            NumberScalar::UInt16(v) => JsonValue::Number(v.into()),
            NumberScalar::UInt32(v) => JsonValue::Number(v.into()),
            NumberScalar::UInt64(v) => JsonValue::Number(v.into()),
            NumberScalar::Float32(v) => {
                JsonValue::Number(serde_json::Number::from_f64(f32::from(v) as f64).unwrap())
            }
            NumberScalar::Float64(v) => {
                JsonValue::Number(serde_json::Number::from_f64(v.into()).unwrap())
            }
        }),
        ScalarRef::Decimal(x) => Ok(serde_json::to_value(x.to_string()).unwrap()),
        ScalarRef::Date(v) => {
            let dt = date_from_days(v);
            Ok(serde_json::to_value(dt.format("%Y-%m-%d").to_string()).unwrap())
        }
        ScalarRef::Interval(v) => {
            Ok(serde_json::to_value(interval_to_string(&v).to_string()).unwrap())
        }
        ScalarRef::Timestamp(v) => {
            let dt = timestamp_from_micros(v, &format.timezone);
            Ok(serde_json::to_value(dt.format("%Y-%m-%d %H:%M:%S").to_string()).unwrap())
        }
        ScalarRef::TimestampTz(v) => Ok(serde_json::to_value(v.to_string()).unwrap()),
        ScalarRef::TimestampNtz(v) => {
            let dt = timestamp_from_micros(v, &CIVIL_TZ);
            Ok(serde_json::to_value(dt.format("%Y-%m-%d %H:%M:%S").to_string()).unwrap())
        }
        ScalarRef::EmptyArray => Ok(JsonValue::Array(vec![])),
        ScalarRef::EmptyMap => Ok(JsonValue::Object(JsonMap::new())),
        ScalarRef::Binary(x) => Ok(JsonValue::String(format.format_binary(x)?.into_owned())),
        ScalarRef::Opaque(x) => Ok(hex::encode_upper(x.to_le_bytes()).into()),
        ScalarRef::String(x) => Ok(JsonValue::String(x.to_string())),
        ScalarRef::Array(x) => {
            let vals = x
                .iter()
                .map(|x| scalar_to_json(x.clone(), format))
                .collect::<Result<Vec<_>>>()?;
            Ok(JsonValue::Array(vals))
        }
        ScalarRef::Map(x) => {
            let mut vals = JsonMap::new();
            for s in x.iter() {
                match s {
                    ScalarRef::Tuple(t) => {
                        let k = scalar_to_json(t[0].clone(), format)?;
                        let v = scalar_to_json(t[1].clone(), format)?;
                        vals.insert(k.to_string(), v);
                    }
                    _ => unreachable!(),
                }
            }
            Ok(JsonValue::Object(vals))
        }
        ScalarRef::Bitmap(b) => {
            let rb = deserialize_bitmap(b).expect("failed to deserialize bitmap");
            let data = rb
                .iter()
                .map(|v| JsonValue::Number(serde_json::Number::from(v)))
                .collect::<Vec<_>>();
            Ok(JsonValue::Array(data))
        }
        ScalarRef::Tuple(x) => {
            let mut vals = JsonMap::new();
            for (idx, x) in x.iter().enumerate() {
                vals.insert(format!("{idx}"), scalar_to_json(x.clone(), format)?);
            }
            Ok(JsonValue::Object(vals))
        }
        ScalarRef::Variant(x) => {
            let b = jsonb::from_slice(x)
                .map_err(|e| ErrorCode::BadBytes(format!("Invalid jsonb value, {e}")))?;
            Ok(b.into())
        }
        ScalarRef::Geometry(x) => geo_json_to_json(Ewkb(x).to_json()),
        ScalarRef::Geography(x) => geo_json_to_json(Ewkb(x.0).to_json()),
        ScalarRef::Vector(x) => {
            let vals = match x {
                VectorScalarRef::Int8(x) => x.iter().map(|x| (*x as i64).into()).collect(),
                VectorScalarRef::Float32(x) => x.iter().map(|x| x.0.into()).collect(),
            };
            Ok(JsonValue::Array(vals))
        }
    }
}

impl OutputFormat for JSONOutputFormat {
    fn serialize_block(&mut self, data_block: &DataBlock) -> Result<Vec<u8>> {
        let mut res = if self.first_block {
            self.first_block = false;
            let mut buf = b"{".to_vec();
            buf.extend_from_slice(self.format_schema()?.as_ref());
            buf.extend_from_slice(b",\"data\":[");
            buf
        } else {
            vec![]
        };

        let names = self
            .schema
            .fields()
            .iter()
            .map(|f| f.name().to_string())
            .collect::<Vec<String>>();

        self.rows += data_block.num_rows();
        let n_col = data_block.num_columns();
        for row in 0..data_block.num_rows() {
            if self.first_row {
                self.first_row = false;
            } else {
                res.push(b',');
            }
            res.push(b'{');
            for (c, value) in data_block.columns().iter().enumerate() {
                let scalar = unsafe { value.index_unchecked(row) };
                let value = scalar_to_json(scalar, &self.format_settings)?;

                res.push(b'\"');
                res.extend_from_slice(names[c].as_bytes());
                res.push(b'\"');

                res.push(b':');

                res.extend_from_slice(value.to_string().as_bytes());
                if c != n_col - 1 {
                    res.push(b',');
                }
            }
            res.push(b'}');
        }

        Ok(res)
    }

    fn finalize(&mut self) -> Result<Vec<u8>> {
        let mut buf = b"".to_vec();
        if self.first_row {
            buf.push(b'{');
            buf.extend_from_slice(self.format_schema()?.as_ref());
            buf.extend_from_slice(b",\"data\":[");
        }
        buf.extend_from_slice(format!("],\"rows\":{}", self.rows).as_bytes());
        buf.push(b'}');
        buf.push(b'\n');
        Ok(buf)
    }
}
