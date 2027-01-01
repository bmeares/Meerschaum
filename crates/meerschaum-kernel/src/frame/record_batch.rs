//! Convert frames to and from Arrow record batches with Meerschaum and GeoArrow metadata.

use std::collections::HashMap;
use std::sync::Arc;

use indexmap::IndexMap;
use polars::prelude::*;

use meerschaum_core::dtypes::field_meta as meta;

use super::{Column, ColumnData, ColumnTags, Frame, FrameError, FrameResult, json_to_value};
use crate::decimal::Decimal;
use crate::dtypes::Srid;
use crate::geometry::Geometry;
use crate::value::Value;

impl Frame {
    /// Describe the special (extension) type of each column, used for Arrow metadata.
    pub fn special_kinds(&self) -> IndexMap<String, SpecialKind> {
        let mut out = IndexMap::new();
        for c in &self.columns {
            if let ColumnData::Object(values) = &c.data
                && let Some(kind) =
                    special_kind_of_tags(&c.tags).or_else(|| special_kind_of(values))
            {
                let kind = match kind {
                    SpecialKind::Geometry { .. } => SpecialKind::Geometry { crs: c.crs.clone() },
                    k => k,
                };
                out.insert(c.name.clone(), kind);
            }
        }
        out
    }

    /// Convert to an Arrow `RecordBatch`. Geometry columns become `geoarrow.wkb` (CRS in the
    /// extension metadata as `{"crs": ..., "crs_type": "authority_code"}`, matching v4's
    /// `to_polars`), JSON columns `arrow.json`, UUID columns `arrow.uuid` (`FixedSizeBinary(16)`)
    /// and unbounded numerics `Utf8` tagged with `meerschaum:dtype = numeric`.
    pub fn to_record_batch(&self) -> FrameResult<arrow::record_batch::RecordBatch> {
        use arrow::array::{Array, ArrayRef, FixedSizeBinaryBuilder, StringArray};
        use arrow::datatypes::{DataType as ADataType, Field, Schema};

        let mut df = self.to_polars()?;
        let mut buf = Vec::new();
        IpcWriter::new(&mut buf)
            .with_compat_level(CompatLevel::oldest())
            .finish(&mut df)?;
        let reader = arrow::ipc::reader::FileReader::try_new(std::io::Cursor::new(buf), None)?;
        let schema = reader.schema();
        let batches: Vec<_> = reader.collect::<Result<_, _>>()?;
        let batch = if batches.is_empty() {
            arrow::record_batch::RecordBatch::new_empty(schema.clone())
        } else {
            arrow::compute::concat_batches(&schema, &batches)?
        };
        let kinds = self.special_kinds();
        let mut fields = Vec::new();
        let mut arrays: Vec<ArrayRef> = Vec::new();
        for (i, field) in schema.fields().iter().enumerate() {
            let mut array = batch.column(i).clone();
            let mut metadata: HashMap<String, String> = HashMap::new();
            let mut data_type = field.data_type().clone();
            if let Some(col) = self.column(field.name()) {
                if let Some(db_type) = &col.tags.db_type {
                    metadata.insert(meta::DB_TYPE.into(), db_type.clone());
                }
                if let Some(dtype) = &col.tags.dtype {
                    metadata.insert(meta::DTYPE.into(), dtype.clone());
                }
            }
            if let Some(kind) = kinds.get(field.name()) {
                metadata.insert(meta::DTYPE.into(), kind.mrsm_dtype());
                match kind {
                    SpecialKind::Json => {
                        metadata.insert(meta::EXTENSION_NAME.into(), "arrow.json".into());
                        metadata.insert(meta::EXTENSION_METADATA.into(), String::new());
                    }
                    SpecialKind::Geometry { crs } => {
                        metadata.insert(meta::EXTENSION_NAME.into(), "geoarrow.wkb".into());
                        let ext = match crs.as_ref().and_then(Srid::to_crs) {
                            Some(crs) => {
                                serde_json::json!({"crs": crs, "crs_type": "authority_code"})
                                    .to_string()
                            }
                            None => "{}".to_string(),
                        };
                        metadata.insert(meta::EXTENSION_METADATA.into(), ext);
                    }
                    SpecialKind::Uuid => {
                        let strings = array
                            .as_any()
                            .downcast_ref::<StringArray>()
                            .cloned()
                            .or_else(|| {
                                arrow::compute::cast(&array, &ADataType::Utf8)
                                    .ok()
                                    .and_then(|a| a.as_any().downcast_ref::<StringArray>().cloned())
                            })
                            .ok_or_else(|| {
                                FrameError::Other("uuid column is not a string".into())
                            })?;
                        let mut builder = FixedSizeBinaryBuilder::with_capacity(strings.len(), 16);
                        for ix in 0..strings.len() {
                            if strings.is_null(ix) {
                                builder.append_null();
                            } else {
                                match uuid::Uuid::parse_str(strings.value(ix)) {
                                    Ok(u) => builder.append_value(u.as_bytes())?,
                                    Err(_) => builder.append_null(),
                                }
                            }
                        }
                        array = Arc::new(builder.finish());
                        data_type = ADataType::FixedSizeBinary(16);
                        metadata.insert(meta::EXTENSION_NAME.into(), "arrow.uuid".into());
                        metadata.insert(meta::EXTENSION_METADATA.into(), String::new());
                    }
                    SpecialKind::Numeric => {}
                }
            }
            fields.push(Field::new(field.name(), data_type, true).with_metadata(metadata));
            arrays.push(array);
        }
        let schema = Arc::new(Schema::new(fields));
        Ok(arrow::record_batch::RecordBatch::try_new_with_options(
            schema,
            arrays,
            &arrow::record_batch::RecordBatchOptions::new().with_row_count(Some(self.height)),
        )?)
    }

    /// Build from an Arrow `RecordBatch`, restoring object columns from extension metadata
    /// (`geoarrow.wkb`, `arrow.json`, `arrow.uuid`) and the Meerschaum field tags
    /// ([`meerschaum_core::dtypes::field_meta`]) that SQL query results carry:
    ///
    /// - `meerschaum:dtype = json` (UTF-8 text) becomes an object column of parsed JSON;
    /// - `numeric` (UTF-8 text or `Decimal128`) becomes an object column of decimals;
    /// - `uuid` (`FixedSizeBinary(16)` or text) becomes an object column of UUIDs;
    /// - `geometry` (WKB, or EWKB / MySQL-internal per `meerschaum:encoding`) becomes an object
    ///   column of geometries, with the CRS from the extension metadata, the SRIDs or the
    ///   database type;
    /// - `bytes` and every other column stay native.
    ///
    /// Every column keeps its `meerschaum:dtype` / `meerschaum:db_type` tags ([`ColumnTags`]).
    pub fn from_record_batch(batch: &arrow::record_batch::RecordBatch) -> FrameResult<Frame> {
        Self::from_record_batches(std::slice::from_ref(batch))
    }

    /// [`Frame::from_record_batch`] over batches sharing one schema (a query result stream).
    pub fn from_record_batches(batches: &[arrow::record_batch::RecordBatch]) -> FrameResult<Frame> {
        use arrow::array::{
            Array, BinaryArray, Decimal128Array, FixedSizeBinaryArray, LargeBinaryArray,
            LargeStringArray, StringArray,
        };
        use arrow::datatypes::{Field, Schema};

        let Some(first) = batches.first() else {
            return Ok(Frame::empty());
        };
        let batch = if batches.len() == 1 {
            first.clone()
        } else {
            arrow::compute::concat_batches(&first.schema(), batches)?
        };

        // kind, extension metadata, encoding
        let mut special: IndexMap<String, (String, Option<String>, Option<String>)> =
            IndexMap::new();
        let mut tags: IndexMap<String, ColumnTags> = IndexMap::new();
        let mut plain_fields = Vec::new();
        let mut plain_arrays = Vec::new();
        for (i, field) in batch.schema().fields().iter().enumerate() {
            let md = field.metadata();
            let ext = md.get(meta::EXTENSION_NAME).cloned();
            let dtype_tag = md.get(meta::DTYPE).cloned();
            let col_tags = ColumnTags {
                dtype: dtype_tag.clone(),
                db_type: md.get(meta::DB_TYPE).cloned(),
            };
            let tag_base = dtype_tag
                .as_deref()
                .map(|d| meerschaum_core::dtypes::resolve_alias(d.split('[').next().unwrap_or(d)));
            let kind = match (ext.as_deref(), tag_base) {
                (Some("geoarrow.wkb"), _) => Some("geometry"),
                (Some("arrow.json"), _) => Some("json"),
                (Some("arrow.uuid"), _) => Some("uuid"),
                (_, Some("geometry" | "geography")) => Some("geometry"),
                (_, Some(d @ ("json" | "uuid" | "numeric"))) => Some(d),
                _ => None,
            };
            if let Some(kind) = kind {
                special.insert(
                    field.name().clone(),
                    (
                        kind.to_string(),
                        md.get(meta::EXTENSION_METADATA).cloned(),
                        md.get(meta::ENCODING).cloned(),
                    ),
                );
            }
            if !col_tags.is_empty() {
                tags.insert(field.name().clone(), col_tags);
            }
            plain_fields.push(Field::new(field.name(), field.data_type().clone(), true));
            plain_arrays.push(batch.column(i).clone());
        }
        let plain = arrow::record_batch::RecordBatch::try_new_with_options(
            Arc::new(Schema::new(plain_fields)),
            plain_arrays,
            &arrow::record_batch::RecordBatchOptions::new().with_row_count(Some(batch.num_rows())),
        )?;
        // Object columns are rebuilt from Arrow directly; the rest go through Polars IPC.
        let mut columns = Vec::new();
        let schema = plain.schema();
        let native_ixs: Vec<usize> = (0..schema.fields().len())
            .filter(|i| !special.contains_key(schema.field(*i).name()))
            .collect();
        let native_df = if native_ixs.is_empty() {
            None
        } else {
            let projected = plain.project(&native_ixs)?;
            let mut buf = Vec::new();
            {
                let mut writer =
                    arrow::ipc::writer::FileWriter::try_new(&mut buf, &projected.schema())?;
                writer.write(&projected)?;
                writer.finish()?;
            }
            Some(IpcReader::new(std::io::Cursor::new(buf)).finish()?)
        };
        for (i, field) in schema.fields().iter().enumerate() {
            let name = field.name();
            let col_tags = tags.get(name).cloned().unwrap_or_default();
            if let Some((kind, ext_md, encoding)) = special.get(name) {
                let array = plain.column(i);
                let n = array.len();
                let mut values = Vec::with_capacity(n);
                let get_bytes = |ix: usize| -> Option<Vec<u8>> {
                    if let Some(a) = array.as_any().downcast_ref::<BinaryArray>() {
                        return (!a.is_null(ix)).then(|| a.value(ix).to_vec());
                    }
                    if let Some(a) = array.as_any().downcast_ref::<LargeBinaryArray>() {
                        return (!a.is_null(ix)).then(|| a.value(ix).to_vec());
                    }
                    if let Some(a) = array.as_any().downcast_ref::<FixedSizeBinaryArray>() {
                        return (!a.is_null(ix)).then(|| a.value(ix).to_vec());
                    }
                    None
                };
                let get_str = |ix: usize| -> Option<String> {
                    if let Some(a) = array.as_any().downcast_ref::<StringArray>() {
                        return (!a.is_null(ix)).then(|| a.value(ix).to_string());
                    }
                    if let Some(a) = array.as_any().downcast_ref::<LargeStringArray>() {
                        return (!a.is_null(ix)).then(|| a.value(ix).to_string());
                    }
                    if let Some(a) = array.as_any().downcast_ref::<Decimal128Array>() {
                        return (!a.is_null(ix)).then(|| a.value_as_string(ix));
                    }
                    None
                };
                let mut srid_seen: Option<i32> = None;
                for ix in 0..n {
                    let v = match kind.as_str() {
                        "geometry" => get_bytes(ix)
                            .and_then(|b| decode_geometry(&b, encoding.as_deref()))
                            .map(|g| {
                                if srid_seen.is_none() {
                                    srid_seen = g.srid.filter(|s| *s != 0);
                                }
                                Value::Geometry(g)
                            })
                            .unwrap_or(Value::Null),
                        "json" => get_str(ix)
                            .and_then(|s| serde_json::from_str::<serde_json::Value>(&s).ok())
                            .map(json_to_value)
                            .unwrap_or(Value::Null),
                        "uuid" => get_bytes(ix)
                            .and_then(|b| uuid::Uuid::from_slice(&b).ok())
                            .or_else(|| get_str(ix).and_then(|s| uuid::Uuid::parse_str(&s).ok()))
                            .map(Value::Uuid)
                            .unwrap_or(Value::Null),
                        _ => get_str(ix)
                            .and_then(|s| Decimal::parse(&s).ok())
                            .map(Value::Decimal)
                            .unwrap_or(Value::Null),
                    };
                    values.push(v);
                }
                let mut crs = None;
                if kind == "geometry" {
                    crs = ext_md
                        .as_deref()
                        .and_then(|md| serde_json::from_str::<serde_json::Value>(md).ok())
                        .and_then(|j| j.get("crs").and_then(|c| c.as_str().map(str::to_string)))
                        .map(
                            |c| match c.strip_prefix("EPSG:").and_then(|s| s.parse().ok()) {
                                Some(i) => Srid::Code(i),
                                None => Srid::Authority(c),
                            },
                        )
                        .or_else(|| srid_seen.map(|s| Srid::Code(i64::from(s))))
                        .or_else(|| {
                            let dtype = col_tags.mrsm_dtype()?;
                            meerschaum_core::dtypes::GeometrySpec::parse(&dtype)
                                .ok()
                                .flatten()
                                .map(|spec| spec.srid)
                                .filter(Srid::truthy)
                        });
                }
                let mut col = Column::object(name.clone(), values);
                col.crs = crs;
                col.tags = col_tags;
                columns.push(col);
            } else if let Some(df) = &native_df {
                let s = df.column(name)?.as_materialized_series().clone();
                let mut col = Column::native(s);
                col.tags = col_tags;
                columns.push(col);
            }
        }
        let mut frame = Frame::new(columns)?;
        frame.height = batch.num_rows();
        Ok(frame)
    }
}

/// Decode geometry bytes per `meerschaum:encoding`: WKB / EWKB (the default and `ewkb`) or
/// MySQL's internal format (`mysql`: a little-endian SRID followed by WKB).
fn decode_geometry(bytes: &[u8], encoding: Option<&str>) -> Option<Geometry> {
    match encoding {
        Some("mysql") => {
            let (srid, wkb) = bytes.split_at_checked(4)?;
            let mut g = Geometry::from_wkb(wkb).ok()?;
            let srid = i32::from_le_bytes(srid.try_into().ok()?);
            g.srid = (srid != 0).then_some(srid);
            Some(g)
        }
        _ => Geometry::from_wkb(bytes).ok(),
    }
}

/// The special (non-native) Meerschaum type of an object column.
#[derive(Clone, Debug, PartialEq)]
pub enum SpecialKind {
    Json,
    Uuid,
    Numeric,
    Geometry { crs: Option<Srid> },
}

impl SpecialKind {
    pub fn mrsm_dtype(&self) -> String {
        match self {
            SpecialKind::Json => "json".into(),
            SpecialKind::Uuid => "uuid".into(),
            SpecialKind::Numeric => "numeric".into(),
            SpecialKind::Geometry { crs } => match crs.as_ref().filter(|c| c.truthy()) {
                Some(c) => format!("geometry[{c}]"),
                None => "geometry".into(),
            },
        }
    }
}

/// The special kind an explicit `meerschaum:dtype` tag declares.
fn special_kind_of_tags(tags: &ColumnTags) -> Option<SpecialKind> {
    if tags.declares("json")? {
        Some(SpecialKind::Json)
    } else if tags.declares("uuid")? {
        Some(SpecialKind::Uuid)
    } else if tags.declares("numeric")? {
        Some(SpecialKind::Numeric)
    } else if tags.declares("geometry")? {
        Some(SpecialKind::Geometry { crs: None })
    } else {
        None
    }
}

fn special_kind_of(values: &[Value]) -> Option<SpecialKind> {
    let first = values.iter().find(|v| !v.is_na())?;
    match first {
        Value::Json(_) => Some(SpecialKind::Json),
        Value::Uuid(_) => Some(SpecialKind::Uuid),
        Value::Decimal(_) => Some(SpecialKind::Numeric),
        Value::Geometry(_) => Some(SpecialKind::Geometry { crs: None }),
        _ => None,
    }
}
