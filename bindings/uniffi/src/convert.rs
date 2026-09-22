//! Conversions between the FFI-safe [`crate::types`] shapes and Arrow.
//!
//! UniFFI cannot represent Arrow's `RecordBatch`/`Schema` types directly, so
//! rows cross the boundary as newline-free JSON object strings (one per
//! row) and schemas as [`crate::types::SchemaField`] lists. This keeps the
//! generated bindings usable from every target language without requiring
//! an Arrow library on the other side.

use std::sync::Arc;

use arrow_array::RecordBatch;
use arrow_schema::{DataType as ArrowDataType, Field, Schema, SchemaRef};

use crate::error::{Error, LanceDbBindingError};
use crate::types::{DataType, SchemaField};

pub(crate) fn schema_to_arrow(fields: &[SchemaField]) -> Result<SchemaRef, Error> {
    let arrow_fields: Vec<Field> = fields.iter().map(field_to_arrow).collect();
    Ok(Arc::new(Schema::new(arrow_fields)))
}

fn field_to_arrow(field: &SchemaField) -> Field {
    let data_type = match &field.data_type {
        DataType::Boolean => ArrowDataType::Boolean,
        DataType::Int32 => ArrowDataType::Int32,
        DataType::Int64 => ArrowDataType::Int64,
        DataType::Float32 => ArrowDataType::Float32,
        DataType::Float64 => ArrowDataType::Float64,
        DataType::Utf8 => ArrowDataType::Utf8,
        DataType::Vector { dimension } => ArrowDataType::FixedSizeList(
            Arc::new(Field::new("item", ArrowDataType::Float32, true)),
            *dimension as i32,
        ),
    };
    Field::new(&field.name, data_type, field.nullable)
}

pub(crate) fn arrow_to_schema(schema: &Schema) -> Result<Vec<SchemaField>, Error> {
    schema
        .fields()
        .iter()
        .map(|field| {
            let data_type = arrow_to_data_type(field.data_type())?;
            Ok(SchemaField {
                name: field.name().clone(),
                data_type,
                nullable: field.is_nullable(),
            })
        })
        .collect()
}

fn arrow_to_data_type(data_type: &ArrowDataType) -> Result<DataType, Error> {
    match data_type {
        ArrowDataType::Boolean => Ok(DataType::Boolean),
        ArrowDataType::Int32 => Ok(DataType::Int32),
        ArrowDataType::Int64 => Ok(DataType::Int64),
        ArrowDataType::Float32 => Ok(DataType::Float32),
        ArrowDataType::Float64 => Ok(DataType::Float64),
        ArrowDataType::Utf8 => Ok(DataType::Utf8),
        ArrowDataType::FixedSizeList(inner, dimension)
            if matches!(inner.data_type(), ArrowDataType::Float32) =>
        {
            Ok(DataType::Vector {
                dimension: (*dimension).max(0) as u32,
            })
        }
        other => Err(LanceDbBindingError::UnsupportedColumnType {
            type_name: format!("{other:?}"),
        }
        .into()),
    }
}

/// Decodes JSON object rows into a single [`RecordBatch`] matching `schema`.
pub(crate) fn rows_to_record_batch(
    schema: SchemaRef,
    rows_json: &[String],
) -> Result<RecordBatch, Error> {
    let mut decoder = arrow_json::ReaderBuilder::new(schema.clone())
        .build_decoder()
        .map_err(Error::from)?;
    for (index, row) in rows_json.iter().enumerate() {
        decoder
            .decode(row.as_bytes())
            .map_err(|source| LanceDbBindingError::InvalidRowJson {
                index,
                message: source.to_string(),
            })?;
    }
    decoder
        .flush()
        .map_err(Error::from)?
        .ok_or_else(|| Error::Invalid {
            message: "no rows were decoded from the provided JSON".to_string(),
        })
}

/// Drains a LanceDB result stream, encoding every row as JSON.
pub(crate) async fn collect_json_rows(
    stream: lancedb::arrow::SendableRecordBatchStream,
) -> Result<Vec<String>, Error> {
    use futures::TryStreamExt;

    let batches: Vec<RecordBatch> = stream.try_collect().await.map_err(Error::from)?;
    let mut rows = Vec::new();
    for batch in &batches {
        rows.extend(record_batch_to_json_rows(batch)?);
    }
    Ok(rows)
}

/// Encodes a [`RecordBatch`] as one JSON object string per row.
pub(crate) fn record_batch_to_json_rows(batch: &RecordBatch) -> Result<Vec<String>, Error> {
    if batch.num_rows() == 0 {
        return Ok(Vec::new());
    }
    let buf = Vec::new();
    let mut writer = arrow_json::LineDelimitedWriter::new(buf);
    writer.write_batches(&[batch]).map_err(Error::from)?;
    writer.finish().map_err(Error::from)?;
    let buf = writer.into_inner();
    let text = String::from_utf8(buf).map_err(|source| Error::Internal {
        message: source.to_string(),
    })?;
    Ok(text.lines().map(str::to_string).collect())
}
