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
    let arrow_fields = fields
        .iter()
        .map(field_to_arrow)
        .collect::<Result<Vec<Field>, Error>>()?;
    Ok(Arc::new(Schema::new(arrow_fields)))
}

fn field_to_arrow(field: &SchemaField) -> Result<Field, Error> {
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
        DataType::Other { arrow_type } => {
            return Err(LanceDbBindingError::UnsupportedColumnType {
                type_name: arrow_type.clone(),
            }
            .into())
        }
    };
    Ok(Field::new(&field.name, data_type, field.nullable))
}

pub(crate) fn arrow_to_schema(schema: &Schema) -> Result<Vec<SchemaField>, Error> {
    schema
        .fields()
        .iter()
        .map(|field| {
            let data_type = arrow_to_data_type(field.data_type());
            Ok(SchemaField {
                name: field.name().clone(),
                data_type,
                nullable: field.is_nullable(),
            })
        })
        .collect()
}

/// Maps an Arrow type to its binding [`DataType`]; types the bindings do not
/// model become [`DataType::Other`] rather than an error, so tables carrying
/// such columns (e.g. a struct added by a feature-engineering job) can still
/// be inspected and written to.
fn arrow_to_data_type(data_type: &ArrowDataType) -> DataType {
    match data_type {
        ArrowDataType::Boolean => DataType::Boolean,
        ArrowDataType::Int32 => DataType::Int32,
        ArrowDataType::Int64 => DataType::Int64,
        ArrowDataType::Float32 => DataType::Float32,
        ArrowDataType::Float64 => DataType::Float64,
        ArrowDataType::Utf8 => DataType::Utf8,
        ArrowDataType::FixedSizeList(inner, dimension)
            if matches!(inner.data_type(), ArrowDataType::Float32) =>
        {
            DataType::Vector {
                dimension: (*dimension).max(0) as u32,
            }
        }
        other => DataType::Other {
            arrow_type: format!("{other:?}"),
        },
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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn unmodelled_arrow_types_are_reported_as_other() {
        let sentiment = ArrowDataType::Struct(
            vec![
                Field::new("label", ArrowDataType::Utf8, true),
                Field::new("score", ArrowDataType::Float32, true),
            ]
            .into(),
        );
        let schema = Schema::new(vec![
            Field::new("id", ArrowDataType::Int64, false),
            Field::new("sentiment", sentiment, true),
            Field::new(
                "embedding",
                ArrowDataType::FixedSizeList(
                    Arc::new(Field::new("item", ArrowDataType::Float32, true)),
                    3072,
                ),
                true,
            ),
        ]);

        let fields = arrow_to_schema(&schema).expect("schema with a struct column converts");
        assert_eq!(fields[0].data_type, DataType::Int64);
        assert!(
            matches!(&fields[1].data_type, DataType::Other { arrow_type } if arrow_type.starts_with("Struct"))
        );
        assert_eq!(fields[2].data_type, DataType::Vector { dimension: 3072 });
    }

    #[test]
    fn other_cannot_be_turned_back_into_arrow() {
        let field = SchemaField {
            name: "sentiment".to_string(),
            data_type: DataType::Other {
                arrow_type: "Struct(...)".to_string(),
            },
            nullable: true,
        };
        assert!(schema_to_arrow(&[field]).is_err());
    }
}
