use crate::error::LanceDbBindingError;

/// Rejects an empty table name before it reaches `lancedb`.
pub(crate) fn validate_table_name(name: &str) -> Result<(), LanceDbBindingError> {
    if name.trim().is_empty() {
        return Err(LanceDbBindingError::EmptyTableName);
    }
    Ok(())
}

/// Rejects an empty index/projection column list.
pub(crate) fn validate_columns(columns: &[String]) -> Result<(), LanceDbBindingError> {
    if columns.is_empty() {
        return Err(LanceDbBindingError::EmptyColumnList);
    }
    Ok(())
}

/// Rejects an empty query vector.
pub(crate) fn validate_vector(vector: &[f32]) -> Result<(), LanceDbBindingError> {
    if vector.is_empty() {
        return Err(LanceDbBindingError::EmptyVector);
    }
    Ok(())
}

/// Rejects an empty batch of rows to insert.
pub(crate) fn validate_rows(rows: &[String]) -> Result<(), LanceDbBindingError> {
    if rows.is_empty() {
        return Err(LanceDbBindingError::EmptyRows);
    }
    Ok(())
}
