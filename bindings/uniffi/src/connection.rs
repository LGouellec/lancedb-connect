use std::sync::Arc;

use arrow_array::RecordBatch;

use crate::convert::schema_to_arrow;
use crate::embedding::{EmbeddingColumn, EmbeddingRegistry};
use crate::error::Error;
use crate::table::Table;
use crate::types::{OpenTableOptions, SchemaField};
use crate::validation::validate_table_name;

/// A connection to a LanceDB database.
///
/// Created with [`crate::connect`] or [`crate::connect_with_options`].
#[derive(uniffi::Object)]
pub struct Connection {
    inner: lancedb::Connection,
    registry: Arc<dyn lancedb::embeddings::EmbeddingRegistry>,
}

impl Connection {
    pub(crate) fn new(
        inner: lancedb::Connection,
        registry: Arc<dyn lancedb::embeddings::EmbeddingRegistry>,
    ) -> Self {
        Self { inner, registry }
    }
}

#[uniffi::export]
impl Connection {
    /// Returns the URI this connection was opened with.
    pub fn uri(&self) -> String {
        self.inner.uri().to_string()
    }

    /// Returns this connection's embedding registry, shared with every table it opens or
    /// creates. Register an [`crate::EmbeddingFunction`] with it before creating a table with
    /// [`Connection::create_table_with_embeddings`] or
    /// [`Connection::create_empty_table_with_embeddings`].
    pub fn embedding_registry(&self) -> Arc<EmbeddingRegistry> {
        Arc::new(EmbeddingRegistry::from_inner(self.registry.clone()))
    }
}

#[uniffi::export(async_runtime = "tokio")]
impl Connection {
    /// Lists the names of every table in the database.
    pub async fn table_names(&self) -> Result<Vec<String>, Error> {
        self.inner.table_names().execute().await.map_err(Into::into)
    }

    /// Opens an existing table.
    pub async fn open_table(&self, name: String) -> Result<Arc<Table>, Error> {
        validate_table_name(&name)?;
        let table = self.inner.open_table(&name).execute().await?;
        Ok(Arc::new(Table::new(table)))
    }

    /// Opens an existing table using custom open options.
    pub async fn open_table_with_options(
        &self,
        name: String,
        options: OpenTableOptions,
    ) -> Result<Arc<Table>, Error> {
        validate_table_name(&name)?;
        let mut builder = self.inner.open_table(&name);
        if let Some(index_cache_size) = options.index_cache_size {
            builder = builder.index_cache_size(index_cache_size);
        }
        let table = builder.execute().await?;
        Ok(Arc::new(Table::new(table)))
    }

    /// Creates a new table with `schema`, populated with `rows_json`.
    ///
    /// Each entry of `rows_json` is one row, encoded as a JSON object whose
    /// keys match `schema`'s column names. Pass an empty vec to create the
    /// table with no rows (equivalent to [`Connection::create_empty_table`]).
    pub async fn create_table(
        &self,
        name: String,
        schema: Vec<SchemaField>,
        rows_json: Vec<String>,
    ) -> Result<Arc<Table>, Error> {
        validate_table_name(&name)?;
        let arrow_schema = schema_to_arrow(&schema)?;
        let batch = if rows_json.is_empty() {
            RecordBatch::new_empty(arrow_schema)
        } else {
            crate::convert::rows_to_record_batch(arrow_schema, &rows_json)?
        };
        let table = self.inner.create_table(&name, batch).execute().await?;
        Ok(Arc::new(Table::new(table)))
    }

    /// Creates a new, empty table with `schema`.
    pub async fn create_empty_table(
        &self,
        name: String,
        schema: Vec<SchemaField>,
    ) -> Result<Arc<Table>, Error> {
        validate_table_name(&name)?;
        let arrow_schema = schema_to_arrow(&schema)?;
        let table = self
            .inner
            .create_empty_table(&name, arrow_schema)
            .execute()
            .await?;
        Ok(Arc::new(Table::new(table)))
    }

    /// Creates a new table with `schema`, populated with `rows_json`, computing one or more
    /// embedding columns from source columns as the data is written.
    ///
    /// Each entry of `embeddings` names a source column in `schema` and an embedding function
    /// previously registered with [`Connection::embedding_registry`] (by name); the computed
    /// vector is stored in the named destination column, which must **not** itself appear in
    /// `schema` -- it is derived. Subsequent [`Table::add`][crate::Table::add] calls on the
    /// returned table recompute this column automatically from the same source column.
    pub async fn create_table_with_embeddings(
        &self,
        name: String,
        schema: Vec<SchemaField>,
        rows_json: Vec<String>,
        embeddings: Vec<EmbeddingColumn>,
    ) -> Result<Arc<Table>, Error> {
        validate_table_name(&name)?;
        let arrow_schema = schema_to_arrow(&schema)?;
        let batch = if rows_json.is_empty() {
            RecordBatch::new_empty(arrow_schema)
        } else {
            crate::convert::rows_to_record_batch(arrow_schema, &rows_json)?
        };
        let mut builder = self.inner.create_table(&name, batch);
        for embedding in embeddings {
            builder = builder.add_embedding(embedding.into())?;
        }
        let table = builder.execute().await?;
        Ok(Arc::new(Table::new(table)))
    }

    /// Creates a new, empty table with `schema`, with one or more embedding columns
    /// computed from source columns as data is later added. See
    /// [`Connection::create_table_with_embeddings`] for how `embeddings` is interpreted.
    pub async fn create_empty_table_with_embeddings(
        &self,
        name: String,
        schema: Vec<SchemaField>,
        embeddings: Vec<EmbeddingColumn>,
    ) -> Result<Arc<Table>, Error> {
        validate_table_name(&name)?;
        let arrow_schema = schema_to_arrow(&schema)?;
        let mut builder = self.inner.create_empty_table(&name, arrow_schema);
        for embedding in embeddings {
            builder = builder.add_embedding(embedding.into())?;
        }
        let table = builder.execute().await?;
        Ok(Arc::new(Table::new(table)))
    }

    /// Renames a table.
    pub async fn rename_table(&self, old_name: String, new_name: String) -> Result<(), Error> {
        validate_table_name(&old_name)?;
        validate_table_name(&new_name)?;
        self.inner
            .rename_table(&old_name, &new_name, &[], &[])
            .await
            .map_err(Into::into)
    }

    /// Drops a table.
    pub async fn drop_table(&self, name: String) -> Result<(), Error> {
        validate_table_name(&name)?;
        self.inner.drop_table(&name, &[]).await.map_err(Into::into)
    }

    /// Drops every table in the database.
    pub async fn drop_all_tables(&self) -> Result<(), Error> {
        self.inner.drop_all_tables(&[]).await.map_err(Into::into)
    }
}
