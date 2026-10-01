use std::sync::Arc;

use arrow_schema::{Schema as ArrowSchema, SchemaRef};
use lancedb::index::scalar::FullTextSearchQuery;
use lancedb::query::{ExecutableQuery, QueryBase, Select};
use lancedb::table::{ColumnKind, TableDefinition};

use crate::convert::{
    arrow_to_schema, collect_json_rows, record_batch_to_json_rows, rows_to_record_batch,
};
use crate::embedding::EmbeddingRegistry;
use crate::error::{Error, LanceDbBindingError};
use crate::index::Index;
use crate::reranker::without_hybrid_internal_columns;
use crate::types::{
    AddOptions, AddResult, ColumnUpdate, CreateIndexOptions, DeleteResult, FullTextSearchOptions,
    HybridQueryOptions, IndexInfo, QueryOptions, SchemaField, UpdateOptions, UpdateResult,
    VectorQueryOptions,
};
use crate::validation::{validate_columns, validate_rows, validate_vector};

/// Returns `schema` (as returned by `lancedb::Table::schema`, which includes any embedding
/// columns) with those embedding columns dropped.
///
/// `Table::add`'s JSON rows describe only the physical, user-supplied columns -- LanceDB
/// computes embedding columns itself from their source column once the batch reaches
/// `lancedb::Table::add` (see `crate::embedding`), so a row never carries a value for them.
fn physical_schema(schema: SchemaRef) -> lancedb::Result<SchemaRef> {
    let table_def = TableDefinition::try_from_rich_schema(schema)?;
    if table_def
        .column_definitions
        .iter()
        .all(|def| matches!(def.kind, ColumnKind::Physical))
    {
        return Ok(table_def.schema);
    }
    let physical_fields = table_def
        .schema
        .fields()
        .iter()
        .zip(table_def.column_definitions.iter())
        .filter(|(_, def)| matches!(def.kind, ColumnKind::Physical))
        .map(|(field, _)| field.clone())
        .collect::<Vec<_>>();
    Ok(Arc::new(ArrowSchema::new(physical_fields)))
}

/// Builds a full-text query for `query`, restricted to `columns` when given.
fn fts_query(query: String, columns: Option<Vec<String>>) -> Result<FullTextSearchQuery, Error> {
    if query.trim().is_empty() {
        return Err(LanceDbBindingError::EmptyFtsQuery.into());
    }
    let fts = FullTextSearchQuery::new(query);
    match columns {
        Some(columns) => {
            validate_columns(&columns)?;
            fts.with_columns(&columns).map_err(|e| Error::Invalid {
                message: e.to_string(),
            })
        }
        None => Ok(fts),
    }
}

/// A handle to a LanceDB table.
///
/// Created with [`crate::Connection::open_table`],
/// [`crate::Connection::create_table`], or
/// [`crate::Connection::create_empty_table`].
#[derive(uniffi::Object)]
pub struct Table {
    inner: lancedb::Table,
}

impl Table {
    pub(crate) fn new(inner: lancedb::Table) -> Self {
        Self { inner }
    }
}

#[uniffi::export]
impl Table {
    /// Returns the table's name.
    pub fn name(&self) -> String {
        self.inner.name().to_string()
    }

    /// Returns this table's embedding registry, shared with the connection that opened or
    /// created it. Register an [`crate::EmbeddingFunction`] with it (under the name an
    /// existing embedding column on this table was defined with) before calling
    /// [`Table::add`] on a table that was created with
    /// [`crate::Connection::create_table_with_embeddings`] elsewhere -- e.g. from a different
    /// connection or process, whose registry starts out empty.
    pub fn embedding_registry(&self) -> Arc<EmbeddingRegistry> {
        Arc::new(EmbeddingRegistry::from_inner(
            self.inner.embedding_registry().clone(),
        ))
    }
}

#[uniffi::export(async_runtime = "tokio")]
impl Table {
    /// Returns the table's schema.
    pub async fn schema(&self) -> Result<Vec<SchemaField>, Error> {
        let schema = self.inner.schema().await?;
        arrow_to_schema(&schema)
    }

    /// Counts every row in the table.
    pub async fn count_rows(&self) -> Result<u64, Error> {
        Ok(self.inner.count_rows(None).await? as u64)
    }

    /// Counts rows matching a SQL filter.
    pub async fn count_rows_with_filter(&self, filter: String) -> Result<u64, Error> {
        Ok(self.inner.count_rows(Some(filter)).await? as u64)
    }

    /// Appends rows to the table.
    ///
    /// Each entry of `rows_json` is one row, encoded as a JSON object whose
    /// keys match the table's column names.
    pub async fn add(&self, rows_json: Vec<String>) -> Result<AddResult, Error> {
        validate_rows(&rows_json)?;
        let schema = physical_schema(self.inner.schema().await?)?;
        let batch = rows_to_record_batch(schema, &rows_json)?;
        let result = self.inner.add(batch).execute().await?;
        Ok(result.into())
    }

    /// Adds rows to the table using custom options (e.g. overwrite instead
    /// of append).
    pub async fn add_with_options(
        &self,
        rows_json: Vec<String>,
        options: AddOptions,
    ) -> Result<AddResult, Error> {
        validate_rows(&rows_json)?;
        let schema = physical_schema(self.inner.schema().await?)?;
        let batch = rows_to_record_batch(schema, &rows_json)?;
        let result = self
            .inner
            .add(batch)
            .mode(options.mode.into())
            .execute()
            .await?;
        Ok(result.into())
    }

    /// Deletes rows matching a SQL predicate.
    pub async fn delete(&self, predicate: String) -> Result<DeleteResult, Error> {
        let result = self.inner.delete(&predicate).await?;
        Ok(result.into())
    }

    /// Updates every row, setting each listed column to its expression.
    pub async fn update(&self, columns: Vec<ColumnUpdate>) -> Result<UpdateResult, Error> {
        if columns.is_empty() {
            return Err(LanceDbBindingError::EmptyColumnList.into());
        }
        let mut builder = self.inner.update();
        for column in columns {
            builder = builder.column(column.column, column.expression);
        }
        let result = builder.execute().await?;
        Ok(result.into())
    }

    /// Updates rows matching a filter, setting each listed column to its
    /// expression.
    pub async fn update_with_options(
        &self,
        columns: Vec<ColumnUpdate>,
        options: UpdateOptions,
    ) -> Result<UpdateResult, Error> {
        if columns.is_empty() {
            return Err(LanceDbBindingError::EmptyColumnList.into());
        }
        let mut builder = self.inner.update();
        for column in columns {
            builder = builder.column(column.column, column.expression);
        }
        if let Some(filter) = options.filter {
            builder = builder.only_if(filter);
        }
        let result = builder.execute().await?;
        Ok(result.into())
    }

    /// Creates an index on `columns`.
    pub async fn create_index(&self, columns: Vec<String>, index: Index) -> Result<(), Error> {
        validate_columns(&columns)?;
        let column_refs: Vec<&str> = columns.iter().map(String::as_str).collect();
        self.inner
            .create_index(&column_refs, index.into_core())
            .execute()
            .await?;
        Ok(())
    }

    /// Creates an index on `columns` using custom options (name, replace,
    /// train).
    pub async fn create_index_with_options(
        &self,
        columns: Vec<String>,
        index: Index,
        options: CreateIndexOptions,
    ) -> Result<(), Error> {
        validate_columns(&columns)?;
        let column_refs: Vec<&str> = columns.iter().map(String::as_str).collect();
        let mut builder = self
            .inner
            .create_index(&column_refs, index.into_core())
            .replace(options.replace)
            .train(options.train);
        if let Some(name) = options.name {
            builder = builder.name(name);
        }
        builder.execute().await?;
        Ok(())
    }

    /// Drops an index by name.
    pub async fn drop_index(&self, name: String) -> Result<(), Error> {
        self.inner.drop_index(&name).await.map_err(Into::into)
    }

    /// Lists every index currently configured on the table.
    pub async fn list_indices(&self) -> Result<Vec<IndexInfo>, Error> {
        let indices = self.inner.list_indices().await?;
        Ok(indices
            .into_iter()
            .map(|config| IndexInfo {
                name: config.name,
                columns: config.columns,
                index_type: config.index_type.to_string(),
            })
            .collect())
    }

    /// Runs a plain (non-vector) query over the table, returning every
    /// matching row.
    pub async fn query(&self) -> Result<Vec<String>, Error> {
        let stream = self.inner.query().execute().await?;
        collect_json_rows(stream).await
    }

    /// Runs a plain (non-vector) query with a filter, projection, and/or
    /// row limit.
    pub async fn query_with_options(&self, options: QueryOptions) -> Result<Vec<String>, Error> {
        let mut query = self.inner.query();
        if let Some(filter) = options.filter {
            query = query.only_if(filter);
        }
        if let Some(columns) = options.select_columns {
            validate_columns(&columns)?;
            query = query.select(Select::columns(&columns));
        }
        if let Some(limit) = options.limit {
            query = query.limit(limit as usize);
        }
        let stream = query.execute().await?;
        collect_json_rows(stream).await
    }

    /// Runs a nearest-neighbor vector search against `vector`, using
    /// LanceDB's defaults (top 10 by L2 distance).
    pub async fn vector_search(&self, vector: Vec<f32>) -> Result<Vec<String>, Error> {
        validate_vector(&vector)?;
        let query = self.inner.vector_search(vector)?;
        let stream = query.execute().await?;
        collect_json_rows(stream).await
    }

    /// Runs a nearest-neighbor vector search against `vector` with custom
    /// options (filter, projection, limit, probing, distance metric, ...).
    pub async fn vector_search_with_options(
        &self,
        vector: Vec<f32>,
        options: VectorQueryOptions,
    ) -> Result<Vec<String>, Error> {
        validate_vector(&vector)?;
        let mut query = self.inner.vector_search(vector)?;
        if let Some(column) = options.column {
            query = query.column(&column);
        }
        if let Some(nprobes) = options.nprobes {
            query = query.nprobes(nprobes as usize);
        }
        if let Some(refine_factor) = options.refine_factor {
            query = query.refine_factor(refine_factor);
        }
        if let Some(distance_type) = options.distance_type {
            query = query.distance_type(distance_type.into());
        }
        if let Some(filter) = options.filter {
            query = query.only_if(filter);
        }
        if let Some(columns) = options.select_columns {
            validate_columns(&columns)?;
            query = query.select(Select::columns(&columns));
        }
        if let Some(limit) = options.limit {
            query = query.limit(limit as usize);
        }
        let stream = query.execute().await?;
        collect_json_rows(stream).await
    }

    /// Runs a BM25 full-text search for `query` over every column with an FTS index (see
    /// [`crate::Index::Fts`]), returning the top 10 matches. Each row carries a `_score`
    /// column.
    pub async fn full_text_search(&self, query: String) -> Result<Vec<String>, Error> {
        self.full_text_search_with_options(query, FullTextSearchOptions::default())
            .await
    }

    /// Runs a BM25 full-text search for `query` with custom options (searched columns, filter,
    /// projection, limit).
    pub async fn full_text_search_with_options(
        &self,
        query: String,
        options: FullTextSearchOptions,
    ) -> Result<Vec<String>, Error> {
        let mut builder = self
            .inner
            .query()
            .full_text_search(fts_query(query, options.columns)?);
        if let Some(filter) = options.filter {
            builder = builder.only_if(filter);
        }
        if let Some(columns) = options.select_columns {
            validate_columns(&columns)?;
            builder = builder.select(Select::columns(&columns));
        }
        if let Some(limit) = options.limit {
            builder = builder.limit(limit as usize);
        }
        let stream = builder.execute().await?;
        collect_json_rows(stream).await
    }

    /// Runs a hybrid search: a vector search against `vector` and a full-text search for
    /// `query`, whose results are combined by `options.reranker` (Reciprocal Rank Fusion by
    /// default). Requires an FTS index (see [`crate::Index::Fts`]).
    ///
    /// Rows are returned best-first, each carrying a `_relevance_score` column; the
    /// sub-queries' own `_distance`/`_score` columns are dropped, since after merging they no
    /// longer mean the same thing on every row.
    pub async fn hybrid_search(
        &self,
        query: String,
        vector: Vec<f32>,
        options: HybridQueryOptions,
    ) -> Result<Vec<String>, Error> {
        validate_vector(&vector)?;
        let mut builder = self
            .inner
            .vector_search(vector)?
            .full_text_search(fts_query(query, options.fts_columns)?);
        if let Some(reranker) = options.reranker {
            builder = builder.rerank(reranker.inner());
        }
        if let Some(normalize) = options.normalize {
            builder = builder.norm(normalize.into());
        }
        if let Some(column) = options.column {
            builder = builder.column(&column);
        }
        if let Some(nprobes) = options.nprobes {
            builder = builder.nprobes(nprobes as usize);
        }
        if let Some(refine_factor) = options.refine_factor {
            builder = builder.refine_factor(refine_factor);
        }
        if let Some(distance_type) = options.distance_type {
            builder = builder.distance_type(distance_type.into());
        }
        if let Some(filter) = options.filter {
            builder = builder.only_if(filter);
        }
        if let Some(columns) = options.select_columns {
            validate_columns(&columns)?;
            builder = builder.select(Select::columns(&columns));
        }
        if let Some(limit) = options.limit {
            builder = builder.limit(limit as usize);
        }

        use futures::TryStreamExt;
        let batches: Vec<_> = builder.execute().await?.try_collect().await?;
        let mut rows = Vec::new();
        for batch in &batches {
            rows.extend(record_batch_to_json_rows(&without_hybrid_internal_columns(batch)?)?);
        }
        Ok(rows)
    }

    /// Returns the table's current version number.
    pub async fn version(&self) -> Result<u64, Error> {
        self.inner.version().await.map_err(Into::into)
    }

    /// Checks out a specific version of the table (read-only time travel).
    pub async fn checkout(&self, version: u64) -> Result<(), Error> {
        self.inner.checkout(version).await.map_err(Into::into)
    }

    /// Checks out the latest version of the table.
    pub async fn checkout_latest(&self) -> Result<(), Error> {
        self.inner.checkout_latest().await.map_err(Into::into)
    }
}
