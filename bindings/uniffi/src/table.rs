use std::sync::Arc;

use arrow_schema::{Schema as ArrowSchema, SchemaRef};
use lancedb::index::scalar::FullTextSearchQuery;
use lancedb::query::{ExecutableQuery, QueryBase, Select};
use lancedb::table::computed_columns::COMPUTED_COLUMN_META_KEY;
use lancedb::table::{ColumnKind, TableDefinition};

use crate::convert::{
    arrow_to_schema, collect_json_rows, record_batch_to_json_rows, rows_to_record_batch,
    schema_to_arrow,
};
use crate::embedding::EmbeddingRegistry;
use crate::error::{Error, LanceDbBindingError};
use crate::index::Index;
use crate::rte::{RteStats, RteWriteSpec, MergeInsertOptions, MergeResult};
use crate::reranker::without_hybrid_internal_columns;
use crate::types::{
    AddOptions, AddResult, ColumnUpdate, CreateIndexOptions, DeleteResult, FullTextSearchOptions,
    HybridQueryOptions, IndexInfo, QueryOptions, SchemaField, UpdateOptions, UpdateResult,
    VectorQueryOptions,
};
use crate::validation::{validate_columns, validate_rows, validate_vector};

/// Whether `field` is a computed column: one whose values LanceDB derives itself (from a SQL
/// expression or a registered Function, e.g. a feature-engineering job) and that a write must
/// therefore never carry -- not even as nulls, which LanceDB rejects by column name.
fn is_computed(field: &arrow_schema::Field) -> bool {
    field
        .metadata()
        .get(COMPUTED_COLUMN_META_KEY)
        .is_some_and(|value| value == "true")
}

/// Returns `schema` without its computed columns (see [`is_computed`]).
fn without_computed_columns(schema: SchemaRef) -> SchemaRef {
    if !schema.fields().iter().any(|field| is_computed(field)) {
        return schema;
    }
    let fields = schema
        .fields()
        .iter()
        .filter(|field| !is_computed(field))
        .cloned()
        .collect::<Vec<_>>();
    Arc::new(ArrowSchema::new_with_metadata(fields, schema.metadata().clone()))
}

/// Returns `schema` (as returned by `lancedb::Table::schema`, which includes any embedding
/// columns) with those embedding columns and any computed columns dropped.
///
/// `Table::add`'s JSON rows describe only the physical, user-supplied columns -- LanceDB
/// computes embedding columns itself from their source column once the batch reaches
/// `lancedb::Table::add` (see `crate::embedding`), and fills computed columns on refresh, so a
/// row never carries a value for either.
fn physical_schema(schema: SchemaRef) -> lancedb::Result<SchemaRef> {
    let table_def = TableDefinition::try_from_rich_schema(schema)?;
    if table_def
        .column_definitions
        .iter()
        .all(|def| matches!(def.kind, ColumnKind::Physical))
    {
        return Ok(without_computed_columns(table_def.schema));
    }
    let physical_fields = table_def
        .schema
        .fields()
        .iter()
        .zip(table_def.column_definitions.iter())
        .filter(|(field, def)| matches!(def.kind, ColumnKind::Physical) && !is_computed(field))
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

    /// Returns the names of the table's computed columns: those LanceDB fills itself (from a
    /// SQL expression or a registered Function) and that writes therefore never carry.
    /// [`Self::add`], [`Self::add_with_options`] and [`Self::merge_insert`] already leave
    /// them out of the rows they send.
    pub async fn computed_columns(&self) -> Result<Vec<String>, Error> {
        let schema = self.inner.schema().await?;
        Ok(schema
            .fields()
            .iter()
            .filter(|field| is_computed(field))
            .map(|field| field.name().clone())
            .collect())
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
        if let Some(use_rte) = options.use_rte {
            query = query.use_rte(use_rte);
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
            query = query.nprobes(nprobes as usize)?;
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
        if let Some(use_rte) = options.use_rte {
            query = query.use_rte(use_rte);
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
        if let Some(use_rte) = options.use_rte {
            builder = builder.use_rte(use_rte);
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
            builder = builder.nprobes(nprobes as usize)?;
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

        if let Some(use_rte) = options.use_rte {
            builder = builder.use_rte(use_rte);
        }
        use futures::TryStreamExt;
        let batches: Vec<_> = builder.execute().await?.try_collect().await?;
        let mut rows = Vec::new();
        for batch in &batches {
            rows.extend(record_batch_to_json_rows(&without_hybrid_internal_columns(batch)?)?);
        }
        Ok(rows)
    }

    /// Adds `columns` to the table, filled with nulls for every existing row; every new column
    /// must therefore be nullable. Returns the commit version, or `0` if unknown.
    pub async fn add_columns(&self, columns: Vec<SchemaField>) -> Result<u64, Error> {
        if columns.is_empty() {
            return Err(Error::Invalid {
                message: "add_columns: at least one column is required".to_string(),
            });
        }
        if let Some(field) = columns.iter().find(|field| !field.nullable) {
            return Err(Error::Invalid {
                message: format!(
                    "add_columns: column '{}' must be nullable, since existing rows get null",
                    field.name
                ),
            });
        }
        let schema = schema_to_arrow(&columns)?;
        let result = self
            .inner
            .add_columns()
            .transform(lancedb::table::NewColumnTransform::AllNulls(schema))
            .execute()
            .await?;
        Ok(result.version)
    }

    /// Removes `columns` (and their data) from the table. Returns the commit version, or `0` if
    /// unknown.
    pub async fn drop_columns(&self, columns: Vec<String>) -> Result<u64, Error> {
        validate_columns(&columns)?;
        let columns: Vec<&str> = columns.iter().map(String::as_str).collect();
        let result = self.inner.drop_columns(&columns).await?;
        Ok(result.version)
    }

    /// Records `columns` as the table's unenforced primary key (not checked for uniqueness by
    /// LanceDB). Required before [`Table::enable_rte`]: the MemWAL dedups upserts by
    /// this key.
    pub async fn set_unenforced_primary_key(&self, columns: Vec<String>) -> Result<(), Error> {
        validate_columns(&columns)?;
        self.inner
            .set_unenforced_primary_key(columns)
            .await
            .map_err(Into::into)
    }

    /// Merges rows into the table: matches each source row to target rows on `options.on`, then
    /// updates, inserts and/or deletes as `options` requests.
    ///
    /// Each entry of `rows_json` is one row, encoded as a JSON object whose keys match the
    /// table's column names. Unlike [`Table::add`], `merge_insert` does not compute embedding
    /// columns, so rows must supply them.
    ///
    /// On a table with an RTE write spec (see [`Table::enable_rte`]) an upsert (see
    /// [`crate::merge_insert_upsert_options`]) is routed through the MemWAL: it returns once the
    /// rows are durable in the write-ahead log, and every row of one call must route to the
    /// same shard.
    pub async fn merge_insert(
        &self,
        rows_json: Vec<String>,
        options: MergeInsertOptions,
    ) -> Result<MergeResult, Error> {
        validate_rows(&rows_json)?;
        if !options.when_matched_update_all
            && !options.when_not_matched_insert_all
            && !options.when_not_matched_by_source_delete
        {
            return Err(Error::Invalid {
                message: "merge_insert: at least one of when_matched_update_all, \
                    when_not_matched_insert_all or when_not_matched_by_source_delete must be set"
                    .to_string(),
            });
        }
        let schema = without_computed_columns(self.inner.schema().await?);
        let batch = rows_to_record_batch(schema.clone(), &rows_json)?;
        let reader = arrow_array::RecordBatchIterator::new(vec![Ok(batch)], schema);

        let on: Vec<&str> = options.on.iter().map(String::as_str).collect();
        let mut builder = self.inner.merge_insert(&on);
        if options.when_matched_update_all {
            builder.when_matched_update_all(options.when_matched_update_all_filter);
        }
        if options.when_not_matched_insert_all {
            builder.when_not_matched_insert_all();
        }
        if options.when_not_matched_by_source_delete {
            builder.when_not_matched_by_source_delete(
                options.when_not_matched_by_source_delete_filter,
            );
        }
        if let Some(use_index) = options.use_index {
            builder.use_index(use_index);
        }
        if let Some(use_rte) = options.use_rte {
            builder.use_rte(use_rte);
        }
        if let Some(validate) = options.validate_single_shard {
            builder.validate_single_shard(validate);
        }
        if let Some(timeout) = options.timeout_millis {
            builder.timeout(std::time::Duration::from_millis(timeout));
        }
        let result = builder.execute(Box::new(reader)).await?;
        Ok(result.into())
    }

    /// Installs a RTE (MemWAL) write spec, routing future upsert [`Table::merge_insert`] calls
    /// through the MemWAL and queries through its LSM tiers. Requires an unenforced primary
    /// key (see [`Table::set_unenforced_primary_key`]); errors if a spec is already set.
    pub async fn enable_rte(&self, spec: RteWriteSpec) -> Result<(), Error> {
        self.inner
            .enable_rte(spec.into())
            .await
            .map_err(Into::into)
    }

    /// Removes the MemWAL write spec, closing any cached shard writers first. Errors if no
    /// spec is set.
    pub async fn disable_rte(&self) -> Result<(), Error> {
        self.inner.disable_rte().await.map_err(Into::into)
    }

    /// Returns the installed MemWAL write spec, or `None` when the table has none.
    pub async fn get_rte_spec(&self) -> Result<Option<RteWriteSpec>, Error> {
        Ok(self.inner.get_rte_spec().await?.map(Into::into))
    }

    /// Drains and closes the MemWAL shard writers this handle caches, flushing pending data.
    /// Writers reopen lazily on the next MemWAL `merge_insert`; a no-op when none are cached.
    pub async fn close_rte_writers(&self) -> Result<(), Error> {
        self.inner.close_rte_writers().await.map_err(Into::into)
    }

    /// Seals every bucket's active memtable into L0 without touching the base table.
    /// Remote (LanceDB Cloud/Enterprise) tables only.
    pub async fn flush_rte(&self) -> Result<(), Error> {
        self.inner.flush_rte().await.map_err(Into::into)
    }

    /// Runs one bounded L0 -> base compaction pass per bucket. Remote tables only.
    pub async fn compact_rte(&self) -> Result<(), Error> {
        self.inner.compact_rte().await.map_err(Into::into)
    }

    /// Converges the MemWAL into the base table: flushes, then compacts until every
    /// generation that existed at the flush has reached the base table. Best-effort under
    /// concurrent writes, idempotent, and unbounded in time -- `timeout_millis` caps the wait
    /// (abandoning partway is harmless). Remote tables only.
    pub async fn checkpoint_rte(&self, timeout_millis: Option<u64>) -> Result<(), Error> {
        let checkpoint = self.inner.checkpoint_rte();
        match timeout_millis {
            None => checkpoint.await.map_err(Into::into),
            Some(millis) => {
                match tokio::time::timeout(std::time::Duration::from_millis(millis), checkpoint)
                    .await
                {
                    Ok(result) => result.map_err(Into::into),
                    Err(_) => Err(Error::Internal {
                        message: format!("checkpoint_rte timed out after {millis} ms"),
                    }),
                }
            }
        }
    }

    /// Reads live per-bucket MemWAL state, or `None` when the table has no write spec.
    /// `include_sstable_rows` adds a row count per L0 generation (costlier). Remote tables
    /// only.
    pub async fn get_rte_stats(
        &self,
        include_sstable_rows: bool,
    ) -> Result<Option<RteStats>, Error> {
        Ok(self
            .inner
            .get_rte_stats(include_sstable_rows)
            .await?
            .map(Into::into))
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

#[cfg(test)]
mod tests {
    use std::collections::HashMap;

    use arrow_schema::{DataType as ArrowDataType, Field};

    use super::*;

    fn computed(field: Field) -> Field {
        field.with_metadata(HashMap::from([
            (COMPUTED_COLUMN_META_KEY.to_string(), "true".to_string()),
            ("computed_column.kind".to_string(), "function".to_string()),
        ]))
    }

    fn feature_engineered_schema() -> SchemaRef {
        let sentiment = ArrowDataType::Struct(
            vec![
                Field::new("label", ArrowDataType::Utf8, true),
                Field::new("score", ArrowDataType::Float32, true),
            ]
            .into(),
        );
        let embedding = ArrowDataType::FixedSizeList(
            Arc::new(Field::new("item", ArrowDataType::Float32, true)),
            3072,
        );
        Arc::new(ArrowSchema::new(vec![
            Field::new("id", ArrowDataType::Int64, false),
            Field::new("text", ArrowDataType::Utf8, true),
            computed(Field::new("sentiment", sentiment, true)),
            computed(Field::new("embedding", embedding, true)),
        ]))
    }

    fn names(schema: &ArrowSchema) -> Vec<&str> {
        schema.fields().iter().map(|f| f.name().as_str()).collect()
    }

    #[test]
    fn writes_leave_out_computed_columns() {
        let schema = feature_engineered_schema();
        assert_eq!(names(&without_computed_columns(schema.clone())), ["id", "text"]);
        assert_eq!(names(&physical_schema(schema).unwrap()), ["id", "text"]);
    }

    #[test]
    fn schema_without_computed_columns_is_unchanged() {
        let schema = Arc::new(ArrowSchema::new(vec![Field::new(
            "id",
            ArrowDataType::Int64,
            false,
        )]));
        assert!(Arc::ptr_eq(&without_computed_columns(schema.clone()), &schema));
    }

    #[test]
    fn rows_decode_without_the_computed_columns() {
        let schema = physical_schema(feature_engineered_schema()).unwrap();
        let batch =
            rows_to_record_batch(schema, &[r#"{"id": 1, "text": "stocks up"}"#.to_string()])
                .unwrap();
        assert_eq!(names(&batch.schema()), ["id", "text"]);
    }
}
