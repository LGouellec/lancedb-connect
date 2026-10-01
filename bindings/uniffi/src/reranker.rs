//! Bridges LanceDB's [`lancedb::rerankers`] machinery across the FFI boundary.
//!
//! [`lancedb::rerankers::Reranker`] operates on Arrow `RecordBatch`es, which are not FFI-safe.
//! This module exposes an opaque [`Reranker`] handle instead, built from one of:
//!
//! - [`Reranker::rrf`]: `lancedb`'s own Reciprocal Rank Fusion reranker (the default when a
//!   hybrid search is given no reranker at all);
//! - [`Reranker::linear_combination`]: a weighted sum of the normalized vector and full-text
//!   scores, mirroring the Python SDK's `LinearCombinationReranker`;
//! - [`Reranker::cohere`]: Cohere's Rerank API, called directly -- there is no Rust
//!   implementation of it in the `lancedb` crate;
//! - [`Reranker::custom`]: a foreign-implemented [`CustomReranker`] callback that scores
//!   candidates given as JSON rows, matching this binding's JSON-rows convention (see
//!   `convert.rs`).
//!
//! `lancedb` 0.39.0 only supports reranking hybrid (vector + full-text) search results, so a
//! [`Reranker`] is only accepted by [`crate::Table::hybrid_search`].

use std::collections::HashMap;
use std::sync::Arc;

use arrow_array::{Array, Float32Array, RecordBatch, StringArray, UInt64Array};
use arrow_schema::{DataType as ArrowDataType, Field as ArrowField, Schema as ArrowSchema, SortOptions};
use async_trait::async_trait;
use lancedb::rerankers::rrf::RRFReranker;
use serde_json::Value as JsonValue;

use crate::convert::record_batch_to_json_rows;
use crate::error::Error;

/// Column `lancedb` requires every reranker to add to its output.
const RELEVANCE_SCORE_COL: &str = "_relevance_score";
/// Row-id column `lancedb` adds to both hybrid sub-query results so they can be merged.
const ROW_ID_COL: &str = "_rowid";
/// Vector sub-query's (normalized) distance column.
const DISTANCE_COL: &str = "_distance";
/// Full-text sub-query's (normalized) BM25 score column.
const SCORE_COL: &str = "_score";

/// Internal columns stripped from the rows handed to a [`CustomReranker`] or returned from
/// [`crate::Table::hybrid_search`]. After `lancedb` merges the two sub-query results,
/// `_distance`/`_score` hold a mix of both sub-queries' normalized values and are misleading;
/// the reranked `_relevance_score` replaces them.
pub(crate) const HYBRID_INTERNAL_COLS: [&str; 3] = [ROW_ID_COL, DISTANCE_COL, SCORE_COL];

/// One candidate row passed to [`CustomReranker::rerank`].
#[derive(Clone, Debug, PartialEq, uniffi::Record)]
pub struct RerankCandidate {
    /// The row as a JSON object (the same encoding [`crate::Table::query`] returns), without
    /// LanceDB's internal `_rowid`/`_distance`/`_score` columns.
    pub row_json: String,
    /// The row's vector distance, normalized to `[0, 1]` across the vector results (`0` is the
    /// nearest), or absent if the row only matched the full-text sub-query.
    pub vector_distance: Option<f32>,
    /// The row's BM25 score, normalized to `[0, 1]` across the full-text results (`1` is the
    /// best match), or absent if the row only matched the vector sub-query.
    pub fts_score: Option<f32>,
}

/// A user-supplied reranker for hybrid search results.
///
/// Implement this on the foreign side (e.g. a Java class calling a cross-encoder model or a
/// reranking API) and wrap it with [`Reranker::custom`]. It receives the de-duplicated union
/// of the vector and full-text candidates and returns one relevance score per candidate, in
/// the same order; higher scores rank first.
#[uniffi::export(with_foreign)]
pub trait CustomReranker: Send + Sync {
    /// Scores `candidates` against the full-text `query`. Must return exactly one score per
    /// candidate.
    fn rerank(&self, query: String, candidates: Vec<RerankCandidate>) -> Result<Vec<f32>, Error>;
}

/// Configuration for [`Reranker::cohere`]. Calls Cohere's Rerank API
/// (<https://docs.cohere.com/reference/rerank>) directly.
#[derive(Clone, Debug, uniffi::Record)]
pub struct CohereRerankerConfig {
    pub api_key: String,
    /// The text column whose values are sent to Cohere as the documents to rerank.
    pub column: String,
    /// Defaults to `"rerank-v3.5"`. See <https://docs.cohere.com/docs/rerank> for the full,
    /// evolving model list.
    pub model: Option<String>,
    /// Overrides the default `https://api.cohere.com` base URL.
    pub api_base: Option<String>,
}

/// A reranker that combines vector and full-text results in [`crate::Table::hybrid_search`].
#[derive(Debug, uniffi::Object)]
pub struct Reranker {
    inner: Arc<dyn lancedb::rerankers::Reranker>,
}

impl Reranker {
    pub(crate) fn inner(&self) -> Arc<dyn lancedb::rerankers::Reranker> {
        self.inner.clone()
    }
}

#[uniffi::export]
impl Reranker {
    /// Reciprocal Rank Fusion: each row scores `sum(1 / (rank + k))` over the sub-queries it
    /// appears in. `k` defaults to 60. This is what hybrid search uses when no reranker is set.
    #[uniffi::constructor]
    pub fn rrf(k: Option<f32>) -> Result<Arc<Self>, Error> {
        let k = k.unwrap_or(60.0);
        if !(k.is_finite() && k > 0.0) {
            return Err(Error::Invalid {
                message: format!("RRF k must be a positive number, got {k}"),
            });
        }
        Ok(Arc::new(Self {
            inner: Arc::new(RRFReranker::new(k)),
        }))
    }

    /// Scores each row as `weight * (1 - vector_distance) + (1 - weight) * fts_score`, using the
    /// normalized sub-query scores; a row missing from one sub-query gets `0` for its term.
    /// `weight` defaults to 0.7 and must be within `[0, 1]`.
    #[uniffi::constructor]
    pub fn linear_combination(weight: Option<f32>) -> Result<Arc<Self>, Error> {
        let weight = weight.unwrap_or(0.7);
        if !(0.0..=1.0).contains(&weight) {
            return Err(Error::Invalid {
                message: format!("linear combination weight must be within [0, 1], got {weight}"),
            });
        }
        Ok(Arc::new(Self {
            inner: Arc::new(LinearCombinationReranker { weight }),
        }))
    }

    /// Reranks with Cohere's Rerank API, sending `config.column`'s values as the documents.
    #[uniffi::constructor]
    pub fn cohere(config: CohereRerankerConfig) -> Result<Arc<Self>, Error> {
        if config.column.trim().is_empty() {
            return Err(Error::Invalid {
                message: "CohereRerankerConfig.column cannot be empty".to_string(),
            });
        }
        Ok(Arc::new(Self {
            inner: Arc::new(CohereReranker {
                api_key: config.api_key,
                column: config.column,
                model: config.model.unwrap_or_else(|| "rerank-v3.5".to_string()),
                api_base: config
                    .api_base
                    .unwrap_or_else(|| "https://api.cohere.com".to_string()),
            }),
        }))
    }

    /// Wraps a foreign [`CustomReranker`].
    #[uniffi::constructor]
    pub fn custom(reranker: Arc<dyn CustomReranker>) -> Arc<Self> {
        Arc::new(Self {
            inner: Arc::new(ForeignReranker { inner: reranker }),
        })
    }
}

/// The merged hybrid candidates, with each row's normalized per-sub-query scores.
struct Candidates {
    merged: RecordBatch,
    vector_distances: Vec<Option<f32>>,
    fts_scores: Vec<Option<f32>>,
}

impl Candidates {
    fn new(
        reranker: &dyn lancedb::rerankers::Reranker,
        vector_results: RecordBatch,
        fts_results: RecordBatch,
    ) -> lancedb::Result<Self> {
        let vector_by_id = scores_by_row_id(&vector_results, DISTANCE_COL)?;
        let fts_by_id = scores_by_row_id(&fts_results, SCORE_COL)?;
        let merged = reranker.merge_results(vector_results, fts_results)?;
        let row_ids = row_ids(&merged)?;
        Ok(Self {
            vector_distances: row_ids.iter().map(|id| vector_by_id.get(id).copied()).collect(),
            fts_scores: row_ids.iter().map(|id| fts_by_id.get(id).copied()).collect(),
            merged,
        })
    }

    /// Appends `scores` as the `_relevance_score` column and sorts by it, descending.
    fn into_ranked(self, scores: Vec<f32>) -> lancedb::Result<RecordBatch> {
        if scores.len() != self.merged.num_rows() {
            return Err(lancedb::Error::Runtime {
                message: format!(
                    "reranker returned {} scores for {} candidates",
                    scores.len(),
                    self.merged.num_rows()
                ),
            });
        }
        let scores = Float32Array::from(scores);
        let order = arrow_ord::sort::sort_to_indices(
            &scores,
            Some(SortOptions {
                descending: true,
                nulls_first: false,
            }),
            None,
        )?;
        let mut columns = self.merged.columns().to_vec();
        columns.push(Arc::new(scores));
        let columns = columns
            .iter()
            .map(|column| arrow_select::take::take(column.as_ref(), &order, None))
            .collect::<Result<Vec<_>, _>>()?;
        let mut fields = self.merged.schema().fields().to_vec();
        fields.push(Arc::new(ArrowField::new(
            RELEVANCE_SCORE_COL,
            ArrowDataType::Float32,
            false,
        )));
        Ok(RecordBatch::try_new(Arc::new(ArrowSchema::new(fields)), columns)?)
    }
}

fn row_ids(batch: &RecordBatch) -> lancedb::Result<Vec<u64>> {
    let column = batch
        .column_by_name(ROW_ID_COL)
        .ok_or_else(|| missing_column(ROW_ID_COL))?;
    let ids = column
        .as_any()
        .downcast_ref::<UInt64Array>()
        .ok_or_else(|| wrong_type(ROW_ID_COL, column.data_type()))?;
    Ok(ids.values().to_vec())
}

fn scores_by_row_id(batch: &RecordBatch, score_column: &str) -> lancedb::Result<HashMap<u64, f32>> {
    if batch.num_rows() == 0 {
        return Ok(HashMap::new());
    }
    let column = batch
        .column_by_name(score_column)
        .ok_or_else(|| missing_column(score_column))?;
    let scores = column
        .as_any()
        .downcast_ref::<Float32Array>()
        .ok_or_else(|| wrong_type(score_column, column.data_type()))?;
    Ok(row_ids(batch)?
        .into_iter()
        .zip(scores.iter())
        .filter_map(|(id, score)| score.map(|score| (id, score)))
        .collect())
}

fn missing_column(name: &str) -> lancedb::Error {
    lancedb::Error::Runtime {
        message: format!("expected column {name} in hybrid search results"),
    }
}

fn wrong_type(name: &str, data_type: &ArrowDataType) -> lancedb::Error {
    lancedb::Error::Runtime {
        message: format!("unexpected type {data_type:?} for column {name} in hybrid search results"),
    }
}

/// Returns `batch` without the columns in [`HYBRID_INTERNAL_COLS`].
pub(crate) fn without_hybrid_internal_columns(batch: &RecordBatch) -> lancedb::Result<RecordBatch> {
    let schema = batch.schema();
    let keep: Vec<usize> = schema
        .fields()
        .iter()
        .enumerate()
        .filter(|(_, field)| !HYBRID_INTERNAL_COLS.contains(&field.name().as_str()))
        .map(|(index, _)| index)
        .collect();
    Ok(batch.project(&keep)?)
}

#[derive(Debug)]
struct LinearCombinationReranker {
    weight: f32,
}

#[async_trait]
impl lancedb::rerankers::Reranker for LinearCombinationReranker {
    async fn rerank_hybrid(
        &self,
        _query: &str,
        vector_results: RecordBatch,
        fts_results: RecordBatch,
    ) -> lancedb::Result<RecordBatch> {
        let candidates = Candidates::new(self, vector_results, fts_results)?;
        let scores = candidates
            .vector_distances
            .iter()
            .zip(&candidates.fts_scores)
            .map(|(distance, fts)| {
                self.weight * distance.map_or(0.0, |d| 1.0 - d)
                    + (1.0 - self.weight) * fts.unwrap_or(0.0)
            })
            .collect();
        candidates.into_ranked(scores)
    }
}

struct CohereReranker {
    api_key: String,
    column: String,
    model: String,
    api_base: String,
}

impl std::fmt::Debug for CohereReranker {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("CohereReranker")
            .field("column", &self.column)
            .field("model", &self.model)
            .finish()
    }
}

#[async_trait]
impl lancedb::rerankers::Reranker for CohereReranker {
    async fn rerank_hybrid(
        &self,
        query: &str,
        vector_results: RecordBatch,
        fts_results: RecordBatch,
    ) -> lancedb::Result<RecordBatch> {
        let candidates = Candidates::new(self, vector_results, fts_results)?;
        let num_rows = candidates.merged.num_rows();
        if num_rows == 0 {
            return candidates.into_ranked(Vec::new());
        }
        let column = candidates
            .merged
            .column_by_name(&self.column)
            .ok_or_else(|| lancedb::Error::InvalidInput {
                message: format!(
                    "Cohere reranker column '{}' is missing from the search results; make sure it is selected",
                    self.column
                ),
            })?;
        let documents = column
            .as_any()
            .downcast_ref::<StringArray>()
            .ok_or_else(|| lancedb::Error::InvalidInput {
                message: format!(
                    "Cohere reranker column '{}' must be a UTF-8 string column, got {:?}",
                    self.column,
                    column.data_type()
                ),
            })?
            .iter()
            .map(|value| value.unwrap_or_default().to_string())
            .collect::<Vec<_>>();

        let body = serde_json::json!({
            "model": self.model,
            "query": query,
            "documents": documents,
            "top_n": num_rows,
        });
        let json = crate::embedding_providers::post_json(
            &format!("{}/v2/rerank", self.api_base),
            Some(&self.api_key),
            &body,
        )
        .await?;
        let results = json
            .get("results")
            .and_then(JsonValue::as_array)
            .ok_or_else(|| cohere_error(&format!("response missing 'results' array: {json}")))?;
        let mut scores = vec![0.0; num_rows];
        for result in results {
            let index = result
                .get("index")
                .and_then(JsonValue::as_u64)
                .filter(|&index| (index as usize) < num_rows)
                .ok_or_else(|| cohere_error(&format!("invalid result index in: {result}")))?;
            let score = result
                .get("relevance_score")
                .and_then(JsonValue::as_f64)
                .ok_or_else(|| cohere_error(&format!("missing 'relevance_score' in: {result}")))?;
            scores[index as usize] = score as f32;
        }
        candidates.into_ranked(scores)
    }
}

fn cohere_error(message: &str) -> lancedb::Error {
    lancedb::Error::Runtime {
        message: format!("cohere rerank request failed: {message}"),
    }
}

struct ForeignReranker {
    inner: Arc<dyn CustomReranker>,
}

impl std::fmt::Debug for ForeignReranker {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ForeignReranker").finish_non_exhaustive()
    }
}

#[async_trait]
impl lancedb::rerankers::Reranker for ForeignReranker {
    async fn rerank_hybrid(
        &self,
        query: &str,
        vector_results: RecordBatch,
        fts_results: RecordBatch,
    ) -> lancedb::Result<RecordBatch> {
        let candidates = Candidates::new(self, vector_results, fts_results)?;
        let rows = record_batch_to_json_rows(&without_hybrid_internal_columns(&candidates.merged)?)
            .map_err(|e| custom_error(&e))?;
        let inputs: Vec<RerankCandidate> = rows
            .into_iter()
            .zip(candidates.vector_distances.iter().zip(&candidates.fts_scores))
            .map(|(row_json, (&vector_distance, &fts_score))| RerankCandidate {
                row_json,
                vector_distance,
                fts_score,
            })
            .collect();
        // The foreign callback is synchronous and may block (e.g. on a model or HTTP call), so
        // keep it off the async worker threads.
        let inner = self.inner.clone();
        let query = query.to_string();
        let scores = tokio::task::spawn_blocking(move || inner.rerank(query, inputs))
            .await
            .map_err(|e| lancedb::Error::Runtime {
                message: format!("custom reranker panicked: {e}"),
            })?
            .map_err(|e| custom_error(&e))?;
        candidates.into_ranked(scores)
    }
}

fn custom_error(error: &Error) -> lancedb::Error {
    lancedb::Error::Runtime {
        message: format!("custom reranker failed: {error}"),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow_array::Int64Array;
    use lancedb::rerankers::Reranker as _;

    fn batch(ids: &[i64], row_ids: &[u64], score_col: &str, scores: &[f32]) -> RecordBatch {
        let schema = Arc::new(ArrowSchema::new(vec![
            ArrowField::new("id", ArrowDataType::Int64, false),
            ArrowField::new(score_col, ArrowDataType::Float32, false),
            ArrowField::new(ROW_ID_COL, ArrowDataType::UInt64, false),
        ]));
        RecordBatch::try_new(
            schema,
            vec![
                Arc::new(Int64Array::from(ids.to_vec())),
                Arc::new(Float32Array::from(scores.to_vec())),
                Arc::new(UInt64Array::from(row_ids.to_vec())),
            ],
        )
        .unwrap()
    }

    fn ids_and_scores(result: &RecordBatch) -> (Vec<i64>, Vec<f32>) {
        let ids = result
            .column_by_name("id")
            .unwrap()
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap()
            .values()
            .to_vec();
        let scores = result
            .column_by_name(RELEVANCE_SCORE_COL)
            .unwrap()
            .as_any()
            .downcast_ref::<Float32Array>()
            .unwrap()
            .values()
            .to_vec();
        (ids, scores)
    }

    #[tokio::test]
    async fn linear_combination_weights_normalized_scores() {
        // Row 1 is the nearest vector but not an FTS hit; row 2 is both; row 3 is FTS-only.
        let vector = batch(&[1, 2], &[10, 20], DISTANCE_COL, &[0.0, 0.5]);
        let fts = batch(&[2, 3], &[20, 30], SCORE_COL, &[1.0, 0.8]);
        let reranker = LinearCombinationReranker { weight: 0.5 };

        let result = reranker.rerank_hybrid("q", vector, fts).await.unwrap();

        let (ids, scores) = ids_and_scores(&result);
        // 2: 0.5*0.5 + 0.5*1.0 = 0.75; 1: 0.5*1.0 = 0.5; 3: 0.5*0.8 = 0.4
        assert_eq!(ids, vec![2, 1, 3]);
        assert_eq!(scores, vec![0.75, 0.5, 0.4]);
    }

    struct PreferHighIds;

    impl CustomReranker for PreferHighIds {
        fn rerank(&self, query: String, candidates: Vec<RerankCandidate>) -> Result<Vec<f32>, Error> {
            assert_eq!(query, "q");
            Ok(candidates
                .iter()
                .map(|candidate| {
                    assert!(!candidate.row_json.contains(ROW_ID_COL));
                    let row: JsonValue = serde_json::from_str(&candidate.row_json).unwrap();
                    row["id"].as_i64().unwrap() as f32
                })
                .collect())
        }
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn custom_reranker_scores_json_rows() {
        let vector = batch(&[1, 2], &[10, 20], DISTANCE_COL, &[0.0, 0.5]);
        let fts = batch(&[2, 3], &[20, 30], SCORE_COL, &[1.0, 0.8]);
        let reranker = ForeignReranker {
            inner: Arc::new(PreferHighIds),
        };

        let result = reranker.rerank_hybrid("q", vector, fts).await.unwrap();

        assert_eq!(ids_and_scores(&result), (vec![3, 2, 1], vec![3.0, 2.0, 1.0]));
    }

    struct WrongLength;

    impl CustomReranker for WrongLength {
        fn rerank(&self, _: String, _: Vec<RerankCandidate>) -> Result<Vec<f32>, Error> {
            Ok(vec![1.0])
        }
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn custom_reranker_rejects_wrong_score_count() {
        let vector = batch(&[1, 2], &[10, 20], DISTANCE_COL, &[0.0, 0.5]);
        let fts = batch(&[3], &[30], SCORE_COL, &[1.0]);
        let reranker = ForeignReranker {
            inner: Arc::new(WrongLength),
        };

        let error = reranker.rerank_hybrid("q", vector, fts).await.unwrap_err();

        assert!(error.to_string().contains("1 scores for 3 candidates"), "{error}");
    }

    #[test]
    fn constructors_validate_parameters() {
        assert!(Reranker::rrf(Some(0.0)).is_err());
        assert!(Reranker::rrf(None).is_ok());
        assert!(Reranker::linear_combination(Some(1.5)).is_err());
        assert!(Reranker::linear_combination(None).is_ok());
    }
}
