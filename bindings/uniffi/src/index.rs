use lancedb::index::scalar::{BTreeIndexBuilder, BitmapIndexBuilder, FtsIndexBuilder};
use lancedb::index::vector::{IvfFlatIndexBuilder, IvfHnswPqIndexBuilder, IvfPqIndexBuilder, IvfSqIndexBuilder};

use crate::types::DistanceType;

/// Index configuration for [`crate::Table::create_index`] and
/// [`crate::Table::create_index_with_options`].
///
/// This is a curated subset of the index types LanceDB supports; see
/// `lancedb::index::Index` for the full set (R-tree, N-gram, bloom filter,
/// label-list, IVF-RQ, and the raw IVF-HNSW variants are not yet exposed).
#[derive(Clone, Debug, uniffi::Enum)]
pub enum Index {
    /// Let LanceDB choose an index type appropriate for the column.
    Auto,
    /// Sorted scalar index; best for highly-selective equality/range
    /// queries over numeric, temporal, or string columns.
    BTree,
    /// Bitmap index for low-cardinality scalar columns.
    Bitmap,
    /// Full-text search index using BM25, with default tokenization.
    Fts,
    /// IVF index storing raw (unquantized) vectors. Highest recall, most
    /// memory.
    IvfFlat {
        distance_type: DistanceType,
        num_partitions: Option<u32>,
    },
    /// IVF index with product quantization. The common default for large
    /// vector columns.
    IvfPq {
        distance_type: DistanceType,
        num_partitions: Option<u32>,
        num_sub_vectors: Option<u32>,
    },
    /// IVF index with scalar quantization.
    IvfSq {
        distance_type: DistanceType,
        num_partitions: Option<u32>,
    },
    /// IVF-HNSW index with product quantization.
    IvfHnswPq {
        distance_type: DistanceType,
        num_partitions: Option<u32>,
        num_sub_vectors: Option<u32>,
    },
}

impl Index {
    pub(crate) fn into_core(self) -> lancedb::index::Index {
        match self {
            Self::Auto => lancedb::index::Index::Auto,
            Self::BTree => lancedb::index::Index::BTree(BTreeIndexBuilder::default()),
            Self::Bitmap => lancedb::index::Index::Bitmap(BitmapIndexBuilder::default()),
            Self::Fts => lancedb::index::Index::FTS(FtsIndexBuilder::default()),
            Self::IvfFlat {
                distance_type,
                num_partitions,
            } => {
                let mut builder = IvfFlatIndexBuilder::default().distance_type(distance_type.into());
                if let Some(num_partitions) = num_partitions {
                    builder = builder.num_partitions(num_partitions);
                }
                lancedb::index::Index::IvfFlat(builder)
            }
            Self::IvfPq {
                distance_type,
                num_partitions,
                num_sub_vectors,
            } => {
                let mut builder = IvfPqIndexBuilder::default().distance_type(distance_type.into());
                if let Some(num_partitions) = num_partitions {
                    builder = builder.num_partitions(num_partitions);
                }
                if let Some(num_sub_vectors) = num_sub_vectors {
                    builder = builder.num_sub_vectors(num_sub_vectors);
                }
                lancedb::index::Index::IvfPq(builder)
            }
            Self::IvfSq {
                distance_type,
                num_partitions,
            } => {
                let mut builder = IvfSqIndexBuilder::default().distance_type(distance_type.into());
                if let Some(num_partitions) = num_partitions {
                    builder = builder.num_partitions(num_partitions);
                }
                lancedb::index::Index::IvfSq(builder)
            }
            Self::IvfHnswPq {
                distance_type,
                num_partitions,
                num_sub_vectors,
            } => {
                let mut builder =
                    IvfHnswPqIndexBuilder::default().distance_type(distance_type.into());
                if let Some(num_partitions) = num_partitions {
                    builder = builder.num_partitions(num_partitions);
                }
                if let Some(num_sub_vectors) = num_sub_vectors {
                    builder = builder.num_sub_vectors(num_sub_vectors);
                }
                lancedb::index::Index::IvfHnswPq(builder)
            }
        }
    }
}
