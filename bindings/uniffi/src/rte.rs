//! Real-time engine (RTE) -- LanceDB's MemWAL LSM write path -- and `merge_insert`.
//!
//! LanceDB's MemWAL turns `merge_insert` upserts into LSM-style appends: rows land in an
//! in-memory memtable backed by a write-ahead log, are sealed into L0 generations, and are
//! later compacted into the base table. Queries on a table with a write spec read through the
//! LSM tiers by default, so freshly upserted rows are visible before compaction.
//!
//! Lifecycle, as exposed on [`crate::Table`]:
//!
//! 1. [`crate::Table::set_unenforced_primary_key`] -- MemWAL dedups upserts by primary key.
//! 2. [`crate::Table::enable_rte`] -- installs an [`RteWriteSpec`] (how rows are
//!    sharded and which indexes the memtable maintains).
//! 3. [`crate::Table::merge_insert`] with the upsert shape ([`MergeInsertOptions::upsert`]) --
//!    routed to the MemWAL shard writer.
//! 4. Remote (LanceDB Cloud/Enterprise) tables only: [`crate::Table::flush_rte`],
//!    [`crate::Table::compact_rte`], [`crate::Table::checkpoint_rte`] and
//!    [`crate::Table::get_rte_stats`] drive and observe convergence into the base table.

use std::collections::HashMap;

/// How a MemWAL write spec routes rows to shards.
#[derive(Clone, Debug, PartialEq, Eq, uniffi::Enum)]
pub enum RteSharding {
    /// Hash-bucket sharding by a scalar column (Iceberg-compatible Murmur3, so a row's bucket
    /// is stable across processes). `num_buckets` must be in `[1, 1024]`.
    Bucket { column: String, num_buckets: u32 },
    /// Shard by the raw value of `column`; each distinct value is its own shard. `column` must
    /// be a deterministic function of the primary key (typically the key itself, or e.g. a
    /// tenant id), otherwise a stale version of a row can win.
    Identity { column: String },
    /// No sharding: every write goes to a single shard.
    Unsharded,
}

/// A MemWAL write spec, installed with [`crate::Table::enable_rte`].
#[derive(Clone, Debug, PartialEq, Eq, uniffi::Record)]
pub struct RteWriteSpec {
    pub sharding: RteSharding,
    /// Indexes the MemWAL keeps up to date in memory as rows are appended.
    ///
    /// `None` maintains every index the table has when the spec is installed (a snapshot:
    /// indexes created later need the spec unset and set again), failing if one cannot be
    /// maintained. A list is taken verbatim; an empty list maintains nothing.
    ///
    /// [`crate::Table::get_rte_spec`] always reports the concrete, resolved list.
    pub maintained_indexes: Option<Vec<String>>,
    /// Default `ShardWriter` configuration recorded in the MemWAL index. Keys are
    /// `ShardWriter` config field names (duration knobs use a `_ms` suffix); values are their
    /// string encodings.
    pub writer_config_defaults: HashMap<String, String>,
}

impl From<RteWriteSpec> for lancedb::table::RTEWriteSpec {
    fn from(spec: RteWriteSpec) -> Self {
        let base = match spec.sharding {
            RteSharding::Bucket {
                column,
                num_buckets,
            } => Self::bucket(column, num_buckets),
            RteSharding::Identity { column } => Self::identity(column),
            RteSharding::Unsharded => Self::unsharded(),
        };
        base.with_maintained_indexes(spec.maintained_indexes)
            .with_writer_config_defaults(spec.writer_config_defaults)
    }
}

impl From<lancedb::table::RTEWriteSpec> for RteWriteSpec {
    fn from(spec: lancedb::table::RTEWriteSpec) -> Self {
        use lancedb::table::RTEWriteSpec as Core;
        match spec {
            Core::Bucket {
                column,
                num_buckets,
                maintained_indexes,
                writer_config_defaults,
            } => Self {
                sharding: RteSharding::Bucket {
                    column,
                    num_buckets,
                },
                maintained_indexes,
                writer_config_defaults,
            },
            Core::Identity {
                column,
                maintained_indexes,
                writer_config_defaults,
            } => Self {
                sharding: RteSharding::Identity { column },
                maintained_indexes,
                writer_config_defaults,
            },
            Core::Unsharded {
                maintained_indexes,
                writer_config_defaults,
            } => Self {
                sharding: RteSharding::Unsharded,
                maintained_indexes,
                writer_config_defaults,
            },
        }
    }
}

/// One flushed L0 generation of a bucket. See [`RteStats`].
#[derive(Clone, Debug, PartialEq, Eq, uniffi::Record)]
pub struct RteSsTableStats {
    pub generation: u64,
    pub bytes: u64,
    /// Only present when `include_sstable_rows` was requested.
    pub rows: Option<u64>,
}

/// One in-memory memtable of a bucket. See [`RteStats`].
#[derive(Clone, Debug, PartialEq, Eq, uniffi::Record)]
pub struct RteMemtableStats {
    pub generation: u64,
    pub rows: u64,
    pub bytes: u64,
    pub batches: u64,
    /// Indexes this memtable carries. A missing name explains a brute-force fresh-tier search
    /// on that column.
    pub indexes: Vec<String>,
}

/// Live state of one LSM bucket (shard). See [`RteStats`].
#[derive(Clone, Debug, PartialEq, Eq, uniffi::Record)]
pub struct RteTableShardStats {
    pub shard_id: String,
    /// `Active` or `Sealed` (a drop-table two-phase commit is in flight).
    pub status: String,
    pub writer_epoch: u64,
    pub manifest_version: u64,
    pub current_generation: u64,
    pub replay_after_wal_entry_position: u64,
    pub wal_entry_position_last_seen: u64,
    /// Flushed L0 generations not yet compacted into the base table.
    pub sstables: Vec<RteSsTableStats>,
    /// Whether some compaction pass currently owns this bucket.
    pub compacting: bool,
    /// Oldest first, active last. Absent for a `Sealed` bucket.
    pub memtables: Option<Vec<RteMemtableStats>>,
}

/// Live per-bucket LSM state, as returned by [`crate::Table::get_rte_stats`].
#[derive(Clone, Debug, PartialEq, Eq, uniffi::Record)]
pub struct RteStats {
    pub table_shards: Vec<RteTableShardStats>,
}

impl From<lancedb::table::RTEStats> for RteStats {
    fn from(stats: lancedb::table::RTEStats) -> Self {
        Self {
            table_shards: stats
                .table_shards
                .into_iter()
                .map(|bucket| RteTableShardStats {
                    shard_id: bucket.shard_id,
                    status: bucket.status,
                    writer_epoch: bucket.writer_epoch,
                    manifest_version: bucket.manifest_version,
                    current_generation: bucket.current_generation,
                    replay_after_wal_entry_position: bucket.replay_after_wal_entry_position,
                    wal_entry_position_last_seen: bucket.wal_entry_position_last_seen,
                    sstables: bucket
                        .sstables
                        .into_iter()
                        .map(|g| RteSsTableStats {
                            generation: g.generation,
                            bytes: g.bytes,
                            rows: g.rows,
                        })
                        .collect(),
                    compacting: bucket.compacting,
                    memtables: bucket.memtables.map(|memtables| {
                        memtables
                            .into_iter()
                            .map(|m| RteMemtableStats {
                                generation: m.generation,
                                rows: m.rows,
                                bytes: m.bytes,
                                batches: m.batches,
                                indexes: m.indexes,
                            })
                            .collect()
                    }),
                })
                .collect(),
        }
    }
}

/// Options for [`crate::Table::merge_insert`].
///
/// With the defaults ([`MergeInsertOptions::upsert`], i.e. update every matched row and insert
/// every unmatched one) the operation is an upsert -- the only shape the MemWAL write path
/// accepts.
#[derive(Clone, Debug, PartialEq, Eq, uniffi::Record)]
pub struct MergeInsertOptions {
    /// Join columns matching source rows to target rows. On a table with an RTE write spec
    /// this must equal the table's unenforced primary key, or be empty to default to it.
    pub on: Vec<String>,
    /// Replace matched target rows with the source row.
    pub when_matched_update_all: bool,
    /// Only update matched rows satisfying this SQL condition (prefix columns with `target.`
    /// / `source.`, e.g. comparing `target.updated_at` with `source.updated_at`). Not supported on the
    /// MemWAL write path.
    pub when_matched_update_all_filter: Option<String>,
    /// Insert source rows with no matching target row.
    pub when_not_matched_insert_all: bool,
    /// Delete target rows with no matching source row. Not supported on the MemWAL write path.
    pub when_not_matched_by_source_delete: bool,
    /// Restricts `when_not_matched_by_source_delete` to target rows matching this SQL filter.
    pub when_not_matched_by_source_delete_filter: Option<String>,
    /// Use a scalar index on the join columns when one exists (LanceDB's default: `true`).
    pub use_index: Option<bool>,
    /// MemWAL routing. Unset routes through the MemWAL when the table has an RTE write spec;
    /// `true` requires one (and errors without it); `false` forces the standard write path.
    pub use_rte: Option<bool>,
    /// On the MemWAL path every row of one call must route to the same shard. `true` (the
    /// default) checks every row; `false` only checks the first, for pre-sharded input.
    pub validate_single_shard: Option<bool>,
    /// Overall timeout for the operation, including retries, in milliseconds.
    pub timeout_millis: Option<u64>,
}

impl MergeInsertOptions {
    /// The upsert shape on `on` (pass an empty list to default to the primary key on an LSM
    /// table).
    pub fn upsert(on: Vec<String>) -> Self {
        Self {
            on,
            when_matched_update_all: true,
            when_matched_update_all_filter: None,
            when_not_matched_insert_all: true,
            when_not_matched_by_source_delete: false,
            when_not_matched_by_source_delete_filter: None,
            use_index: None,
            use_rte: None,
            validate_single_shard: None,
            timeout_millis: None,
        }
    }
}

/// Builds [`MergeInsertOptions`] for an upsert on `on` (an empty list defaults to the table's
/// unenforced primary key on a MemWAL table).
#[uniffi::export]
pub fn merge_insert_upsert_options(on: Vec<String>) -> MergeInsertOptions {
    MergeInsertOptions::upsert(on)
}

/// Metadata returned by [`crate::Table::merge_insert`].
///
/// On the MemWAL write path the insert/update breakdown is unknown until compaction: every
/// field but `num_rows` is `0`, and `num_rows` holds the number of rows written to the shard.
#[derive(Clone, Debug, PartialEq, Eq, Default, uniffi::Record)]
pub struct MergeResult {
    /// The commit version, or `0` if unknown (and always on the MemWAL path).
    pub version: u64,
    pub num_inserted_rows: u64,
    pub num_updated_rows: u64,
    pub num_deleted_rows: u64,
    /// Attempts made, including retries after commit conflicts.
    pub num_attempts: u32,
    /// Total rows written.
    pub num_rows: u64,
}

impl From<lancedb::table::MergeResult> for MergeResult {
    fn from(result: lancedb::table::MergeResult) -> Self {
        Self {
            version: result.version,
            num_inserted_rows: result.num_inserted_rows,
            num_updated_rows: result.num_updated_rows,
            num_deleted_rows: result.num_deleted_rows,
            num_attempts: result.num_attempts,
            num_rows: result.num_rows,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::types::{DataType, QueryOptions, SchemaField};

    fn schema() -> Vec<SchemaField> {
        vec![
            SchemaField {
                name: "id".into(),
                data_type: DataType::Int64,
                nullable: false,
            },
            SchemaField {
                name: "name".into(),
                data_type: DataType::Utf8,
                nullable: true,
            },
        ]
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn memwal_upsert_round_trip() {
        let dir = std::env::temp_dir().join(format!("lancedb-uniffi-rte-{}", std::process::id()));
        let conn = crate::connect(dir.to_string_lossy().into_owned())
            .await
            .unwrap();
        let table = conn
            .create_table(
                "items".into(),
                schema(),
                vec![r#"{"id": 1, "name": "a"}"#.into()],
            )
            .await
            .unwrap();

        assert_eq!(table.get_rte_spec().await.unwrap(), None);
        table
            .set_unenforced_primary_key(vec!["id".into()])
            .await
            .unwrap();
        let spec = RteWriteSpec {
            sharding: RteSharding::Unsharded,
            maintained_indexes: Some(vec![]),
            writer_config_defaults: HashMap::new(),
        };
        table.enable_rte(spec.clone()).await.unwrap();
        assert_eq!(table.get_rte_spec().await.unwrap(), Some(spec.clone()));

        let result = table
            .merge_insert(
                vec![
                    r#"{"id": 1, "name": "a2"}"#.into(),
                    r#"{"id": 2, "name": "b"}"#.into(),
                ],
                merge_insert_upsert_options(vec![]),
            )
            .await
            .unwrap();
        assert_eq!(result.num_rows, 2);

        // LSM reads see the upsert before compaction; base-only reads do not.
        let fresh = table.query_with_options(QueryOptions::default()).await.unwrap();
        assert_eq!(fresh.len(), 2, "{fresh:?}");
        assert!(fresh.iter().any(|r| r.contains("a2")), "{fresh:?}");
        let base = table
            .query_with_options(QueryOptions {
                use_rte: Some(false),
                ..Default::default()
            })
            .await
            .unwrap();
        assert_eq!(base.len(), 1, "{base:?}");

        // Non-upsert shapes are rejected on the MemWAL path.
        let mut insert_only = merge_insert_upsert_options(vec![]);
        insert_only.when_matched_update_all = false;
        assert!(table
            .merge_insert(vec![r#"{"id": 3, "name": "c"}"#.into()], insert_only)
            .await
            .is_err());

        // disable_rte refuses while the RTE holds rows not yet merged into the base table
        // (merging them, compact_rte, is remote-only), so the spec stays installed.
        table.close_rte_writers().await.unwrap();
        assert!(table.disable_rte().await.is_err());
        assert_eq!(table.get_rte_spec().await.unwrap(), Some(spec));
        let _ = std::fs::remove_dir_all(dir);
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn standard_merge_insert_reports_breakdown() {
        let dir =
            std::env::temp_dir().join(format!("lancedb-uniffi-merge-{}", std::process::id()));
        let conn = crate::connect(dir.to_string_lossy().into_owned())
            .await
            .unwrap();
        let table = conn
            .create_table(
                "items".into(),
                schema(),
                vec![r#"{"id": 1, "name": "a"}"#.into()],
            )
            .await
            .unwrap();
        let result = table
            .merge_insert(
                vec![
                    r#"{"id": 1, "name": "a2"}"#.into(),
                    r#"{"id": 2, "name": "b"}"#.into(),
                ],
                merge_insert_upsert_options(vec!["id".into()]),
            )
            .await
            .unwrap();
        assert_eq!(result.num_inserted_rows, 1);
        assert_eq!(result.num_updated_rows, 1);
        assert_eq!(table.count_rows().await.unwrap(), 2);
        let _ = std::fs::remove_dir_all(dir);
    }
}
