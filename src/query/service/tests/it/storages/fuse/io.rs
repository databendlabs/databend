//  Copyright 2021 Datafuse Labs.
//
//  Licensed under the Apache License, Version 2.0 (the "License");
//  you may not use this file except in compliance with the License.
//  You may obtain a copy of the License at
//
//      http://www.apache.org/licenses/LICENSE-2.0
//
//  Unless required by applicable law or agreed to in writing, software
//  distributed under the License is distributed on an "AS IS" BASIS,
//  WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
//  See the License for the specific language governing permissions and
//  limitations under the License.

use databend_common_config::InnerConfig;
use databend_common_expression::DataBlock;
use databend_query::storages::fuse::io::TableMetaLocationGenerator;
use databend_query::test_kits::TestFixture;
use databend_storages_common_table_meta::meta::TableSnapshot;
use databend_storages_common_table_meta::meta::Versioned;
use futures_util::TryStreamExt;
use uuid::Uuid;

#[test]
fn test_meta_locations() -> anyhow::Result<()> {
    let test_prefix = "test_pref";
    let locs = TableMetaLocationGenerator::new(test_prefix.to_owned());
    let test_table_meta_timestamps = TestFixture::default_table_meta_timestamps();
    let ((path, _ver), _id) = locs.gen_block_location(test_table_meta_timestamps);
    assert!(path.starts_with(test_prefix));
    let seg_loc = locs.gen_segment_info_location(test_table_meta_timestamps, false);
    assert!(seg_loc.starts_with(test_prefix));
    let uuid = Uuid::new_v4();
    let snapshot_loc = locs.gen_snapshot_location(&uuid, TableSnapshot::VERSION)?;
    assert!(snapshot_loc.starts_with(test_prefix));
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn test_array_cache_of_nested_column_iusse_14502() -> anyhow::Result<()> {
    // https://github.com/datafuselabs/databend/issues/14502
    // ~~~
    //  create table t1(c tuple(c1 int not null, c2 int null) null);
    //  insert into t1 values((1,null));
    //  select c.1 from t1;
    //  select c from t1;
    // ~~~

    let mut config = InnerConfig::default();
    config.query.common.cluster_id = String::from("test-cluster-id");
    config.query.common.warehouse_id = String::from("test-warehouse-id");
    // memory cache is not enabled by default, let's enable it
    config.cache.table_data_deserialized_data_bytes = 1024 * 1024 * 10;
    let fixture = TestFixture::setup_with_config(&config).await?;

    fixture.create_default_database().await?;
    let db = fixture.default_db_name();

    let sql_create = format!(
        "create table {db}.t1(c tuple(c1 int not null, c2 int null) null) storage_format = Parquet"
    );
    let insert = format!("insert into {db}.t1 values((1,null))");
    let q1 = format!("select c.1 from {db}.t1");
    let q2 = format!("select c from {db}.t1");

    let stmts = vec![sql_create, insert];

    for x in &stmts {
        fixture.execute_command(x).await?;
    }

    let queries = vec![q1, q2];

    for x in &queries {
        let strm = fixture.execute_query(x).await?;
        let res = strm.try_collect::<Vec<DataBlock>>().await;
        assert!(res.is_ok());
    }

    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn test_virtual_column_sidecar_uses_ram_chunk_cache_without_disk_cache() -> anyhow::Result<()>
{
    use std::sync::Arc;
    use std::sync::atomic::AtomicUsize;
    use std::sync::atomic::Ordering;

    use databend_common_catalog::table::Table;
    use databend_common_expression::Scalar;
    use databend_common_expression::types::NumberScalar;
    use databend_common_storages_fuse::FuseTable;
    use databend_common_storages_fuse::io::FuseCaches;
    use databend_common_storages_fuse::io::SegmentsIO;
    use databend_common_storages_fuse::io::load_virtual_column_file_meta;
    use databend_query::sessions::TableContextTableAccess;
    use databend_storages_common_cache::CacheFill;
    use databend_storages_common_cache::CacheKind;
    use databend_storages_common_cache::CachePolicy;
    use databend_storages_common_cache::DiskCachedStorage;
    use databend_storages_common_cache::SegmentInfo;
    use databend_storages_common_cache::kinds::column;
    use databend_storages_common_io::ReadSettings;
    use opendal::Operator;
    use opendal::raw::Access;
    use opendal::raw::Layer;
    use opendal::raw::LayeredAccess;
    use opendal::raw::OpList;
    use opendal::raw::OpRead;
    use opendal::raw::OpStat;
    use opendal::raw::OpWrite;
    use opendal::raw::RpDelete;
    use opendal::raw::RpList;
    use opendal::raw::RpRead;
    use opendal::raw::RpStat;
    use opendal::raw::RpWrite;
    use opendal::services::Fs;

    #[derive(Clone, Default)]
    struct CountingLayer {
        reads: Arc<AtomicUsize>,
        stats: Arc<AtomicUsize>,
    }

    #[derive(Clone, Debug)]
    struct CountingAccessor<A> {
        inner: A,
        reads: Arc<AtomicUsize>,
        stats: Arc<AtomicUsize>,
    }

    impl<A: Access> Layer<A> for CountingLayer {
        type LayeredAccess = CountingAccessor<A>;

        fn layer(&self, inner: A) -> Self::LayeredAccess {
            CountingAccessor {
                inner,
                reads: self.reads.clone(),
                stats: self.stats.clone(),
            }
        }
    }

    impl<A: Access> LayeredAccess for CountingAccessor<A> {
        type Inner = A;
        type Reader = A::Reader;
        type Writer = A::Writer;
        type Lister = A::Lister;
        type Deleter = A::Deleter;

        fn inner(&self) -> &Self::Inner {
            &self.inner
        }

        async fn read(&self, path: &str, args: OpRead) -> opendal::Result<(RpRead, Self::Reader)> {
            self.reads.fetch_add(1, Ordering::SeqCst);
            self.inner.read(path, args).await
        }

        async fn stat(&self, path: &str, args: OpStat) -> opendal::Result<RpStat> {
            self.stats.fetch_add(1, Ordering::SeqCst);
            self.inner.stat(path, args).await
        }

        async fn write(
            &self,
            path: &str,
            args: OpWrite,
        ) -> opendal::Result<(RpWrite, Self::Writer)> {
            self.inner.write(path, args).await
        }

        async fn list(&self, path: &str, args: OpList) -> opendal::Result<(RpList, Self::Lister)> {
            self.inner.list(path, args).await
        }

        async fn delete(&self) -> opendal::Result<(RpDelete, Self::Deleter)> {
            self.inner.delete().await
        }
    }

    let tmp_dir = tempfile::tempdir()?;
    let fixture = TestFixture::setup().await?;
    fixture.create_default_database().await?;
    let db = fixture.default_db_name();

    fixture
        .execute_command(&format!(
            "CREATE TABLE {db}.vc_ram_cache (id INT, payload VARIANT) ENABLE_VIRTUAL_COLUMN = 'true'"
        ))
        .await?;
    fixture
        .execute_command(&format!(
            "INSERT INTO {db}.vc_ram_cache SELECT number, parse_json(concat('{{\"uid\":', number, ',\"region\":\"us\"}}')) FROM numbers(200)"
        ))
        .await?;
    fixture
        .execute_command(&format!(
            "REFRESH VIRTUAL COLUMN ON {db}.vc_ram_cache OVERWRITE"
        ))
        .await?;

    let sql = format!(
        "SELECT sum(payload:uid::BIGINT) FROM {db}.vc_ram_cache WHERE payload:region::VARCHAR = 'us'"
    );
    let blocks = fixture
        .execute_query(&sql)
        .await?
        .try_collect::<Vec<DataBlock>>()
        .await?;
    assert_eq!(
        blocks[0].get_by_offset(0).index(0),
        Some(Scalar::Number(NumberScalar::Int64(19900)).as_ref())
    );

    // Stage the persisted `_vb_v2` virtual block onto a cacheable non-memory operator (`Fs`)
    // with no disk cache: footer load + column-slot read must issue 0 `stat` (`HEAD`) calls,
    // 1 single whole-object `read` (`GET`), and 0 `read`s on warm repeat.
    let ctx = fixture.new_query_ctx().await?;
    let tbl = ctx.get_table("default", &db, "vc_ram_cache").await?;
    let fuse_tbl = FuseTable::try_from_table(tbl.as_ref())?;
    let snapshot = fuse_tbl.read_table_snapshot().await?.unwrap();
    let segments = SegmentsIO::create(ctx.clone(), fuse_tbl.get_operator(), fuse_tbl.schema())
        .read_segments::<SegmentInfo>(&snapshot.segments, CachePolicy::READ_ONLY)
        .await?;
    let seg = segments.into_iter().next().unwrap()?;
    let vb = seg.blocks[0]
        .virtual_block_meta
        .as_ref()
        .expect("virtual block meta present");
    let vb_path = vb.virtual_location.0.clone();
    let vb_size = vb.virtual_column_size;
    assert!(vb_size > 0);

    let raw_vb = fuse_tbl.get_operator().read(&vb_path).await?;
    let fs_op = Operator::new(Fs::default().root(tmp_dir.path().to_str().unwrap()))?.finish();
    fs_op.write(&vb_path, raw_vb).await?;

    FuseCaches::instance()
        .index_metas
        .virtual_column
        .with_policy(CachePolicy::DEFAULT)
        .evict(&vb_path);

    let counting = CountingLayer::default();
    let reads = counting.reads.clone();
    let stats = counting.stats.clone();
    let counted_op = fs_op.layer(counting);
    DiskCachedStorage::with_disk(counted_op.clone(), None)
        .evict_objects(std::slice::from_ref(&vb_path))
        .await?;

    let meta = load_virtual_column_file_meta(
        counted_op.clone(),
        &vb_path,
        Some(vb_size),
        CachePolicy::DEFAULT,
    )
    .await?;
    assert_eq!(
        stats.load(Ordering::SeqCst),
        0,
        "virtual column footer load must not issue remote HEAD/stat when len_hint is supplied"
    );
    assert_eq!(reads.load(Ordering::SeqCst), 1);
    assert!(!meta.column_metas.is_empty());

    let col0 = &meta.column_metas[0];
    let units = [(0u32, col0.meta.offset..(col0.meta.offset + col0.meta.len))];
    let settings = ReadSettings {
        max_gap_size: 256 * 1024,
        max_range_size: 8 * 1024 * 1024,
        parquet_fast_read_bytes: 1024 * 1024,
    };
    let storage = DiskCachedStorage::with_disk(counted_op, None);
    let slot_read = storage
        .read_units(
            CacheKind::of::<column::Data>(),
            &vb_path,
            &units,
            CacheFill::ReadWrite,
            &settings,
        )
        .await?;
    assert_eq!(
        slot_read.cached.len(),
        1,
        "small _vb_v2 whole-object read must serve virtual column slots directly from RAM"
    );
    assert_eq!(
        reads.load(Ordering::SeqCst),
        1,
        "virtual column slot read must issue 0 extra storage GETs"
    );

    Ok(())
}
