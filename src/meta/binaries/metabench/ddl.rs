// Copyright 2021 Datafuse Labs
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

use std::collections::BTreeMap;
use std::sync::Arc;
use std::sync::Mutex;
use std::time::Duration;
use std::time::Instant;
use std::time::SystemTime;
use std::time::UNIX_EPOCH;

use anyhow::Context;
use anyhow::ensure;
use base2histogram::Histogram;
use chrono::Utc;
use databend_common_base::runtime::spawn;
use databend_common_expression::TableDataType;
use databend_common_expression::TableField;
use databend_common_expression::TableSchema;
use databend_common_expression::types::NumberDataType;
use databend_common_meta_api::DatabaseApi;
use databend_common_meta_api::TableApi;
use databend_common_meta_app::schema::CreateDatabaseReq;
use databend_common_meta_app::schema::CreateOption;
use databend_common_meta_app::schema::CreateTableReq;
use databend_common_meta_app::schema::DatabaseId;
use databend_common_meta_app::schema::GetTableReq;
use databend_common_meta_app::schema::ListDatabaseReq;
use databend_common_meta_app::schema::ListTableReq;
use databend_common_meta_app::schema::TableMeta;
use databend_common_meta_app::schema::TableNameIdent;
use databend_common_meta_app::schema::database_name_ident::DatabaseNameIdent;
use databend_common_meta_app::tenant::Tenant;
use databend_common_meta_store::MetaStore;
use futures::StreamExt;
use futures::TryStreamExt;
use serde::Deserialize;
use serde_json::json;

use super::Config;

#[derive(Clone, Copy, Debug, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
enum Mode {
    Database,
    Table,
    Mixed,
    Count,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Params {
    mode: Mode,
    tenant: String,
    namespace: String,
    // For mixed/database, exact cap on DBs (also bounded by --number per worker).
    // For table, number of existing seed DBs to target, from index 0.
    #[serde(default)]
    databases: u64,
    seed_namespace: Option<String>,
    #[serde(default)]
    shared_databases: bool,
    #[serde(default = "default_tables_per_database")]
    tables_per_database: u64,
    // Alternating complementary offsets keep the configured mean for each pair.
    #[serde(default)]
    table_count_spread: u64,
}

fn default_tables_per_database() -> u64 {
    25
}

impl Params {
    fn validate(&self, config: &Config) -> anyhow::Result<()> {
        fn valid_name(s: &str) -> bool {
            !s.is_empty() && s.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'_')
        }
        ensure!(
            valid_name(&self.tenant),
            "tenant must be alphanumeric or underscore"
        );
        ensure!(valid_name(&self.namespace), "invalid namespace");
        ensure!(config.client > 0, "--client must be positive");
        ensure!(config.number > 0, "--number must be positive");
        ensure!(
            config.number.checked_mul(config.client).is_some(),
            "too many operations"
        );
        if self.mode == Mode::Table {
            let seed = self
                .seed_namespace
                .as_deref()
                .context("table mode requires seed_namespace")?;
            ensure!(valid_name(seed), "invalid seed_namespace");
            ensure!(
                seed != self.namespace,
                "use a fresh write namespace distinct from the seed"
            );
            ensure!(
                self.databases > 0,
                "table mode requires a positive databases count"
            );
            ensure!(
                self.shared_databases || self.databases >= config.client,
                "disjoint mode needs at least one database per client"
            );
        }
        if self.mode == Mode::Mixed {
            ensure!(
                (1..=100_000).contains(&self.tables_per_database),
                "invalid tables_per_database"
            );
            ensure!(
                self.table_count_spread < self.tables_per_database,
                "invalid table_count_spread"
            );
        }
        Ok(())
    }

    fn tables_in_db(&self, index: u64) -> u64 {
        let offset = (index / 2) % (self.table_count_spread + 1);
        if index % 2 == 0 {
            self.tables_per_database - offset
        } else {
            self.tables_per_database + offset
        }
    }
}

fn database_name(namespace: &str, index: u64) -> String {
    format!("ddl_{namespace}_db_{index}")
}

fn schema() -> Arc<TableSchema> {
    Arc::new(TableSchema::new(vec![
        TableField::new("id", TableDataType::Number(NumberDataType::UInt64)),
        TableField::new("payload", TableDataType::String),
    ]))
}

#[derive(Default)]
struct OpStats {
    success: Histogram,
    errors: Histogram,
}

impl OpStats {
    fn record(&mut self, elapsed: Duration, ok: bool) {
        let histogram = if ok {
            &mut self.success
        } else {
            &mut self.errors
        };
        histogram.record(elapsed.as_micros() as u64);
    }

    fn merge(&mut self, other: &Self) {
        self.success.merge(&other.success);
        self.errors.merge(&other.errors);
    }

    fn report(&self, elapsed: Duration) -> serde_json::Value {
        let successes = self.success.total();
        let errors = self.errors.total();
        let buckets = self
            .success
            .bucket_data()
            .filter(|b| b.count() > 0)
            .map(|b| (b.right(), b.count()))
            .collect::<Vec<_>>();
        json!({
            "success": successes, "errors": errors,
            "success_per_sec": successes as f64 / elapsed.as_secs_f64(),
            "success_p50_us": (successes != 0).then(|| self.success.percentile(0.50)),
            "success_p95_us": (successes != 0).then(|| self.success.percentile(0.95)),
            "success_p99_us": (successes != 0).then(|| self.success.percentile(0.99)),
            "error_p99_us": (errors != 0).then(|| self.errors.percentile(0.99)),
            "success_buckets_us": buckets,
        })
    }
}

#[derive(Default)]
struct Window {
    databases: OpStats,
    tables: OpStats,
    groups: OpStats,
    tables_not_issued: u64,
}

impl Window {
    fn merge(&mut self, other: &Self) {
        self.databases.merge(&other.databases);
        self.tables.merge(&other.tables);
        self.groups.merge(&other.groups);
        self.tables_not_issued += other.tables_not_issued;
    }

    fn report(&self, elapsed: Duration) -> serde_json::Value {
        json!({
            "elapsed_secs": elapsed.as_secs_f64(),
            "database": self.databases.report(elapsed),
            "table": self.tables.report(elapsed),
            "group": self.groups.report(elapsed),
            "tables_not_issued": self.tables_not_issued,
        })
    }
}

struct Run {
    params: Params,
    tenant: Tenant,
    schema: Arc<TableSchema>,
    targets: Vec<(String, DatabaseId)>,
    client_count: u64,
    operations: u64,
    start: Instant,
    duration: Option<Duration>,
    windows: Mutex<BTreeMap<u64, Window>>,
}

impl Run {
    fn expired(&self) -> bool {
        self.duration.is_some_and(|d| self.start.elapsed() >= d)
    }

    fn record(&self, update: impl FnOnce(&mut Window)) {
        let mut windows = self.windows.lock().unwrap();
        update(windows.entry(self.start.elapsed().as_secs()).or_default());
    }

    async fn create_db(&self, client: &MetaStore, name: &str) -> Option<DatabaseId> {
        let start = Instant::now();
        let result = client
            .create_database(CreateDatabaseReq {
                override_existing: false,
                catalog_name: None,
                name_ident: DatabaseNameIdent::new(&self.tenant, name),
                meta: Default::default(),
            })
            .await;
        let elapsed = start.elapsed();
        let id = match result {
            Ok(reply) if reply.created => Some(reply.db_id),
            Ok(_) => {
                eprintln!("ddl_error database {name}: already exists");
                None
            }
            Err(e) => {
                eprintln!("ddl_error database {name}: {e:?}");
                None
            }
        };
        self.record(|w| w.databases.record(elapsed, id.is_some()));
        id
    }

    async fn create_table(
        &self,
        client: &MetaStore,
        db: &str,
        db_id: &DatabaseId,
        name: String,
    ) -> bool {
        let start = Instant::now();
        let now = Utc::now();
        let meta = TableMeta {
            schema: self.schema.clone(),
            engine: "FUSE".to_string(),
            created_on: now,
            updated_on: now,
            // FUSE derives the S3 table prefix from this option and its table ID.
            options: BTreeMap::from([("database_id".to_string(), db_id.db_id.to_string())]),
            ..TableMeta::default()
        };
        let result = client
            .create_table(CreateTableReq {
                create_option: CreateOption::Create,
                catalog_name: None,
                name_ident: TableNameIdent {
                    tenant: self.tenant.clone(),
                    db_name: db.to_string(),
                    table_name: name.clone(),
                },
                table_meta: meta,
                source_table_option: None,
                as_dropped: false,
                clone: None,
                materialized_view: None,
                table_properties: None,
                table_partition: None,
            })
            .await;
        let elapsed = start.elapsed();
        let ok = match result {
            Ok(reply) if reply.new_table => true,
            Ok(_) => {
                eprintln!("ddl_error table {db}.{name}: already exists");
                false
            }
            Err(e) => {
                eprintln!("ddl_error table {db}.{name}: {e:?}");
                false
            }
        };
        self.record(|w| w.tables.record(elapsed, ok));
        ok
    }

    async fn worker(&self, client: &MetaStore, worker: u64) {
        for i in 0..self.operations {
            if self.expired() {
                break;
            }
            let index = i * self.client_count + worker;
            if self.params.mode == Mode::Table {
                let count = self.targets.len() as u64;
                let target = if self.params.shared_databases {
                    (i % count + worker % count) % count
                } else {
                    // First `count % client_count` workers have one extra DB in their shard.
                    let shard_size = (count - 1 - worker) / self.client_count + 1;
                    worker + i % shard_size * self.client_count
                };
                let (db, id) = &self.targets[target as usize];
                self.create_table(
                    client,
                    db,
                    id,
                    format!("ddl_{}_t_{index}", self.params.namespace),
                )
                .await;
                continue;
            }
            if self.params.databases != 0 && index >= self.params.databases {
                break;
            }
            let start = Instant::now();
            let name = database_name(&self.params.namespace, index);
            let id = self.create_db(client, &name).await;
            if self.params.mode == Mode::Mixed {
                let count = self.params.tables_in_db(index);
                let mut issued = 0;
                let mut ok = true;
                if let Some(id) = id {
                    for table in 0..count {
                        if self.expired() {
                            break;
                        }
                        issued += 1;
                        ok &= self
                            .create_table(client, &name, &id, format!("t_{table}"))
                            .await;
                    }
                }
                self.record(|w| {
                    w.groups.record(start.elapsed(), ok && issued == count);
                    w.tables_not_issued += count - issued;
                });
            }
        }
    }
}

pub(super) async fn run(
    config: &Config,
    clients: Vec<MetaStore>,
    params: Params,
) -> anyhow::Result<()> {
    params.validate(config)?;
    let tenant = Tenant::new_literal(&params.tenant);
    let mut targets = Vec::new();
    if matches!(params.mode, Mode::Table | Mode::Count) {
        let dbs = clients[0]
            .list_databases(ListDatabaseReq {
                tenant: tenant.clone(),
            })
            .await?;
        if params.mode == Mode::Count {
            return count(
                &clients,
                &tenant,
                dbs,
                config.client as usize,
                &params.namespace,
            )
            .await;
        }
        let mut ids = dbs
            .iter()
            .map(|db| (db.name_ident.database_name(), db.database_id))
            .collect::<BTreeMap<_, _>>();
        let seed = params.seed_namespace.as_deref().unwrap();
        for index in 0..params.databases {
            let name = database_name(seed, index);
            let id = ids
                .remove(name.as_str())
                .with_context(|| format!("missing seed database {name}"))?;
            targets.push((name, id));
        }
    }
    let schema = schema();
    let started_at = SystemTime::now().duration_since(UNIX_EPOCH)?.as_secs_f64();
    let start = Instant::now();
    let run = Arc::new(Run {
        params,
        tenant,
        schema,
        targets,
        client_count: config.client,
        operations: config.number,
        start,
        duration: (config.run_secs > 0).then(|| Duration::from_secs(config.run_secs)),
        windows: Mutex::default(),
    });
    let workers = (0..config.client)
        .map(|worker| {
            let run = run.clone();
            let client = clients[worker as usize % clients.len()].clone();
            spawn(async move { run.worker(&client, worker).await })
        })
        .collect::<Vec<_>>();
    for worker in workers {
        worker.await?;
    }
    let elapsed = run.start.elapsed();
    let mut summary = Window::default();
    for (sec, window) in run.windows.lock().unwrap().iter() {
        summary.merge(window);
        let width = (elapsed - Duration::from_secs(*sec)).min(Duration::from_secs(1));
        println!("ddl_window {sec} {}", window.report(width));
    }
    let mut report = summary.report(elapsed);
    report["started_at_unix"] = json!(started_at);
    println!("ddl_summary {report}");
    if run.params.mode == Mode::Mixed && config.run_secs == 0 {
        ensure!(
            summary.groups.errors.total() == 0,
            "mixed fill did not complete cleanly"
        );
    }
    Ok(())
}

async fn count(
    clients: &[MetaStore],
    tenant: &Tenant,
    dbs: Vec<Arc<databend_common_meta_app::schema::DatabaseInfo>>,
    concurrency: usize,
    namespace: &str,
) -> anyhow::Result<()> {
    let prefix = format!("ddl_{namespace}_db_");
    let checks = futures::stream::iter(dbs.iter().enumerate())
        .map(|(i, db)| {
            let client = &clients[i % clients.len()];
            let in_seed = db.name_ident.database_name().starts_with(&prefix);
            async move {
                let tables = client
                    .list_tables(ListTableReq::new(tenant, db.database_id))
                    .await?;
                let mut active = tables
                    .iter()
                    .filter(|(_, _, meta)| meta.data.drop_on.is_none());
                if i % 1000 == 0
                    && let Some((name, id, _)) = active.clone().next()
                {
                    let table = client
                        .get_table(GetTableReq::new(
                            tenant,
                            db.name_ident.database_name(),
                            name,
                        ))
                        .await?;
                    ensure!(table.ident.table_id == id.table_id, "sampled ID mismatch");
                }
                Ok::<_, anyhow::Error>((in_seed, active.by_ref().count()))
            }
        })
        .buffer_unordered(concurrency);
    futures::pin_mut!(checks);
    let mut tables = 0;
    let mut seed_distribution = BTreeMap::new();
    while let Some((in_seed, count)) = checks.try_next().await? {
        tables += count;
        if in_seed {
            *seed_distribution.entry(count).or_insert(0_u64) += 1;
        }
    }
    println!(
        "ddl_count {}",
        json!({"databases": dbs.len(), "tables": tables, "seed_tables_per_database": seed_distribution})
    );
    Ok(())
}
