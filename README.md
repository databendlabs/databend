<div align="center">
  <img src="https://github.com/user-attachments/assets/4c288d5c-9365-44f7-8cde-b2c7ebe15622" alt="Databend" width="100%" />

  <h3>Cloud-Native Analytics & Search Warehouse for AI Agents and BI</h3>

  <p>
    Open-source, Rust-powered data warehouse on object storage.<br>
    One engine for <strong>SQL analytics</strong>, <strong>hybrid search</strong>, and <strong>incremental ETL</strong> — with zero-copy sandboxes and full SQL auditability.
  </p>

  <p>
    <a href="https://app.databend.com/">Databend Cloud</a> ·
    <a href="#quick-start">Quick Start</a> ·
    <a href="#use-cases">Use Cases</a> ·
    <a href="#benchmarks">Benchmarks</a> ·
    <a href="https://docs.databend.com/guides">Documentation</a> ·
    <a href="https://docs.databend.com/llms.txt">llms.txt</a> ·
    <a href="https://link.databend.com/join-slack">Slack</a>
  </p>

  <p>
    <a href="https://github.com/databendlabs/databend/actions/workflows/release.yml"><img src="https://img.shields.io/github/actions/workflow/status/databendlabs/databend/release.yml?branch=main" alt="Build" /></a>
    <a href="https://github.com/databendlabs/databend/releases"><img src="https://img.shields.io/github/v/release/databendlabs/databend" alt="Release" /></a>
    <img src="https://img.shields.io/badge/Platform-Linux%20%7C%20macOS%20%7C%20ARM64-2ea44f" alt="Platform" />
    <a href="LICENSING.md"><img src="https://img.shields.io/badge/License-Apache--2.0-blue" alt="License" /></a>
  </p>
</div>

---

## Core Capabilities

Databend replaces separate OLAP, search, and ETL clusters with a single stateless Rust compute layer over shared object storage (S3, GCS, Azure, OSS, MinIO) and open formats (Parquet, ORC, Apache Iceberg, Paimon).

| Capability | What It Provides |
| :--- | :--- |
| **[Analytics & Hybrid Search](https://docs.databend.com/guides/query)** | Vectorized MPP SQL, BM25 full-text search, HNSW vector search, `VARIANT` JSON, and Geo on one copy of data. |
| **[Built-in Incremental ETL](https://docs.databend.com/guides/pipelines)** | Bulk ingestion (`Stage` + `COPY INTO`) and transactional change pipelines (`Stream` + `Task` + `Dynamic Table`) without external orchestrators. |
| **[Zero-Copy Agent Sandboxes](https://docs.databend.com/guides/data-management/zero-copy-clone)** | Instant `CREATE TABLE ... CLONE`, atomic `SWAP WITH` promotion, and Time Travel (`AT`) so agents test mutations without touching production. |
| **[Security & SQL Auditability](https://docs.databend.com/guides/security)** | RBAC, clone-inherited column masking and row policies, OS-sandboxed Python UDFs with SQL egress rules, and `system_history` audit logs. |

![Databend Architecture](https://github.com/user-attachments/assets/288dea8d-0243-4c45-8d18-d4d402b08075)

## Use Cases

Production workloads running on Databend ([All Use Cases →](https://www.databend.com/use-cases/)):

| Workload | Scale & Pattern |
| :--- | :--- |
| **[Agent Traces & AI](https://www.databend.com/solutions/agent-trace/)** | **TB/hour** ingest · **10B+ events/day** for model evals |
| **[Real-Time Analytics](https://www.databend.com/solutions/real-time-analytics/)** | **100B+ rows/month** via built-in `Stream` + `Task` |
| **[Observability](https://www.databend.com/solutions/observability/)** | **100K+ rows/s** logs & traces with SQL + BM25 search |
| **[Data Warehousing](https://www.databend.com/solutions/data-warehousing/)** | **Multi-PB** lakehouse tables over Parquet & Iceberg |

**Industries**: [Gaming](https://www.databend.com/solutions/gaming/) · [Cybersecurity](https://www.databend.com/solutions/cybersecurity/) · [Financial Services](https://www.databend.com/solutions/banking/) · [Crypto & Web3](https://www.databend.com/solutions/crypto/) · [E-Commerce](https://www.databend.com/solutions/e-commerce/)

## Benchmarks

Reproducible results on Databend Cloud with default settings (full SQL included on each page):

| Workload | Result |
| :--- | :--- |
| [TPC-H SF100 vs. Snowflake](https://docs.databend.com/guides/benchmark/tpch) | **1.25× faster**, **~60% lower** query cost |
| [Data Ingestion vs. Snowflake](https://docs.databend.com/guides/benchmark/data-ingest) | **5.15× faster**, **91% lower** cost (ClickBench 76 GB) |
| [Vector & Full-Text Search (10M docs)](https://docs.databend.com/guides/benchmark/search-vector) | Vector p50 **41 ms** · Full-text p50 **35 ms** |
| [TPC-H SF1000 (1 TB / 6B rows) Scaling](https://docs.databend.com/guides/benchmark/tpch-sf1000) | **3.34× faster** on Large vs. Small warehouse (22 queries in 161.8 s) |

## Quick Start

- **Databend Cloud (Serverless)** — `<500 ms` cold start with `$200` free credits: [Start Free →](https://app.databend.com/) · [Cloud Guide](https://docs.databend.com/guides/cloud)
- **Self-Hosted** — Launch with Docker and connect via [BendSQL](https://docs.databend.com/guides/connect/bendsql) ([Docker Options](docker/README.md) · [Self-Hosted Guide](https://docs.databend.com/guides/self-hosted)):

```bash
docker run -d -p 127.0.0.1:8000:8000 datafuselabs/databend
bendsql -u root
```

## Ecosystem & Integrations

- **AI Agents**: [MCP Server & Safe Mode](https://docs.databend.com/guides/ai-agents/mcp-integration) · [Agent Skills](https://docs.databend.com/guides/ai-agents/agent-skills) · [Cloud API](https://docs.databend.com/guides/ai-agents/cloud-api) · [External Arrow Flight UDFs](https://docs.databend.com/guides/ai-agents/external-functions) · [`llms.txt`](https://docs.databend.com/llms.txt)
- **Clients & Drivers**: [BendSQL CLI](https://docs.databend.com/guides/connect/bendsql) · [Python](https://docs.databend.com/developer/drivers/python) · [Go](https://docs.databend.com/developer/drivers/golang) · [Rust](https://docs.databend.com/developer/drivers/rust) · [Java / JDBC](https://docs.databend.com/developer/drivers/jdbc) · [Node.js](https://docs.databend.com/developer/drivers/nodejs) · [HTTP Query API](https://docs.databend.com/guides/connect/http-api)
- **Data & BI Tools**: Kafka · dbt · Airbyte · Airflow · Debezium · Flink CDC · Vector · Grafana · Metabase · Superset · Tableau ([All Integrations →](https://docs.databend.com/integrations))

## Contributing & License

- **Contributing**: See [AI_POLICY.md](AI_POLICY.md) and [AGENTS.md](AGENTS.md). AI-assisted PRs are welcome; a responsible human must review every line of the diff. Contributors are recorded in `system.contributors`.
- **Community**: [Issues](https://github.com/databendlabs/databend/issues) · [Releases](https://github.com/databendlabs/databend/releases) · [Slack](https://link.databend.com/join-slack) · [X (@DatabendLabs)](https://x.com/DatabendLabs)
- **License**: Core engine and `*-oss` binaries are [Apache 2.0](LICENSE); enterprise modules under `ee/` are [Elastic 2.0](licenses/Elastic.txt). See [LICENSING.md](LICENSING.md) and [Licensing FAQ](https://docs.databend.com/guides/self-hosted/editions/enterprise/license).
