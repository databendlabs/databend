#!/usr/bin/env python3
"""Databend Cloud load benchmark runner backed by bendsql."""

from concurrent.futures import ThreadPoolExecutor
from dataclasses import asdict, dataclass
from datetime import datetime, timezone
import json
import logging
import os
from pathlib import Path
import shutil
import subprocess
import sys
import threading
import time
from typing import Dict, List, Optional, Tuple

logging.basicConfig(level=logging.INFO, format="%(message)s")
logger = logging.getLogger(__name__)


@dataclass
class BenchmarkConfig:
    benchmark_id: str
    dataset: str
    size: str
    cache_size: str
    version: str
    database: str
    tries: int
    user: str
    password: str
    gateway: str
    warehouse: str
    source: str
    source_id: str
    sha: str


@dataclass
class ResultRecord:
    date: str
    dataset: str
    database: str
    version: str
    warehouse: str
    machine: str
    tags: List[str]
    result: List[List[float]]
    values: Dict[str, List[float]]
    run_id: str
    size: str
    tries: int
    storage: str
    cache_size: str
    load_time: Optional[float] = None
    data_size: Optional[int] = None
    system: Optional[str] = None
    comment: Optional[str] = None


class BendSQLRunner:
    def __init__(self) -> None:
        self._env = os.environ.copy()

    def set_dsn(self, dsn: str) -> None:
        self._env["BENDSQL_DSN"] = dsn
        logger.debug("Using DSN: %s", dsn)

    def run(
        self,
        args: Optional[List[str]] = None,
        *,
        sql: Optional[str] = None,
        capture_output: bool = False,
    ) -> subprocess.CompletedProcess:
        command = ["bendsql"] + (args or [])
        logger.debug("Running command: %s", " ".join(command))
        try:
            result = subprocess.run(
                command,
                input=sql,
                text=True,
                env=self._env,
                capture_output=True,  # Always capture output
                check=True,
            )
            # If not capturing output, print it to stdout/stderr
            if not capture_output:
                if result.stdout:
                    print(result.stdout, end="", file=sys.stdout, flush=True)
                if result.stderr:
                    print(result.stderr, end="", file=sys.stderr, flush=True)
            return result
        except subprocess.CalledProcessError as exc:  # pragma: no cover - passthrough
            stdout = exc.stdout.strip() if exc.stdout else ""
            stderr = exc.stderr.strip() if exc.stderr else ""
            logger.error("bendsql failed: %s", stderr or stdout)
            raise


def load_config() -> BenchmarkConfig:
    benchmark_id = os.environ.get("BENCHMARK_ID", str(int(time.time())))
    dataset = os.environ.get("BENCHMARK_DATASET", "load")
    size = os.environ.get("BENCHMARK_SIZE", "Small")
    raw_cache_size = os.environ.get("BENCHMARK_CACHE_SIZE", "")
    cache_size = raw_cache_size.strip() or "0"
    version = os.environ.get("BENCHMARK_VERSION", "")
    raw_database = os.environ.get("BENCHMARK_DATABASE", "").strip()
    database = raw_database or f"load_test_{benchmark_id}"
    tries_raw = os.environ.get("BENCHMARK_TRIES", "3")
    source = os.environ.get("BENCHMARK_SOURCE", "")
    source_id = os.environ.get("BENCHMARK_SOURCE_ID", "")
    sha = os.environ.get("BENCHMARK_SHA", "")

    if dataset != "load":
        logger.error("benchmark_cloud_load.py only supports BENCHMARK_DATASET=load")
        sys.exit(1)
    if not version:
        logger.error("Please set BENCHMARK_VERSION to run the benchmark.")
        sys.exit(1)

    try:
        tries = int(tries_raw)
    except ValueError:
        logger.error("BENCHMARK_TRIES must be an integer, got %s", tries_raw)
        sys.exit(1)

    if not 1 <= tries <= 3:
        logger.error("BENCHMARK_TRIES must be between 1 and 3, got %s", tries)
        sys.exit(1)

    user = os.environ.get("CLOUD_USER", "")
    password = os.environ.get("CLOUD_PASSWORD", "")
    gateway = os.environ.get("CLOUD_GATEWAY", "")
    warehouse = os.environ.get("CLOUD_WAREHOUSE", f"benchmark-{benchmark_id}")

    if not user or not password or not gateway:
        logger.error(
            "Please set CLOUD_USER, CLOUD_PASSWORD and CLOUD_GATEWAY to run the benchmark.",
        )
        sys.exit(1)

    return BenchmarkConfig(
        benchmark_id=benchmark_id,
        dataset=dataset,
        size=size,
        cache_size=cache_size,
        version=version,
        database=database,
        tries=tries,
        user=user,
        password=password,
        gateway=gateway,
        warehouse=warehouse,
        source=source,
        source_id=source_id,
        sha=sha,
    )


def ensure_dependencies() -> None:
    if not shutil.which("bendsql"):
        logger.error("bendsql is required but was not found in PATH.")
        sys.exit(1)
    logger.info("Checking script dependencies...")
    logger.info("bendsql version: %s", subprocess.check_output(["bendsql", "--version"]).decode().strip())


SIZE_MAPPING: Dict[str, str] = {
    "Small": "Small",
    "Large": "Large",
}


def build_dsn(
    config: BenchmarkConfig,
    *,
    database: Optional[str] = None,
    warehouse: Optional[str] = None,
    login_disable: bool = False,
) -> str:
    params = []
    if login_disable:
        params.append("login=disable")
    if warehouse:
        params.append(f"warehouse={warehouse}")
    query = f"?{'&'.join(params)}" if params else ""
    db_path = f"/{database}" if database else ""
    return f"databend://{config.user}:{config.password}@{config.gateway}:443{db_path}{query}"


def quote_literal(value: str) -> str:
    return value.replace("'", "''")


def query_warehouses(base_warehouse: str, num_queries: int) -> List[str]:
    if num_queries <= 1:
        return [base_warehouse]
    return [f"{base_warehouse}-q{idx}" for idx in range(num_queries)]


def wait_for_warehouse(runner: BendSQLRunner, warehouse: str, retries: int = 20, delay: int = 10) -> None:
    logger.info("Waiting for warehouse %s to be ready...", warehouse)
    for _ in range(retries + 1):
        completed = runner.run(
            ["--output", "csv"],
            sql=f"SHOW WAREHOUSES LIKE '{quote_literal(warehouse)}'",
            capture_output=True,
        )
        output = completed.stdout.strip()
        if output and "Running" in output:
            logger.info("Warehouse %s is running.", warehouse)
            return
        logger.info("Warehouse %s not ready yet. Sleeping %s seconds...", warehouse, delay)
        time.sleep(delay)
    logger.error("Failed to start warehouse %s in time.", warehouse)
    raise RuntimeError(f"Failed to start warehouse {warehouse} in time")


def execute_sql_file(runner: BendSQLRunner, path: Path) -> None:
    sql = path.read_text()
    if sql.strip():
        runner.run(sql=sql)


def parse_time_output(raw_value: str) -> Optional[float]:
    # --time=server outputs only the time value (e.g., "0.014")
    value = raw_value.strip()
    if not value:
        return None
    try:
        return float(value)
    except ValueError:
        return None


def run_timed_query(runner: BendSQLRunner, sql: str) -> Optional[float]:
    completed = runner.run(["--time=server"], sql=sql, capture_output=True)
    output = completed.stdout.strip()
    return parse_time_output(output)


def pad_attempts(values: List[float], target_size: int) -> None:
    if not values:
        return
    while len(values) < target_size:
        values.append(values[-1])


def write_result_files(script_dir: Path, record: ResultRecord) -> None:
    result_path = script_dir / "result.json"
    cache_suffix = f"-cache-{record.cache_size}" if record.cache_size else ""
    final_result_path = script_dir / f"result-{record.dataset}-cloud-{record.size}{cache_suffix}.json"
    ndjson_name = (
        f"result-{record.dataset}-cloud-{record.size}{cache_suffix}"
        f"-{record.run_id}.ndjson"
    )
    ndjson_path = script_dir / ndjson_name
    payload = {key: value for key, value in asdict(record).items() if value is not None}

    result_path.write_text(json.dumps(payload, indent=2) + "\n", encoding="utf-8")
    final_result_path.write_text(json.dumps(payload, indent=2) + "\n", encoding="utf-8")
    ndjson_path.write_text(json.dumps(payload) + "\n", encoding="utf-8")

    logger.info("Wrote JSON results to %s and %s", result_path, final_result_path)
    logger.info("Wrote NDJSON results to %s", ndjson_path)


def execute_load_queries(
    config: BenchmarkConfig,
    queries: List[Path],
    analyze_sql: Optional[Path] = None,
    runner_factory=BendSQLRunner,
    wait_fn=wait_for_warehouse,
) -> Tuple[List[List[float]], Dict[str, List[float]]]:
    """Run independent format load queries concurrently, each on an isolated warehouse of the
    configured size, then drop each warehouse immediately as its query completes."""
    warehouses = query_warehouses(config.warehouse, len(queries))
    db_lock = threading.Lock()
    db_state = {"created": False, "error": None}

    def ensure_database_initialized(warehouse: str) -> None:
        with db_lock:
            if db_state["error"] is not None:
                raise db_state["error"]
            if db_state["created"]:
                return
            try:
                init_runner = runner_factory()
                init_runner.set_dsn(build_dsn(config, warehouse=warehouse))
                logger.info("Creating database %s for load dataset...", config.database)
                # Plain CREATE DATABASE (under db_lock so only one worker runs it) fails fast if
                # BENCHMARK_DATABASE points to an existing database such as `default`, ensuring
                # cleanup never drops a pre-existing database.
                init_runner.run(
                    ["--database", "default"],
                    sql=f"CREATE DATABASE {config.database};",
                )
                db_state["created"] = True
                init_runner.set_dsn(
                    build_dsn(config, database=config.database, warehouse=warehouse)
                )
                logger.info("Checking session settings on %s...", warehouse)
                init_runner.run(
                    ["--output", "table"],
                    sql="select * from system.settings where value != default;",
                )
                if analyze_sql is not None and analyze_sql.exists():
                    logger.info("Analyze tables...")
                    execute_sql_file(init_runner, analyze_sql)
            except Exception as exc:
                db_state["error"] = exc
                raise

    def run_single_query(query_num: int, query_file: Path, warehouse: str) -> List[float]:
        control_runner = runner_factory()
        control_runner.set_dsn(build_dsn(config, warehouse="default", login_disable=True))
        wh_literal = quote_literal(warehouse)

        logger.info("Creating warehouse %s for Q%s (%s)...", warehouse, query_num, query_file.name)
        control_runner.run(sql=f"DROP WAREHOUSE IF EXISTS '{wh_literal}';")
        control_runner.run(
            sql=(
                f"CREATE WAREHOUSE '{wh_literal}' "
                f"WITH version='{config.version}' "
                f"warehouse_size='{config.size}' "
                f"cache_size={config.cache_size};"
            ),
        )
        try:
            wait_fn(control_runner, warehouse)
            ensure_database_initialized(warehouse)

            query_runner = runner_factory()
            query_runner.set_dsn(
                build_dsn(config, database=config.database, warehouse=warehouse)
            )
            logger.info("==> Running Q%s on %s: %s", query_num, warehouse, query_file)
            query_sql = query_file.read_text()
            timings: List[float] = []
            for attempt in range(1, config.tries + 1):
                try:
                    q_time = run_timed_query(query_runner, query_sql)
                except subprocess.CalledProcessError:
                    logger.error("Q%s[%s] failed", query_num, attempt)
                    continue
                if q_time is None:
                    logger.error("Q%s[%s] returned no timing info", query_num, attempt)
                    continue
                logger.info("Q%s[%s] succeeded in %.3f seconds", query_num, attempt, q_time)
                timings.append(round(q_time, 3))
            if config.tries < 3:
                pad_attempts(timings, 3)
            return timings
        finally:
            try:
                logger.info("Dropping warehouse %s...", warehouse)
                control_runner.run(sql=f"DROP WAREHOUSE IF EXISTS '{wh_literal}';")
            except Exception as exc:  # pragma: no cover - best-effort cleanup
                logger.error("Failed to drop warehouse %s: %s", warehouse, exc)

    cleanup_runner = runner_factory()
    cleanup_runner.set_dsn(build_dsn(config, warehouse="default", login_disable=True))
    try:
        with ThreadPoolExecutor(max_workers=max(1, len(queries))) as executor:
            futures = [
                executor.submit(run_single_query, idx, q_file, warehouses[idx])
                for idx, q_file in enumerate(queries)
            ]
            ordered_results = [future.result() for future in futures]
    finally:
        if db_state["created"]:
            try:
                logger.info("Dropping database %s...", config.database)
                cleanup_runner.run(sql=f"DROP DATABASE IF EXISTS {config.database};")
            except Exception as exc:  # pragma: no cover - best-effort cleanup
                logger.error("Failed to drop database %s: %s", config.database, exc)
        for warehouse in warehouses:
            wh_literal = quote_literal(warehouse)
            try:
                cleanup_runner.run(sql=f"DROP WAREHOUSE IF EXISTS '{wh_literal}';")
            except Exception:
                pass

    values = {f"Q{idx}": timings for idx, timings in enumerate(ordered_results)}
    return ordered_results, values


def main() -> None:
    config = load_config()
    ensure_dependencies()
    logger.info("#######################################################")
    logger.info("Running load benchmark for Databend Cloud with %s storage...", "S3")

    script_dir = Path(__file__).resolve().parent
    dataset_dir = script_dir / "load"
    if not dataset_dir.exists():
        logger.error("Dataset directory %s does not exist", dataset_dir)
        sys.exit(1)

    if config.size not in SIZE_MAPPING:
        logger.error("Unsupported benchmark size: %s", config.size)
        sys.exit(1)

    run_date = datetime.now(timezone.utc).strftime("%Y-%m-%d")
    tags = ["s3", f"cache-{config.cache_size}"]
    machine = SIZE_MAPPING[config.size]
    system: Optional[str] = None
    comment: Optional[str] = None
    if config.source and config.source_id:
        if config.source == "pr":
            system = f"Databend(PR#{config.source_id})"
        elif config.source == "release":
            system = f"Databend(Release@{config.source_id})"
        else:
            logger.error("Unsupported benchmark source: %s", config.source)
            sys.exit(1)
    elif config.source or config.source_id:
        logger.error("Both BENCHMARK_SOURCE and BENCHMARK_SOURCE_ID must be provided together.")
        sys.exit(1)
    if config.sha:
        comment = f"commit: {config.sha}"

    queries = sorted(dataset_dir.glob("queries/*.sql"))
    if not queries:
        logger.error("No queries found under %s", dataset_dir)
        sys.exit(1)

    record = ResultRecord(
        date=run_date,
        dataset=config.dataset,
        database=config.database,
        version=config.version,
        warehouse=config.warehouse,
        machine=machine,
        tags=tags,
        result=[],
        values={},
        run_id=config.benchmark_id,
        size=config.size,
        tries=config.tries,
        storage="s3",
        cache_size=config.cache_size,
        system=system,
        comment=comment,
    )

    try:
        record.result, record.values = execute_load_queries(
            config,
            queries,
            analyze_sql=dataset_dir / "analyze.sql",
        )
    finally:
        write_result_files(script_dir, record)


if __name__ == "__main__":
    main()
