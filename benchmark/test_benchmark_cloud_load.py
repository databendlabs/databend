#!/usr/bin/env python3
"""Unit tests for parallel load benchmark execution in benchmark_cloud_load.py."""

from pathlib import Path
import subprocess
import sys
import tempfile
import threading
import unittest

sys.path.insert(0, str(Path(__file__).resolve().parent))
import benchmark_cloud_load as bcl


class FakeRunner:
    log_lock = threading.Lock()
    events = []
    timings_by_sql = {}

    def __init__(self) -> None:
        self.dsn = ""

    def set_dsn(self, dsn: str) -> None:
        self.dsn = dsn

    def run(self, args=None, *, sql=None, capture_output=False):
        args = args or []
        with self.log_lock:
            self.events.append((self.dsn, tuple(args), sql))
        if "--time=server" in args:
            t = self.timings_by_sql[sql]
            return subprocess.CompletedProcess(["bendsql"], 0, stdout=f"{t}\n", stderr="")
        return subprocess.CompletedProcess(["bendsql"], 0, stdout="Running\n", stderr="")


class TestBenchmarkCloudLoad(unittest.TestCase):
    def setUp(self) -> None:
        FakeRunner.events = []
        FakeRunner.timings_by_sql = {}

    def _config(self, tries: int = 1) -> bcl.BenchmarkConfig:
        return bcl.BenchmarkConfig(
            benchmark_id="12345",
            dataset="load",
            size="Small",
            cache_size="0",
            version="v1.2.999-nightly",
            database="load_test_12345",
            tries=tries,
            user="u",
            password="p",
            gateway="gw.example.com",
            warehouse="benchmark-12345",
            source="release",
            source_id="v1.2.999-nightly",
            sha="deadbeef",
        )

    def test_query_warehouses_naming(self) -> None:
        self.assertEqual(bcl.query_warehouses("benchmark-1", 1), ["benchmark-1"])
        self.assertEqual(
            bcl.query_warehouses("benchmark-1", 3),
            ["benchmark-1-q0", "benchmark-1-q1", "benchmark-1-q2"],
        )

    def test_load_config_defaults_to_unique_temp_database(self) -> None:
        saved = dict(bcl.os.environ)
        try:
            bcl.os.environ.pop("BENCHMARK_DATABASE", None)
            bcl.os.environ.update(
                {
                    "BENCHMARK_ID": "98765",
                    "BENCHMARK_DATASET": "load",
                    "BENCHMARK_VERSION": "v1.2.999-nightly",
                    "CLOUD_USER": "u",
                    "CLOUD_PASSWORD": "p",
                    "CLOUD_GATEWAY": "gw.example.com",
                }
            )
            cfg = bcl.load_config()
            self.assertEqual(cfg.database, "load_test_98765")
        finally:
            bcl.os.environ.clear()
            bcl.os.environ.update(saved)

    def test_parallel_load_preserves_query_order_and_cleans_up_warehouses(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            qdir = Path(tmp)
            q_files = []
            for idx, latency in [(0, 41.58), (1, 534.13), (2, 465.33)]:
                p = qdir / f"0{idx}.sql"
                sql = f"COPY INTO hits_{idx};"
                p.write_text(sql, encoding="utf-8")
                FakeRunner.timings_by_sql[sql] = latency
                q_files.append(p)

            waited = []
            wait_lock = threading.Lock()

            def fake_wait(_runner, wh: str) -> None:
                with wait_lock:
                    waited.append(wh)

            results, values = bcl.execute_load_queries(
                self._config(tries=1),
                q_files,
                analyze_sql=qdir / "analyze.sql",
                runner_factory=FakeRunner,
                wait_fn=fake_wait,
            )

            self.assertEqual(
                results,
                [
                    [41.58, 41.58, 41.58],
                    [534.13, 534.13, 534.13],
                    [465.33, 465.33, 465.33],
                ],
            )
            self.assertEqual(
                values,
                {
                    "Q0": [41.58, 41.58, 41.58],
                    "Q1": [534.13, 534.13, 534.13],
                    "Q2": [465.33, 465.33, 465.33],
                },
            )
            self.assertCountEqual(
                waited,
                ["benchmark-12345-q0", "benchmark-12345-q1", "benchmark-12345-q2"],
            )

            sqls = [sql for _, _, sql in FakeRunner.events if sql]
            create_db_calls = [s for s in sqls if s.startswith("CREATE DATABASE ")]
            self.assertEqual(create_db_calls, ["CREATE DATABASE load_test_12345;"])
            for wh in ["benchmark-12345-q0", "benchmark-12345-q1", "benchmark-12345-q2"]:
                self.assertTrue(
                    any(f"CREATE WAREHOUSE '{wh}'" in s for s in sqls),
                    f"missing CREATE WAREHOUSE for {wh}",
                )
                self.assertTrue(
                    any(f"DROP WAREHOUSE IF EXISTS '{wh}'" in s for s in sqls),
                    f"missing DROP WAREHOUSE for {wh}",
                )
            self.assertIn("DROP DATABASE IF EXISTS load_test_12345;", sqls)

    def test_does_not_drop_preexisting_database_when_create_fails(self) -> None:
        class ExistingDbRunner(FakeRunner):
            def run(self, args=None, *, sql=None, capture_output=False):
                if sql and sql.startswith("CREATE DATABASE "):
                    raise subprocess.CalledProcessError(1, ["bendsql"], stderr="exists")
                return super().run(args, sql=sql, capture_output=capture_output)

        with tempfile.TemporaryDirectory() as tmp:
            q_file = Path(tmp) / "00.sql"
            q_file.write_text("COPY INTO hits_0;", encoding="utf-8")
            with self.assertRaises(subprocess.CalledProcessError):
                bcl.execute_load_queries(
                    self._config(tries=1),
                    [q_file],
                    runner_factory=ExistingDbRunner,
                    wait_fn=lambda _r, _w: None,
                )
            sqls = [sql for _, _, sql in ExistingDbRunner.events if sql]
            self.assertFalse(any(s.startswith("DROP DATABASE") for s in sqls))
            self.assertTrue(any("DROP WAREHOUSE IF EXISTS 'benchmark-12345'" in s for s in sqls))


if __name__ == "__main__":
    unittest.main()
