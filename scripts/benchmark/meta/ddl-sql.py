#!/usr/bin/env python3
"""Run one closed-loop SQL DDL measurement on an isolated Databend Query."""

import argparse
import json
import math
import os
import re
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--mode", choices=("database", "table", "mixed"), required=True)
    parser.add_argument("--namespace", required=True)
    parser.add_argument("--seed-namespace", default="seed")
    parser.add_argument("--seed-databases", type=int, default=100_000)
    parser.add_argument("--clients", type=int, required=True)
    parser.add_argument(
        "--number", type=int, required=True, help="maximum iterations per worker"
    )
    parser.add_argument("--seconds", type=float, default=60)
    parser.add_argument(
        "--output",
        type=Path,
        required=True,
        help="new directory for raw data and results",
    )
    args = parser.parse_args()
    dsn = os.environ.get("DDL_BENCH_SQL_DSN")
    if not dsn:
        parser.error("set DDL_BENCH_SQL_DSN to the isolated Query DSN")
    if not all(
        re.fullmatch(r"[a-z][a-z0-9_]*", n)
        for n in (args.namespace, args.seed_namespace)
    ):
        parser.error("namespaces must be lowercase SQL identifiers")
    if args.namespace == args.seed_namespace:
        parser.error("measurement namespace must differ from seed")
    if (
        args.clients < 1
        or args.number < 1
        or not math.isfinite(args.seconds)
        or args.seconds <= 0
    ):
        parser.error("clients, number and seconds must be positive")
    if args.mode == "table" and args.clients > args.seed_databases:
        parser.error("need at least one seed database per table worker")

    from databend_driver import BlockingDatabendClient

    args.output.mkdir(parents=True, exist_ok=False)
    anchor = 0.0
    started_at_unix = 0.0

    def start():
        nonlocal anchor, started_at_unix
        started_at_unix = time.time()
        anchor = time.monotonic()

    gate = threading.Barrier(args.clients, action=start, timeout=60)

    def worker(worker_id):
        try:
            client = BlockingDatabendClient(dsn)
            cursor = client.cursor()
            cursor.execute("SELECT 1")
            cursor.fetchall()
            gate.wait()
        except threading.BrokenBarrierError:
            raise
        except Exception as exc:
            gate.abort()
            # Driver connection errors can include DSN details.
            raise RuntimeError(
                f"SQL worker {worker_id} failed to warm up ({type(exc).__name__})"
            ) from None
        deadline = anchor + args.seconds
        rows = []
        skipped = 0
        completed = 0

        def execute(operation, target, statement):
            begin = time.monotonic()
            error = None
            try:
                cursor.execute(statement)
            except Exception as exc:
                # Do not log connection strings from exception messages.
                error = {"type": type(exc).__name__, "code": getattr(exc, "code", None)}
            end = time.monotonic()
            rows.append(
                {
                    "op": operation,
                    "object": target,
                    "elapsed_us": round((end - begin) * 1e6),
                    "completed_at_secs": end - anchor,
                    "error": error,
                }
            )
            return error is None

        def create_table(db, name):
            target = f"{db}.{name}"
            return execute(
                "table",
                target,
                f"CREATE TABLE {target} (id BIGINT UNSIGNED NOT NULL, "
                "payload STRING NOT NULL) ENGINE=FUSE",
            )

        try:
            for index in range(args.number):
                if time.monotonic() >= deadline:
                    break
                operation = index * args.clients + worker_id
                if args.mode == "table":
                    shard = (args.seed_databases - 1 - worker_id) // args.clients + 1
                    db_index = worker_id + (index % shard) * args.clients
                    create_table(
                        f"ddl_{args.seed_namespace}_db_{db_index}",
                        f"ddl_{args.namespace}_t_{operation}",
                    )
                    continue
                db = f"ddl_{args.namespace}_db_{operation}"
                ok = execute("database", db, f"CREATE DATABASE {db}")
                if args.mode == "mixed":
                    delta = (operation // 2) % 6
                    count = 25 + (delta if operation % 2 else -delta)
                    issued = 0
                    if ok:
                        for table in range(count):
                            if time.monotonic() >= deadline:
                                break
                            issued += 1
                            ok = create_table(db, f"t_{table}") and ok
                    completed += int(ok and issued == count)
                    skipped += count - issued
        finally:
            cursor.close()
        return rows, completed, skipped

    with ThreadPoolExecutor(max_workers=args.clients) as pool:
        results = list(pool.map(worker, range(args.clients)))
    rows = [row for result in results for row in result[0]]
    elapsed = max((row["completed_at_secs"] for row in rows), default=0)
    summary = {
        "started_at_unix": started_at_unix,
        "elapsed_secs": elapsed,
        "groups_completed": sum(result[1] for result in results),
        "tables_not_issued": sum(result[2] for result in results),
    }
    for op in ("database", "table"):
        samples = sorted(
            row["elapsed_us"]
            for row in rows
            if row["op"] == op and row["error"] is None
        )
        summary[op] = {
            "success": len(samples),
            "errors": sum(row["op"] == op and row["error"] is not None for row in rows),
            "success_per_sec": len(samples) / elapsed if elapsed else 0,
        }
        for percentile in (50, 95, 99):
            summary[op][f"success_p{percentile}_us"] = (
                samples[math.ceil(len(samples) * percentile / 100) - 1]
                if samples
                else None
            )
    with (args.output / "operations.jsonl").open("w") as output:
        for row in rows:
            print(json.dumps(row, default=str), file=output)
    rendered = json.dumps(summary, indent=2) + "\n"
    (args.output / "summary.json").write_text(rendered)
    print(rendered, end="")


if __name__ == "__main__":
    main()
