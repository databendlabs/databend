#!/usr/bin/env python3
"""Measure one Meta DDL point on a dedicated cluster restored from a benchmark seed."""

import argparse
import json
import re
import subprocess
import time
from pathlib import Path


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--metabench", type=Path, default=Path("target/release/databend-metabench")
    )
    parser.add_argument(
        "--endpoints",
        required=True,
        help="comma-separated gRPC endpoints for the test cluster",
    )
    parser.add_argument("--tenant", required=True)
    parser.add_argument(
        "--namespace", required=True, help="unique to this measured point"
    )
    parser.add_argument("--seed-namespace", default="seed")
    parser.add_argument("--expected-databases", type=int, required=True)
    parser.add_argument("--expected-tables", type=int, required=True)
    parser.add_argument(
        "--mode", choices=("database", "table", "mixed", "hot1", "hot10"), required=True
    )
    parser.add_argument("--clients", type=int, required=True)
    parser.add_argument("--pool", type=int, default=16)
    parser.add_argument("--seconds", type=int, default=90)
    parser.add_argument(
        "--growth-percent",
        type=int,
        default=5,
        help="limit on attempted growth of either object count",
    )
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    if not (
        0 < args.clients
        and 0 < args.pool
        and 0 < args.seconds
        and 0 < args.expected_databases
        and 0 < args.expected_tables
        and 0 < args.growth_percent <= 100
    ):
        parser.error("invalid clients, pool, seconds, seed size or growth percent")
    if (
        not re.fullmatch(r"[a-zA-Z0-9_]+", args.namespace)
        or args.namespace == args.seed_namespace
    ):
        parser.error("use a fresh alphanumeric or underscore namespace")

    db_budget = args.expected_databases * args.growth_percent // 100
    table_budget = args.expected_tables * args.growth_percent // 100
    max_per_round = {
        "database": db_budget,
        "mixed": min(db_budget, table_budget // 30),
    }.get(args.mode, table_budget)
    if max_per_round < args.clients:
        parser.error("growth budget must allow at least one iteration per client")
    number = max_per_round // args.clients
    binary = args.metabench.resolve(strict=True)
    output = args.output.resolve()
    output.mkdir(parents=True, exist_ok=False)

    def invoke(label, mode, clients, *, number=1, seconds=0, **extra):
        params = {
            "mode": mode,
            "tenant": args.tenant,
            "namespace": args.seed_namespace if mode == "count" else args.namespace,
            **extra,
        }
        command = [
            str(binary),
            "--grpc-api-address",
            args.endpoints,
            "--rpc",
            f"ddl:{json.dumps(params, separators=(',', ':'))}",
            "--client",
            str(clients),
            "--client-pool-size",
            str(min(clients, args.pool)),
            "--number",
            str(number),
            "--run-secs",
            str(seconds),
            "--log-level",
            "warn",
        ]
        path = output / f"{label}.log"
        started_at = time.time()
        with path.open("w") as raw:
            subprocess.run(
                command,
                cwd=output,
                stdout=raw,
                stderr=subprocess.STDOUT,
                check=True,
                timeout=(seconds + 120 if seconds else 3600),
            )
        marker = "ddl_count " if mode == "count" else "ddl_summary "
        with path.open() as raw:
            result = next(
                json.loads(line[len(marker) :])
                for line in raw
                if line.startswith(marker)
            )
        return result, started_at

    workers_for_count = min(32, args.expected_databases)
    before, _ = invoke("before", "count", workers_for_count)
    if (before["databases"], before["tables"]) != (
        args.expected_databases,
        args.expected_tables,
    ):
        raise SystemExit(f"refusing to write: mismatched baseline counts: {before}")

    if args.mode == "mixed":
        mode, extra = "mixed", {"tables_per_database": 25, "table_count_spread": 5}
    elif args.mode == "database":
        mode, extra = "database", {}
    else:
        hot = {"hot1": 1, "hot10": 10}.get(args.mode)
        mode, extra = (
            "table",
            {
                "seed_namespace": args.seed_namespace,
                "shared_databases": hot is not None,
                "databases": hot or args.expected_databases,
            },
        )
    result, started_at = invoke(
        "workload", mode, args.clients, number=number, seconds=args.seconds, **extra
    )
    after, _ = invoke("after", "count", workers_for_count)
    for op in ("database", "table"):
        key = "databases" if op == "database" else "tables"
        result[op]["visible_growth"] = after[key] - before[key]
        result[op]["growth_minus_acknowledged"] = (
            result[op]["visible_growth"] - result[op]["success"]
        )
    document = {
        "mode": args.mode,
        "clients": args.clients,
        "pool": min(args.pool, args.clients),
        "target_seconds": args.seconds,
        "number_per_worker": number,
        "started_at_unix": started_at,
        "before": before,
        "after": after,
        "result": result,
    }
    summary = json.dumps(document, indent=2) + "\n"
    (output / "summary.json").write_text(summary)
    print(summary, end="")


if __name__ == "__main__":
    main()
