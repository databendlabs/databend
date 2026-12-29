#!/usr/bin/env python3
"""Larger-than-memory benchmark: one blocking operator at a time, input growing past the query memory.

See README.md for the scenarios and how to run them.
"""

from __future__ import annotations

import argparse
import base64
import hashlib
import json
import sys
import threading
import time
import urllib.error
import urllib.request
from dataclasses import dataclass
from typing import Any, Callable, Iterable

GIB = 1024**3

# Bytes of a row in memory: 8 for a number, 16 for a string plus its bytes when longer than 12.
NARROW, WIDE = "narrow", "wide"
ROW_BYTES = {NARROW: 106, WIDE: 320}
COLUMNS = {
    NARROW: ["id", "h", "tag", "emp", "comment"],
    WIDE: ["id", "h", "tag", "emp", "comment", "payload"],
}


def word(shift: int) -> str:
    words = "doloretemporlaborealiquaminimaveniamcillummollit"
    return f"substr('{words}', (bit_shift_right(h, {shift}) % 8) * 6 + 1, 6)"


# Every value is a function of the row id, so a table can be extended and every run sees the same data.
GENERATORS = {
    "id": "id",
    "h": "h",
    "tag": "char(65 + h % 26)",
    "emp": "concat('EMPNO', lpad((h % 10000000000)::string, 10, '0'))",
    "comment": "concat_ws(' ', " + ", ".join(word(s) for s in (8, 11, 14, 17)) + ")",
    # Half random hex, half repetitive text.
    "payload": "concat(md5(concat(id::string, 'a')), md5(concat(id::string, 'b')), md5(concat(id::string, 'c')),"
    f" repeat(concat({word(20)}, ' ', {word(23)}, ' '), 7), lpad((h % 10000)::string, 4, '0'))",
}
TYPES = {"id": "UINT64 NOT NULL", "h": "UINT64 NOT NULL"}


def rows_of(table: str, size: float) -> int:
    return int(size / ROW_BYTES[table])


def source(table: str, rows: int) -> str:
    return f"(SELECT * FROM {table} WHERE id < {rows})"


def lengths(table: str, prefix: str = "") -> str:
    columns = COLUMNS[table][2:]
    return "sum(" + " + ".join(f"length({prefix}{c})" for c in columns) + ")"


def power_law(alpha: float, rows: int) -> str:
    """Keys in [0, rows) drawn from a power law; alpha = 1 is Zipfian."""
    u = "(h / 18446744073709551616)"
    x = f"pow({rows}, {u}) - 1" if alpha == 1 else f"{rows} * pow({u}, {1 / (1 - alpha)})"
    return f"least(floor({x})::uint64, {rows - 1})"


# Each builder takes the input size in bytes and returns (rows needed per table, SQL). The outer
# aggregation keeps the result to one row while every column stays in use.
Query = tuple[dict[str, int], str]


def agg_unique(table: str) -> Callable[[float], Query]:
    def build(size: float) -> Query:
        n = rows_of(table, size)
        keys = ", ".join(COLUMNS[table])
        return {table: n}, (
            f"SELECT count(*), sum(c), sum(id % 997), {lengths(table)}"
            f" FROM (SELECT {keys}, count(*) AS c FROM {source(table, n)} GROUP BY {keys})"
        )

    return build


def agg_quarter(key: str) -> Callable[[float], Query]:
    def build(size: float) -> Query:
        n = rows_of(WIDE, size)
        columns = COLUMNS[WIDE][2:]
        values = ", ".join(f"any_value({c}) AS any_{c}" for c in columns)
        return {WIDE: n}, (
            f"SELECT count(*), sum(c), sum(s), {lengths(WIDE, 'any_')}"
            f" FROM (SELECT {key.format(groups=n // 4)} AS k, count(*) AS c, sum(id % 997) AS s, {values}"
            f" FROM {source(WIDE, n)} GROUP BY k)"
        )

    return build


def agg_distinct(size: float) -> Query:
    n = rows_of(NARROW, size)
    return {NARROW: n}, (
        f"SELECT count(*), sum(d) FROM (SELECT tag, count(DISTINCT emp) AS d FROM {source(NARROW, n)} GROUP BY tag)"
    )


def join(
    probe_table: str = NARROW,
    probe_ratio: float = 1,
    build_skew: float = 0,
    probe_skew: float = 0,
    matches: int = 1,
) -> Callable[[float], Query]:
    """The size is that of the build side, the right input."""

    def build(size: float) -> Query:
        n = rows_of(WIDE, size)
        probe = int(n * probe_ratio)
        keys = n // matches
        probe_key = power_law(probe_skew, keys) if probe_skew else f"h % {keys}"
        build_key = power_law(build_skew, keys) if build_skew else f"id % {keys}"
        need = {WIDE: n}
        need[probe_table] = max(need.get(probe_table, 0), probe)
        return need, (
            f"SELECT count(*), sum(p.id % 997 * (b.id % 991)), {lengths(probe_table, 'p.')}, {lengths(WIDE, 'b.')}"
            f" FROM (SELECT *, {probe_key} AS k FROM {source(probe_table, probe)}) p"
            f" JOIN (SELECT *, {build_key} AS k FROM {source(WIDE, n)}) b ON p.k = b.k"
        )

    return build


def join_pipeline(shares: list[float]) -> Callable[[float], Query]:
    """Several builds probed one after another; the size is that of all builds together."""

    def build(size: float) -> Query:
        total = rows_of(WIDE, size)
        rows = [int(total * s) for s in shares]
        joins = "".join(
            f" LEFT JOIN {source(WIDE, n)} b{i} ON p.h % {n} = b{i}.id" for i, n in enumerate(rows)
        )
        outputs = ", ".join(lengths(WIDE, f"b{i}.") for i in range(len(rows)))
        return {NARROW: rows[0], WIDE: max(rows)}, (
            f"SELECT count(*), {lengths(NARROW, 'p.')}, {outputs} FROM {source(NARROW, rows[0])} p{joins}"
        )

    return build


def window(table: str, over: str, function: str = "row_number()") -> Callable[[float], Query]:
    def build(size: float) -> Query:
        n = rows_of(table, size)
        clause = over.format(partitions=max(n // 100, 1), skewed=power_law(1, max(n // 100, 1)))
        return {table: n}, (
            f"SELECT count(*), sum(w % 1000003 * (id % 997)), {lengths(table)}"
            f" FROM (SELECT *, {function} OVER ({clause}) AS w FROM {source(table, n)})"
        )

    return build


def cte(table: str) -> Callable[[float], Query]:
    def build(size: float) -> Query:
        n = rows_of(table, size)
        # Not `AS MATERIALIZED`: that writes a temporary table. The second read waits for the first.
        return {table: n}, (
            f"WITH c AS {source(table, n)} SELECT count(*), sum(id % 997), {lengths(table)}"
            f" FROM c WHERE id <= (SELECT max(id) FROM c WHERE length({COLUMNS[table][-1]}) > 0)"
        )

    return build


@dataclass(frozen=True)
class Scenario:
    operator: str
    name: str
    about: str
    build: Callable[[float], Query]
    levels: tuple[float, ...] = (0.25, 0.5, 1, 2, 4)
    fast: bool = False


NARROW_LEVELS = (0.25, 0.5, 1, 2)
# The groups take a quarter of the input, so they exceed the memory past 4.
QUARTER_LEVELS = (1, 2, 4, 8)
SCENARIOS = [
    Scenario("agg", "unique", "every row its own group, wide rows", agg_unique(WIDE), fast=True),
    Scenario("agg", "unique-narrow", "every row its own group, 3x more rows per GiB", agg_unique(NARROW), NARROW_LEVELS),
    Scenario("agg", "quarter", "4 rows per group, scattered over the input", agg_quarter("h % {groups}"), QUARTER_LEVELS),
    Scenario("agg", "quarter-clustered", "4 rows per group, next to each other", agg_quarter("id DIV 4"), QUARTER_LEVELS),
    Scenario("agg", "distinct", "count(DISTINCT) of a unique string in 26 groups", agg_distinct, NARROW_LEVELS),
    Scenario("join", "uniform", "wide build side, narrow probe side with as many rows", join(), fast=True),
    Scenario("join", "large-probe", "wide probe side with twice the rows of the build side", join(WIDE, 2), (0.25, 0.5, 1, 2)),
    Scenario("join", "build-skew", "build keys from a power law, alpha 0.75", join(build_skew=0.75)),
    Scenario("join", "probe-skew", "probe keys from a Zipfian distribution", join(probe_skew=1)),
    Scenario("join", "matches", "5 build rows per key, so 5 output rows per probe row", join(matches=5)),
    Scenario("join", "pipeline-equal", "two joins in one pipeline, builds of the same size", join_pipeline([0.5, 0.5])),
    Scenario("join", "pipeline-uneven", "three joins in one pipeline, builds of 3/4, 1/8 and 1/8", join_pipeline([0.75, 0.125, 0.125])),
    Scenario("sort", "random", "random integer key, wide rows", window(WIDE, "ORDER BY h"), fast=True),
    Scenario("sort", "narrow", "random integer key, 3x more rows per GiB", window(NARROW, "ORDER BY h"), NARROW_LEVELS),
    Scenario("sort", "presorted", "input already in key order", window(WIDE, "ORDER BY id")),
    Scenario("sort", "string", "string key with few distinct values, then an integer", window(NARROW, "ORDER BY comment, id"), NARROW_LEVELS),
    Scenario("window", "partitions", "100 rows per partition, wide rows", window(WIDE, "PARTITION BY h % {partitions} ORDER BY id"), fast=True),
    Scenario("window", "narrow", "100 rows per partition, 3x more rows per GiB", window(NARROW, "PARTITION BY h % {partitions} ORDER BY id"), NARROW_LEVELS),
    Scenario("window", "few", "26 partitions", window(WIDE, "PARTITION BY tag ORDER BY id")),
    Scenario("window", "skew", "partition sizes from a Zipfian distribution", window(WIDE, "PARTITION BY {skewed} ORDER BY id")),
    Scenario("window", "running-sum", "running sum instead of row_number", window(WIDE, "PARTITION BY h % {partitions} ORDER BY id", "sum(id % 997)")),
    Scenario("cte", "wide", "kept once, read twice", cte(WIDE), fast=True),
    Scenario("cte", "narrow", "kept once, read twice, 3x more rows per GiB", cte(NARROW), NARROW_LEVELS),
]
FAST_LEVELS = (0.5, 1, 2)
OPERATORS = list(dict.fromkeys(s.operator for s in SCENARIOS))


class QueryError(Exception):
    pass


class Client:
    def __init__(self, args: argparse.Namespace) -> None:
        self.url = args.url.rstrip("/")
        self.database = args.database
        token = base64.b64encode(f"{args.user}:{args.password}".encode()).decode()
        self.headers = {"Content-Type": "application/json", "Authorization": f"Basic {token}"}

    def call(self, path: str, body: dict[str, Any] | None = None) -> dict[str, Any]:
        data = json.dumps(body).encode() if body else None
        request = urllib.request.Request(self.url + path, data=data, headers=self.headers)
        with urllib.request.urlopen(request, timeout=120) as response:
            return json.load(response)

    def query(
        self,
        sql: str,
        settings: dict[str, str] | None = None,
        database: str | None = None,
        timeout: float = float("inf"),
        on_start: Callable[[str], None] | None = None,
    ) -> tuple[list[list[Any]], dict[str, Any]]:
        started = time.monotonic()
        session = {"database": database or self.database, "settings": settings or {}}
        page = self.call("/v1/query", {"sql": sql, "session": session, "pagination": {"wait_time_secs": 1}})
        if on_start:
            on_start(page["id"])
        rows: list[list[Any]] = []
        while True:
            if page.get("error"):
                raise QueryError(page["error"]["message"])
            rows += page.get("data") or []
            following = page.get("next_uri")
            if not following or following.endswith("/final"):
                if following:
                    self.call(following)
                return rows, page["stats"]
            if time.monotonic() - started > timeout:
                self.call(page["kill_uri"])
                raise QueryError(f"timed out after {timeout:.0f} s")
            page = self.call(following)


class PeakMemory:
    """The most memory charged to the query on any node, sampled while it runs."""

    def __init__(self, client: Client) -> None:
        self.client = client
        self.peak = 0
        self.done = threading.Event()
        self.thread: threading.Thread | None = None

    def start(self, query_id: str) -> None:
        self.thread = threading.Thread(target=self.sample, args=(query_id,), daemon=True)
        self.thread.start()

    def sample(self, query_id: str) -> None:
        sql = f"SELECT max(memory_usage) FROM system.processes WHERE current_query_id = '{query_id}'"
        while not self.done.wait(0.5):
            try:
                rows, _ = self.client.query(sql, database="system")
                self.peak = max(self.peak, int(rows[0][0]))
            except (QueryError, OSError, TypeError, ValueError):
                continue  # The query has just finished, or the server is busy.

    def stop(self) -> int:
        self.done.set()
        if self.thread:
            self.thread.join()
        return self.peak


def selected(args: argparse.Namespace) -> Iterable[tuple[Scenario, float]]:
    for scenario in SCENARIOS:
        if args.suite == "fast" and not scenario.fast:
            continue
        if args.operator and scenario.operator not in args.operator:
            continue
        if args.scenario and scenario.name not in args.scenario:
            continue
        levels = FAST_LEVELS if args.suite == "fast" else scenario.levels
        for level in args.levels or levels:
            yield scenario, level


def prepare(client: Client, args: argparse.Namespace) -> None:
    need: dict[str, int] = {}
    for scenario, level in selected(args):
        for table, rows in scenario.build(level * args.memory * GIB)[0].items():
            need[table] = max(need.get(table, 0), rows)
    client.query(f"CREATE DATABASE IF NOT EXISTS {client.database}", database="default")
    for table, rows in need.items():
        columns = ", ".join(f"{c} {TYPES.get(c, 'STRING NOT NULL')}" for c in COLUMNS[table])
        client.query(f"CREATE TABLE IF NOT EXISTS {table} ({columns})")
        have = int(client.query(f"SELECT count(*) FROM {table}")[0][0][0])
        if have < rows:
            print(f"{table}: adding rows {have} to {rows}", flush=True)
            values = ", ".join(GENERATORS[c] for c in COLUMNS[table])
            _, stats = client.query(
                f"INSERT INTO {table} SELECT {values} FROM (SELECT number + {have} AS id, siphash64(id) AS h"
                f" FROM numbers({rows - have}))"
            )
            print(f"{table}: loaded in {stats['running_time_ms'] / 1000:.0f} s", flush=True)
        client.query(f"ANALYZE TABLE {table}")
        print(f"{table}: {max(have, rows)} rows ready", flush=True)


HEADER = ("scenario", "input/memory", "input GiB", "seconds", "peak GiB", "spilled GiB", "files", "result")


def show(row: Iterable[Any]) -> None:
    print("{:<24}{:>13}{:>11}{:>10}{:>10}{:>13}{:>8}  {}".format(*row), flush=True)


def run(client: Client, args: argparse.Namespace) -> None:
    settings = {
        "max_query_memory_usage": str(int(args.memory * GIB)),
        # The server's own default is twice the query limit.
        "max_memory_usage": str(int(2 * args.memory * GIB)),
        "enable_query_result_cache": "0",
        # Keeps the build side on the right.
        "disable_join_reorder": "1",
    }
    settings.update(s.split("=", 1) for s in args.set)
    started = time.monotonic()
    show(HEADER)
    for scenario, level in selected(args):
        size = level * args.memory * GIB
        need, sql = scenario.build(size)
        for table, rows in need.items():
            have = int(client.query(f"SELECT count(*) FROM {table}")[0][0][0])
            if have < rows:
                sys.exit(f"{table} has {have} rows and {rows} are needed: run `prepare` with the same options")
        for _ in range(args.runs):
            record: dict[str, Any] = {
                "label": args.label,
                "scenario": f"{scenario.operator}/{scenario.name}",
                "level": level,
                "input_gib": round(size / GIB, 2),
                "settings": settings,
            }
            memory = PeakMemory(client)
            try:
                rows, stats = client.query(sql, settings, timeout=args.timeout, on_start=memory.start)
                spill = stats["spill_progress"]
                record.update(
                    seconds=round(stats["running_time_ms"] / 1000, 1),
                    spilled_gib=round(spill["bytes"] / GIB, 1),
                    files=spill["file_nums"],
                    result=hashlib.sha256(json.dumps(rows).encode()).hexdigest()[:8],
                )
            except QueryError as error:
                record["error"] = str(error)
            record["peak_gib"] = round(memory.stop() / GIB, 1)
            show(
                (record["scenario"], f"{level:g}", f"{record['input_gib']:g}", record.get("seconds", "-"))
                + (record["peak_gib"], record.get("spilled_gib", "-"), record.get("files", "-"))
                + (record.get("result") or f"FAILED: {record['error'][:200]}",)
            )
            if args.output:
                with open(args.output, "a", encoding="utf-8") as output:
                    output.write(json.dumps(record) + "\n")
    print(f"total {time.monotonic() - started:.0f} s")


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("command", choices=["list", "prepare", "run"])
    parser.add_argument("--suite", choices=["fast", "full"], default="fast")
    parser.add_argument("--operator", action="append", choices=OPERATORS, help="only this operator; repeatable")
    parser.add_argument("--scenario", action="append", help="only this scenario; repeatable")
    parser.add_argument("--levels", type=lambda s: [float(x) for x in s.split(",")], help="input / memory, e.g. 0.5,1,2")
    parser.add_argument("--memory", type=float, default=16, help="query memory limit in GiB")
    parser.add_argument("--set", action="append", default=[], metavar="NAME=VALUE", help="query setting; repeatable")
    parser.add_argument("--runs", type=int, default=1)
    parser.add_argument("--timeout", type=float, default=1000, help="seconds before a query is killed")
    parser.add_argument("--label", default="", help="stored with every result")
    parser.add_argument("--output", help="append results to this file as JSON lines")
    parser.add_argument("--url", default="http://127.0.0.1:8000")
    parser.add_argument("--user", default="root")
    parser.add_argument("--password", default="")
    parser.add_argument("--database", default="spill_bench")
    args = parser.parse_args()

    if args.command == "list":
        for s in SCENARIOS:
            levels = ",".join(f"{x:g}" for x in s.levels)
            print(f"{s.operator + '/' + s.name:<24}{'fast' if s.fast else '':<6}{levels:<16}{s.about}")
        return
    if not list(selected(args)):
        parser.error("no scenario matches")
    try:
        {"prepare": prepare, "run": run}[args.command](Client(args), args)
    except urllib.error.URLError as error:
        sys.exit(f"the server does not answer: {error}")
    except QueryError as error:
        sys.exit(f"{error}\nHas `prepare` been run with the same options?")


if __name__ == "__main__":
    main()
