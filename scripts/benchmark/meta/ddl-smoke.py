#!/usr/bin/env python3
"""Build a Meta DDL seed or verify the complete 25K-table smoke workflow."""

import argparse
import hashlib
import json
import shutil
import signal
import subprocess
import threading
import time
from dataclasses import replace
from pathlib import Path
from urllib.request import urlopen

from cluster import Cluster, ClusterSpec

DATASETS = {
    "smoke": (1_000, 25, 0),
    "pilot": (4_000, 25, 0),
    "business": (100_000, 25, 5),
    "capacity": (100_000, 50, 0),
}
GIB = 1024**3


class DDLCluster(Cluster):
    def __init__(self, spec, private_grpc_host, offline_copy):
        self.private_grpc_host = private_grpc_host
        self.offline_copy = offline_copy
        super().__init__(spec)

    def _local_node(self, node, raft_config):
        local = super()._local_node(node, raft_config)
        return replace(local, wait_for_voter=False) if self.offline_copy else local

    def _render_config(self, node_id, raft_config):
        config = super()._render_config(node_id, raft_config)
        config = config.replace(
            'admin_api_address       = "0.0.0.0:',
            'admin_api_address       = "127.0.0.1:',
        )
        if self.private_grpc_host:
            return config.replace(
                'grpc_api_advertise_host = "127.0.0.1"',
                f'grpc_api_advertise_host = "{self.private_grpc_host}"',
            )
        return config.replace(
            'grpc_api_address        = "0.0.0.0:',
            'grpc_api_address        = "127.0.0.1:',
        )


def run_logged(command, path, *, reserve_gib=0):
    with path.open("w") as log:
        child = subprocess.Popen(
            command, cwd=path.parent, stdout=log, stderr=subprocess.STDOUT
        )
        try:
            while True:
                try:
                    status = child.wait(timeout=5 if reserve_gib else None)
                    break
                except subprocess.TimeoutExpired:
                    if shutil.disk_usage(path.parent).free < reserve_gib * GIB:
                        raise RuntimeError(f"disk free space below {reserve_gib} GiB")
        finally:
            if child.poll() is None:
                child.kill()
                child.wait()
    if status:
        raise RuntimeError(f"command failed with status {status}: {path}")
    print(f"[log] {path}", flush=True)


def wait_cluster(cluster, label):
    deadline = time.monotonic() + 120
    while time.monotonic() < deadline:
        statuses = [cluster.status(n) for n in cluster.node_ids]
        leaders = [s for s in statuses if s["is_leader"]]
        if len(leaders) == 1 and all(
            len(s["voters"]) == 3 and s["last_applied"] == leaders[0]["last_applied"]
            for s in statuses
        ):
            (cluster.work_dir / f"status-{label}.json").write_text(
                json.dumps(statuses, indent=2) + "\n"
            )
            return leaders[0]
        time.sleep(0.25)
    raise RuntimeError("three voting members did not converge")


def serve(cluster, reserve_gib):
    stop = threading.Event()
    signal.signal(signal.SIGTERM, lambda *_: stop.set())
    signal.signal(signal.SIGINT, lambda *_: stop.set())
    with cluster:
        wait_cluster(cluster, "ready")
        host = cluster.private_grpc_host or "127.0.0.1"
        endpoints = [f"{host}:{cluster.grpc_port(n)}" for n in cluster.node_ids]
        print(f"[ready] grpc={','.join(endpoints)}", flush=True)
        with (cluster.work_dir / "status-series.jsonl").open(
            "w", buffering=1
        ) as series:
            while not stop.is_set():
                stamp = time.time()
                free = shutil.disk_usage(cluster.work_dir).free
                statuses = [cluster.status(n) for n in cluster.node_ids]
                print(
                    json.dumps(
                        {"timestamp": stamp, "free_bytes": free, "nodes": statuses}
                    ),
                    file=series,
                )
                for node_id in cluster.node_ids:
                    url = f"http://{cluster.admin_address(node_id)}/v1/metrics"
                    with urlopen(url, timeout=3) as response:
                        metrics = response.read()
                    with (cluster.work_dir / f"metrics-{node_id}.promlog").open(
                        "ab"
                    ) as log:
                        log.write(f"# timestamp {stamp}\n".encode() + metrics + b"\n")
                if free < reserve_gib * GIB:
                    raise RuntimeError(f"disk free space below {reserve_gib} GiB")
                if not any(s["is_leader"] and len(s["voters"]) == 3 for s in statuses):
                    raise RuntimeError("three-voter cluster unavailable")
                stop.wait(5)


def restore_offline_dirs(source, cluster, reserve_gib):
    """Copy stopped voters without re-decoding the text export on every run."""
    cluster.work_dir.mkdir()
    raft_dirs = [source / f"raft{n}" for n in cluster.node_ids]
    for n, raft in zip(cluster.node_ids, raft_dirs):
        config = (source / f"node{n}.toml").read_text()
        if (
            f"raft_api_port = {cluster.raft_port(n)}\n" not in config
            or not raft.is_dir()
        ):
            raise ValueError(
                f"{raft}: expected original Raft port {cluster.raft_port(n)}"
            )
    size = sum(p.stat().st_size for d in raft_dirs for p in d.rglob("*") if p.is_file())
    if shutil.disk_usage(cluster.work_dir).free < size + reserve_gib * GIB:
        raise RuntimeError(
            "not enough free space for a fresh copy of all three Raft dirs"
        )
    for n, raft in zip(cluster.node_ids, raft_dirs):
        shutil.copytree(raft, cluster.raft_dir(n))


def main():
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("--bin-dir", type=Path, default=Path("target/release"))
    cli.add_argument("--work-dir", type=Path, required=True, help="must not exist")
    cli.add_argument("--port-base", type=int, default=36101)
    cli.add_argument("--dataset", choices=DATASETS, default="smoke")
    cli.add_argument("--tenant", default="ddl_smoke")
    cli.add_argument("--fill-clients", type=int, default=16)
    cli.add_argument("--reserve-gib", type=int, default=0)
    source = cli.add_mutually_exclusive_group()
    source.add_argument(
        "--serve-seed", type=Path, help="restore this seed and serve until SIGTERM"
    )
    source.add_argument(
        "--serve-offline-copy",
        type=Path,
        help="copy verified Raft dirs from stopped seed voters using their original port base",
    )
    cli.add_argument(
        "--private-grpc-host", help="explicit private host to advertise in serve mode"
    )
    cli.add_argument(
        "--snapshot-logs",
        type=int,
        default=1024,
        help="Raft snapshot threshold in serve mode",
    )
    args = cli.parse_args()
    if args.fill_clients < 1 or args.reserve_gib < 0 or args.snapshot_logs < 1:
        cli.error("invalid fill-clients, reserve-gib or snapshot-logs")
    serving = args.serve_seed or args.serve_offline_copy
    if args.private_grpc_host and (
        not serving
        or not all(
            c.isascii() and (c.isalnum() or c in ".-") for c in args.private_grpc_host
        )
    ):
        cli.error(
            "--private-grpc-host must be a private hostname or IPv4 address in serve mode"
        )
    databases, average_tables, spread = DATASETS[args.dataset]
    bin_dir = args.bin_dir.resolve()
    work_dir = args.work_dir.resolve()
    work_dir.mkdir(parents=True, exist_ok=False)
    backup = work_dir / "seed.data"
    if shutil.disk_usage(work_dir).free < args.reserve_gib * GIB:
        raise RuntimeError(f"disk free space below {args.reserve_gib} GiB")

    def cluster(name, seed=None):
        threshold = args.snapshot_logs
        if args.dataset != "smoke" and not serving:
            # Seed generation is outside the measurement window.
            threshold = 100_000
        c = DDLCluster(
            ClusterSpec.uniform(
                bin_dir / "databend-meta",
                node_count=3,
                log_level="WARN",
                work_dir=work_dir / name,
                port_base=args.port_base,
                seed_file=seed,
                raft_config={"snapshot_logs_since_last": threshold},
            ),
            args.private_grpc_host,
            args.serve_offline_copy,
        )
        return c

    if serving:
        seed = args.serve_seed.resolve(strict=True) if args.serve_seed else None
        c = cluster("serve", seed)
        if args.serve_offline_copy:
            restore_offline_dirs(
                args.serve_offline_copy.resolve(strict=True), c, args.reserve_gib
            )
        serve(c, args.reserve_gib)
        return

    def ddl(c, label, mode, *, clients=16, number=100, namespace="seed", **params):
        payload = {
            "mode": mode,
            "tenant": args.tenant,
            "namespace": namespace,
            **params,
        }
        command = [
            str(bin_dir / "databend-metabench"),
            "--grpc-api-address",
            c.grpc_address(),
            "--client",
            str(clients),
            "--client-pool-size",
            str(min(16, clients)),
            "--number",
            str(number),
            "--log-level",
            "warn",
            "--rpc",
            f"ddl:{json.dumps(payload, separators=(',', ':'))}",
        ]
        path = c.work_dir / f"{label}.log"
        run_logged(command, path, reserve_gib=args.reserve_gib)
        marker = "ddl_count " if mode == "count" else "ddl_summary "
        return next(
            json.loads(line[len(marker) :])
            for line in path.read_text().splitlines()
            if line.startswith(marker)
        )

    def sample(c, label, mode, want, **params):
        result = ddl(c, label, mode, **params)
        for op, count in want.items():
            if result[op]["success"] != count or result[op]["errors"] != 0:
                raise RuntimeError(
                    f"{label}: expected {count} successful {op} creates: {result}"
                )
        return result

    with cluster("fill") as c:
        wait_cluster(c, "start")
        sample(
            c,
            "fill",
            "mixed",
            {
                "database": databases,
                "table": databases * average_tables,
                "group": databases,
            },
            clients=args.fill_clients,
            number=(databases + args.fill_clients - 1) // args.fill_clients,
            databases=databases,
            tables_per_database=average_tables,
            table_count_spread=spread,
        )
        before = ddl(c, "count-before", "count", clients=args.fill_clients)
        distribution = {}
        for index in range(databases):
            offset = (index // 2) % (spread + 1)
            count = average_tables + (offset if index % 2 else -offset)
            distribution[str(count)] = distribution.get(str(count), 0) + 1
        expected = {
            "databases": databases,
            "tables": databases * average_tables,
            "seed_tables_per_database": distribution,
        }
        if before != expected:
            raise RuntimeError(f"bad seed count: {before}")
        saved = wait_cluster(c, "filled")
        leader = saved["id"]
        ctl = str(c.metactl_bin())
        run_logged(
            [ctl, "trigger-snapshot", "--admin-api-address", c.admin_address(leader)],
            c.work_dir / "trigger-snapshot.log",
        )
        deadline = time.monotonic() + (120 if args.dataset == "smoke" else 900)
        while c.status(leader)["snapshot_last_log_id"] != saved["last_applied"]:
            if time.monotonic() >= deadline:
                raise RuntimeError("snapshot did not cover the last seed write")
            time.sleep(0.25)
        run_logged(
            [
                ctl,
                "export",
                "--grpc-api-address",
                c.grpc_address(leader),
                "--db",
                str(backup),
            ],
            c.work_dir / "export.log",
            reserve_gib=args.reserve_gib,
        )
    with backup.open("rb") as stream:
        (work_dir / "seed.sha256").write_text(
            hashlib.file_digest(stream, "sha256").hexdigest() + "\n"
        )
    if args.dataset != "smoke":
        print(f"[seed ready] {args.dataset} {backup}")
        return

    with cluster("restore", backup) as c:
        wait_cluster(c, "restored")
        if ddl(c, "count-restored", "count") != expected:
            raise RuntimeError("reimport did not preserve seed")
        sample(
            c, "database", "database", {"database": 160}, namespace="db_run", number=10
        )
        sample(
            c,
            "spread",
            "table",
            {"table": 160},
            namespace="spread_run",
            number=10,
            seed_namespace="seed",
            databases=1_000,
        )
        sample(
            c,
            "hot",
            "table",
            {"table": 160},
            namespace="hot_run",
            number=10,
            seed_namespace="seed",
            databases=1,
            shared_databases=True,
        )
        sample(
            c,
            "mixed",
            "mixed",
            {"database": 16, "table": 400, "group": 16},
            namespace="mixed_run",
            number=1,
            table_count_spread=5,
        )
        after = ddl(c, "count-after", "count")
        if (after["databases"], after["tables"]) != (1_176, 25_720):
            raise RuntimeError(f"bad post-run count: {after}")
        wait_cluster(c, "final")
    print(f"[passed] DDL smoke: {work_dir}")


if __name__ == "__main__":
    main()
