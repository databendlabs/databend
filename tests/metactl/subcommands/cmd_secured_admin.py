#!/usr/bin/env python3
"""Secured admin suite: metactl's admin commands against a strict admin API.

A two-node cluster requires an admin token on every admin path but
`/v1/health`. Without `--admin-token-file`, every metactl command that calls
the admin API, the Lua admin client included, fails with `401` and a hint to
pass the token; with it, every one succeeds. No token appears in any output or
log.
"""

import subprocess
import urllib.error
import urllib.request
from pathlib import Path

from utils import (
    ADMIN_TOKEN,
    METACTL_BINARY,
    STRICT_ADMIN_AUTH,
    LocalMetaCluster,
    MetaNodePorts,
    build_meta_node,
    meta_cluster,
    print_step,
    print_title,
    write_password_file,
)

WORK_DIR = Path(".databend/metactl-secured-admin")
METACTL_LOG_DIR = Path(".databend/logs")
PORTS = {
    1: MetaNodePorts(admin=28711, grpc=28712, raft=28713),
    2: MetaNodePorts(admin=28721, grpc=28722, raft=28723),
}
# What metactl adds to a 401 when it sent no token.
MISSING_TOKEN_HINT = "the admin API requires a token: pass it with --admin-token-file"
CHALLENGE = 'Bearer realm="databend-meta-admin"'
NO_PROXY = urllib.request.build_opener(urllib.request.ProxyHandler({}))


def assert_no_token(text: str, where: str) -> None:
    assert ADMIN_TOKEN.token not in text, f"the admin token leaked into {where}"


def run_metactl(args: list[str]) -> subprocess.CompletedProcess:
    """Run one metactl command; the admin token may not appear in its output."""
    cmd = [str(METACTL_BINARY), *args]
    print(f"Running: {cmd}", flush=True)
    result = subprocess.run(
        cmd,
        check=False,
        text=True,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
    )
    assert_no_token(result.stdout + result.stderr, f"the output of {args}")
    return result


def admin_commands(admin_address: str) -> list[list[str]]:
    """Every metactl command that calls the admin API of `admin_address`.

    `transfer-leader` comes last, as it moves the leadership off the node.
    """
    lua = (
        f'local client = metactl.new_admin_client("{admin_address}")\n'
        "local features, err = client:list_features()\n"
        "assert(err == nil, err)\n"
        "print(#features.features)\n"
    )
    address = ["--admin-api-address", admin_address]
    return [
        ["list-features", *address],
        ["set-feature", "--feature", "dummy", "--enable", "true", *address],
        ["trigger-snapshot", *address],
        ["metrics", *address],
        ["lua", "--script", lua],
        ["transfer-leader", *address],
    ]


def check_http(admin_address: str) -> None:
    print_step("/v1/health needs no token, /v1/cluster/status does")
    with NO_PROXY.open(f"http://{admin_address}/v1/health", timeout=5) as resp:
        assert resp.status == 200, resp.status

    try:
        NO_PROXY.open(f"http://{admin_address}/v1/cluster/status", timeout=5)
    except urllib.error.HTTPError as e:
        assert e.code == 401, e.code
        assert e.headers.get("WWW-Authenticate") == CHALLENGE, e.headers
    else:
        raise AssertionError("/v1/cluster/status served a request without a token")


def check_without_token(admin_address: str) -> None:
    print_step("without a token, every admin command fails with 401 and a hint")
    for args in admin_commands(admin_address):
        result = run_metactl(args)
        output = result.stdout + result.stderr
        assert result.returncode != 0, f"{args} succeeded without a token"
        assert "401" in output, f"{args} did not report 401: {output}"
        assert MISSING_TOKEN_HINT in output, f"{args} gave no hint: {output}"


def check_with_token(admin_address: str, token_file: Path) -> None:
    print_step("with --admin-token-file, every admin command succeeds")
    for args in admin_commands(admin_address):
        result = run_metactl(["--admin-token-file", str(token_file), *args])
        output = result.stdout + result.stderr
        assert result.returncode == 0, f"{args} failed with the token: {output}"


def check_empty_token_file(admin_address: str, work_dir: Path) -> None:
    print_step("an empty token file is refused before any request")
    empty = work_dir / "secrets" / "empty.token"
    empty.write_text("\n")
    result = run_metactl(
        [
            "--admin-token-file",
            str(empty),
            "list-features",
            "--admin-api-address",
            admin_address,
        ]
    )
    output = result.stdout + result.stderr
    assert result.returncode != 0, "an empty token file was accepted"
    assert "admin API token must not be empty" in output, output


def check_logs(cluster: LocalMetaCluster) -> None:
    """No token in the nodes' stdout and logs or in metactl's logs.

    The nodes' TOML configs hold the token by design and are not scanned.
    """
    print_step("the startup output names the token, and no log holds it")
    stdout = (cluster.work_dir / "node-1" / "stdout.log").read_text(errors="replace")
    assert "Admin API auth: strict; tokens: ops" in stdout, stdout

    logs = []
    for node_id in PORTS:
        node_dir = cluster.work_dir / f"node-{node_id}"
        logs.append(node_dir / "stdout.log")
        logs += [p for p in (node_dir / "logs").rglob("*") if p.is_file()]
    logs += [p for p in METACTL_LOG_DIR.rglob("*") if p.is_file()]
    for path in logs:
        assert_no_token(path.read_text(errors="replace"), str(path))


def main():
    print_title("Test metactl against a strict admin API")
    join = (f"127.0.0.1:{PORTS[1].raft}",)
    nodes = [
        build_meta_node(
            node_id,
            ports,
            security=STRICT_ADMIN_AUTH,
            join_addresses=() if node_id == 1 else join,
        )
        for node_id, ports in PORTS.items()
    ]
    with meta_cluster(WORK_DIR, nodes) as cluster:
        secrets = cluster.work_dir / "secrets"
        token_file = write_password_file(secrets / "admin.token", ADMIN_TOKEN.token)
        leader = cluster.admin_address(cluster.leader_id())

        check_http(leader)
        check_without_token(leader)
        check_empty_token_file(leader, cluster.work_dir)
        check_with_token(leader, token_file)
        check_logs(cluster)
    print("✓ metactl against a strict admin API passed")


if __name__ == "__main__":
    main()
