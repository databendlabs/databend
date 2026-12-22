#!/usr/bin/env python3
"""Secured admin suite: metactl's admin commands against a strict admin API.

Each profile starts a two-node cluster that requires an admin token on every
admin path but `/v1/health`, and serves its admin API over plaintext HTTP or
over TLS. Without `--admin-token-file`, every metactl command that calls the
admin API, the Lua admin client included, fails with `401` and a hint to pass
the token; with it, every one succeeds. The TLS profile also checks that
metactl refuses a server it cannot verify. No token appears in any output or
log.
"""

import dataclasses
import ssl
import subprocess
import urllib.error
import urllib.request
from pathlib import Path

from utils import (
    ADMIN_TOKEN,
    METACTL_BINARY,
    STRICT_ADMIN_AUTH,
    STRICT_ADMIN_AUTH_TLS,
    TEST_CA_CERT,
    TEST_TLS_DOMAIN,
    UNRELATED_CA_CERT,
    LocalMetaCluster,
    MetaNodePorts,
    MetaSecurityProfile,
    build_meta_node,
    meta_cluster,
    print_step,
    print_title,
    write_password_file,
)

METACTL_LOG_DIR = Path(".databend/logs")
# What metactl adds to a 401 when it sent no token.
MISSING_TOKEN_HINT = "the admin API requires a token: pass it with --admin-token-file"
TLS_PAIR_ERROR = "--admin-tls-ca-cert and --admin-tls-domain-name must be set together"
CHALLENGE = 'Bearer realm="databend-meta-admin"'


@dataclasses.dataclass(frozen=True)
class Profile:
    """How a test cluster serves its admin API, and how metactl reaches it."""

    title: str
    server: MetaSecurityProfile
    work_dir: Path
    ports: dict[int, MetaNodePorts]
    # The global options metactl needs to reach the admin API, besides the token.
    client_args: tuple[str, ...] = ()

    @property
    def tls(self) -> bool:
        return self.server.admin_tls_server_cert is not None


PLAINTEXT = Profile(
    title="a strict admin API over plaintext HTTP",
    server=STRICT_ADMIN_AUTH,
    work_dir=Path(".databend/metactl-secured-admin"),
    ports={
        1: MetaNodePorts(admin=28711, grpc=28712, raft=28713),
        2: MetaNodePorts(admin=28721, grpc=28722, raft=28723),
    },
)

# metactl connects to 127.0.0.1 and checks the certificate against
# TEST_TLS_DOMAIN, as an operator does who reaches a node by its IP address.
TLS = Profile(
    title="a strict admin API over TLS",
    server=STRICT_ADMIN_AUTH_TLS,
    work_dir=Path(".databend/metactl-secured-admin-tls"),
    ports={
        1: MetaNodePorts(admin=28731, grpc=28732, raft=28733),
        2: MetaNodePorts(admin=28741, grpc=28742, raft=28743),
    },
    client_args=(
        "--admin-tls-ca-cert",
        str(TEST_CA_CERT),
        "--admin-tls-domain-name",
        TEST_TLS_DOMAIN,
    ),
)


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


def http_opener(profile: Profile):
    """An opener that ignores proxies and, over TLS, trusts only the test CA."""
    handlers = [urllib.request.ProxyHandler({})]
    if profile.tls:
        context = ssl.create_default_context(cafile=str(TEST_CA_CERT))
        handlers.append(urllib.request.HTTPSHandler(context=context))
    return urllib.request.build_opener(*handlers)


def check_http(profile: Profile, admin_address: str) -> None:
    print_step("/v1/health needs no token, /v1/cluster/status does")
    scheme = "https" if profile.tls else "http"
    http = http_opener(profile)
    with http.open(f"{scheme}://{admin_address}/v1/health", timeout=5) as resp:
        assert resp.status == 200, resp.status

    try:
        http.open(f"{scheme}://{admin_address}/v1/cluster/status", timeout=5)
    except urllib.error.HTTPError as e:
        assert e.code == 401, e.code
        assert e.headers.get("WWW-Authenticate") == CHALLENGE, e.headers
    else:
        raise AssertionError("/v1/cluster/status served a request without a token")


def check_without_token(profile: Profile, admin_address: str) -> None:
    print_step("without a token, every admin command fails with 401 and a hint")
    for args in admin_commands(admin_address):
        result = run_metactl([*profile.client_args, *args])
        output = result.stdout + result.stderr
        assert result.returncode != 0, f"{args} succeeded without a token"
        assert "401" in output, f"{args} did not report 401: {output}"
        assert MISSING_TOKEN_HINT in output, f"{args} gave no hint: {output}"


def check_with_token(profile: Profile, admin_address: str, token_file: Path) -> None:
    print_step("with --admin-token-file, every admin command succeeds")
    token = ["--admin-token-file", str(token_file)]
    for args in admin_commands(admin_address):
        result = run_metactl([*token, *profile.client_args, *args])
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


def check_tls_failures(admin_address: str, token_file: Path) -> None:
    """metactl refuses an admin server it cannot verify, and half a TLS setting."""
    print_step("metactl refuses an admin server it cannot verify")
    token = ["--admin-token-file", str(token_file)]
    command = ["list-features", "--admin-api-address", admin_address]
    # Each case: the TLS options, and what the error says, when it is stable.
    unverified = {
        "plaintext to a TLS server": ([], None),
        "a server signed by another CA": (
            [
                "--admin-tls-ca-cert",
                str(UNRELATED_CA_CERT),
                "--admin-tls-domain-name",
                TEST_TLS_DOMAIN,
            ],
            "invalid peer certificate",
        ),
        "a certificate for another name": (
            [
                "--admin-tls-ca-cert",
                str(TEST_CA_CERT),
                "--admin-tls-domain-name",
                "databend-meta.invalid",
            ],
            "invalid peer certificate",
        ),
    }
    for what, (tls_args, error) in unverified.items():
        result = run_metactl([*token, *tls_args, *command])
        output = result.stdout + result.stderr
        assert result.returncode != 0, f"metactl accepted {what}"
        assert error is None or error in output, f"{what}: {output}"

    result = run_metactl([*token, "--admin-tls-ca-cert", str(TEST_CA_CERT), *command])
    output = result.stdout + result.stderr
    assert result.returncode != 0, "metactl accepted a CA without a domain name"
    assert TLS_PAIR_ERROR in output, output


def check_logs(profile: Profile, cluster: LocalMetaCluster) -> None:
    """No token in the nodes' stdout and logs or in metactl's logs.

    The nodes' TOML configs hold the token by design and are not scanned.
    """
    print_step("the startup output names the token, and no log holds it")
    stdout = (cluster.work_dir / "node-1" / "stdout.log").read_text(errors="replace")
    assert "Admin API auth: strict; tokens: ops" in stdout, stdout

    logs = []
    for node_id in profile.ports:
        node_dir = cluster.work_dir / f"node-{node_id}"
        logs.append(node_dir / "stdout.log")
        logs += [p for p in (node_dir / "logs").rglob("*") if p.is_file()]
    logs += [p for p in METACTL_LOG_DIR.rglob("*") if p.is_file()]
    for path in logs:
        assert_no_token(path.read_text(errors="replace"), str(path))


def run_profile(profile: Profile) -> None:
    print_title(f"Test metactl against {profile.title}")
    join = (f"127.0.0.1:{profile.ports[1].raft}",)
    nodes = [
        build_meta_node(
            node_id,
            ports,
            security=profile.server,
            join_addresses=() if node_id == 1 else join,
        )
        for node_id, ports in profile.ports.items()
    ]
    with meta_cluster(profile.work_dir, nodes) as cluster:
        secrets = cluster.work_dir / "secrets"
        token_file = write_password_file(secrets / "admin.token", ADMIN_TOKEN.token)
        leader = cluster.admin_address(cluster.leader_id())

        check_http(profile, leader)
        check_without_token(profile, leader)
        if profile.tls:
            check_tls_failures(leader, token_file)
        else:
            check_empty_token_file(leader, cluster.work_dir)
        check_with_token(profile, leader, token_file)
        check_logs(profile, cluster)
    print(f"✓ metactl against {profile.title} passed")


def main():
    run_profile(PLAINTEXT)
    run_profile(TLS)


if __name__ == "__main__":
    main()
