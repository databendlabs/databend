# Databend Test Helper

Python utilities for starting, configuring, and stopping local `databend-meta` clusters in integration tests and benchmarks.

## Installation

```bash
pip install -e .
```

## Usage

```python
from pathlib import Path
from databend_test_helper import LocalMetaCluster, LocalMetaNode, MetaNodePorts, render_meta_config

ports = MetaNodePorts(admin=28101, grpc=28102, raft=28103)
config_text = render_meta_config(
    node_id=1,
    ports=ports,
    raft_dir=Path("node-1/raft"),
    log_dir=Path("node-1/logs"),
)
node = LocalMetaNode(
    node_id=1,
    meta_bin=Path("./target/debug/databend-meta"),
    ports=ports,
    config_path=Path("node-1/databend-meta.toml"),
    config_text=config_text,
    stdout_path=Path("node-1/stdout.log"),
)

with LocalMetaCluster([node], Path("./.databend")) as cluster:
    print(cluster.grpc_address())
```
