#!/bin/bash

PROCESSES=()

USE_BUILTIN_S3=0
case "${MINIO_ENABLED:-}" in
"" )
    if [ -z "$QUERY_CONFIG_FILE" ] && [ -z "$QUERY_STORAGE_TYPE" ] && [ -z "$STORAGE_TYPE" ] && [ -z "$AWS_S3_ENDPOINT" ]; then
        USE_BUILTIN_S3=1
    fi
    ;;
"0" | "false" | "FALSE" | "False" )
    USE_BUILTIN_S3=0
    ;;
* )
    USE_BUILTIN_S3=1
    ;;
esac

if [ "$USE_BUILTIN_S3" -eq 1 ]; then
    QUERY_STORAGE_TYPE="s3"
elif [ -z "$QUERY_STORAGE_TYPE" ] && [ -n "$AWS_S3_ENDPOINT" ]; then
    QUERY_STORAGE_TYPE="s3"
fi

# `Config::load` merges native `STORAGE_*` environment overrides after the generated TOML.
EFFECTIVE_STORAGE_TYPE=${STORAGE_TYPE:-$QUERY_STORAGE_TYPE}

if [ -z "$QUERY_CONFIG_FILE" ] && [ -n "$(ls -A /var/lib/databend/query 2>/dev/null)" ]; then
    cat >&2 <<EOF
==> /var/lib/databend/query is not empty, but local filesystem storage is no longer
    supported (this image uses S3-compatible object storage by default).
    To keep the data, sync /var/lib/databend/query to the root of an S3 bucket, for
    example 'aws s3 sync /var/lib/databend/query s3://<bucket>/', remove or empty
    /var/lib/databend/query, and start with QUERY_STORAGE_TYPE=s3, AWS_S3_ENDPOINT,
    AWS_S3_BUCKET, AWS_ACCESS_KEY_ID, AWS_SECRET_ACCESS_KEY and the same
    /var/lib/databend/meta volume.
EOF
    exit 1
fi

META_DIR=/var/lib/databend/meta
if [ -z "$QUERY_CONFIG_FILE" ] && [ "$EFFECTIVE_STORAGE_TYPE" = "memory" ]; then
    if [ -n "$(ls -A /var/lib/databend/meta 2>/dev/null)" ]; then
        cat >&2 <<EOF
==> /var/lib/databend/meta is not empty, but memory storage keeps no data across
    container restarts. Use the default built-in S3 service or external S3 storage
    to keep existing metadata, or remove /var/lib/databend/meta to start empty in memory.
EOF
        exit 1
    fi
    META_DIR=$(mktemp -d /tmp/databend-meta.XXXXXX)
fi

mkdir -p /var/log/databend
mkdir -p "$META_DIR"

databend-meta \
    --log-file-dir /var/log/databend \
    --log-stderr-level WARN \
    --raft-dir "$META_DIR" \
    --single &>/tmp/std-meta.log &
PROCESSES+=($!)
# wait for meta to be ready
sleep 1

function setup_query_default_user {
    if [ -n "$QUERY_DEFAULT_USER" ] && [ -n "$QUERY_DEFAULT_PASSWORD" ]; then
        DOUBLE_SHA1_PASSWORD=$(echo -n "$QUERY_DEFAULT_PASSWORD" | sha1sum | cut -d' ' -f1 | xxd -r -p | sha1sum | cut -d' ' -f1)
        cat <<EOF >>"$QUERY_CONFIG_FILE"
[[query.users]]
name = "$QUERY_DEFAULT_USER"
auth_type = "double_sha1_password"
auth_string = "$DOUBLE_SHA1_PASSWORD"
EOF
    else
        cat <<EOF >>"$QUERY_CONFIG_FILE"
[[query.users]]
name = "root"
auth_type = "no_password"
EOF
    fi
}

function setup_builtin_s3 {
    local s3_data_dir="${BUILTIN_S3_DATA_DIR:-/var/lib/minio}"
    local s3_port="${BUILTIN_S3_PORT:-9000}"
    local rustfs_bin="${RUSTFS_BIN:-/usr/bin/rustfs}"
    if [ ! -x "$rustfs_bin" ]; then
        echo "==> Downloading RustFS S3 server..."
        arch=$(uname -m)
        case $arch in
        "x86_64" | "aarch64")
            ;;
        *)
            echo "==> Unsupported architecture: $arch" >&2
            exit 1
            ;;
        esac
        tmpdir=$(mktemp -d)
        if ! curl -fsSLo "$tmpdir/rustfs.zip" \
            "https://github.com/rustfs/rustfs/releases/download/1.0.0-alpha.91/rustfs-linux-${arch}-musl-latest.zip"; then
            rm -rf "$tmpdir"
            echo "==> Failed to download RustFS S3 server" >&2
            exit 1
        fi
        unzip -q "$tmpdir/rustfs.zip" -d "$tmpdir"
        install -m 0755 "$tmpdir/rustfs" "$rustfs_bin"
        rm -rf "$tmpdir"
    fi
    mkdir -p "$s3_data_dir/$AWS_S3_BUCKET"
    RUSTFS_ACCESS_KEY="$AWS_ACCESS_KEY_ID" \
    RUSTFS_SECRET_KEY="$AWS_SECRET_ACCESS_KEY" \
        "$rustfs_bin" --address "0.0.0.0:${s3_port}" "$s3_data_dir" &>/tmp/std-minio.log &
    s3_pid=$!
    PROCESSES+=("$s3_pid")
    ready=0
    for _ in $(seq 1 50); do
        if ! kill -0 "$s3_pid" 2>/dev/null; then
            break
        fi
        if curl -fsS "http://127.0.0.1:${s3_port}/health/ready" >/dev/null 2>&1; then
            ready=1
            break
        fi
        sleep 0.2
    done
    if [ "$ready" -ne 1 ]; then
        echo "==> Built-in S3 server failed to become ready:" >&2
        cat /tmp/std-minio.log >&2 || true
        exit 1
    fi
}

function setup_query_storage {
    AWS_S3_BUCKET=${AWS_S3_BUCKET:-"databend"}
    if [ "$USE_BUILTIN_S3" -eq 1 ]; then
        local s3_port="${BUILTIN_S3_PORT:-9000}"
        AWS_S3_ENDPOINT=${AWS_S3_ENDPOINT:-"http://127.0.0.1:${s3_port}"}
        AWS_ACCESS_KEY_ID=${AWS_ACCESS_KEY_ID:-"minioadmin"}
        AWS_SECRET_ACCESS_KEY=${AWS_SECRET_ACCESS_KEY:-"minioadmin"}
        setup_builtin_s3
    fi

    if [ -z "$QUERY_STORAGE_TYPE" ] && [ -n "$STORAGE_TYPE" ]; then
        # Native `STORAGE_*` environment variables are loaded directly by `databend-query`.
        return
    fi

    case $QUERY_STORAGE_TYPE in
    "memory")
        cat <<EOF >>"$QUERY_CONFIG_FILE"
[storage]
type = "memory"
EOF
        ;;
    "s3")
        cat <<EOF >>"$QUERY_CONFIG_FILE"
[storage]
type = "s3"
[storage.s3]
bucket = "$AWS_S3_BUCKET"
access_key_id = "$AWS_ACCESS_KEY_ID"
secret_access_key = "$AWS_SECRET_ACCESS_KEY"
EOF
        if [ -n "$AWS_S3_ENDPOINT" ]; then
            cat <<EOF >>"$QUERY_CONFIG_FILE"
endpoint_url = "$AWS_S3_ENDPOINT"
EOF
        fi
        ;;
    "")
        echo "==> Built-in S3 is disabled; set QUERY_STORAGE_TYPE=s3 (or STORAGE_TYPE) to configure object storage" >&2
        exit 1
        ;;
    *)
        echo "==> Unsupported storage type: $QUERY_STORAGE_TYPE" >&2
        exit 1
        ;;
    esac
}

if [ -z "$QUERY_CONFIG_FILE" ]; then
    QUERY_CONFIG_FILE="/etc/databend/query.toml"
    echo "==> QUERY_CONFIG_FILE is not set, using default: $QUERY_CONFIG_FILE"
    cp /etc/databend/query_config_spec.toml "$QUERY_CONFIG_FILE"
    setup_query_default_user
    setup_query_storage
fi

databend-query -c "$QUERY_CONFIG_FILE" &>/tmp/std-query.log &
PROCESSES+=($!)
# wait for query to be ready
sleep 1

tail -n +1 -F /tmp/std-*.log &
PROCESSES+=($!)

wait "${PROCESSES[@]}"
