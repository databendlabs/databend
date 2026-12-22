#!/bin/bash

PROCESSES=()

QUERY_STORAGE_TYPE=${QUERY_STORAGE_TYPE:-"memory"}
if [[ -n $MINIO_ENABLED ]]; then
    QUERY_STORAGE_TYPE="s3"
fi
# `Config::load` merges native `STORAGE_*` environment overrides after the generated TOML.
EFFECTIVE_STORAGE_TYPE=${STORAGE_TYPE:-$QUERY_STORAGE_TYPE}

META_DIR=/var/lib/databend/meta
if [ -z "$QUERY_CONFIG_FILE" ] && [ "$EFFECTIVE_STORAGE_TYPE" = "memory" ]; then
    # Memory storage keeps no data across restarts, so it uses a fresh meta dir. Volumes of an
    # image that stored data on the local filesystem would look empty: refuse to start on them.
    for dir in /var/lib/databend/meta /var/lib/databend/query; do
        if [ -n "$(ls -A "$dir" 2>/dev/null)" ]; then
            cat >&2 <<EOF
==> $dir is not empty, but this image keeps no data in it: local filesystem storage
    is no longer supported, and the default storage is memory, which loses all data
    when the container stops.
    To keep the data, copy the content of /var/lib/databend/query to the root of an
    S3 bucket, for example 'aws s3 sync /var/lib/databend/query s3://<bucket>/', then
    start with QUERY_STORAGE_TYPE=s3, AWS_S3_ENDPOINT, AWS_S3_BUCKET, AWS_ACCESS_KEY_ID,
    AWS_SECRET_ACCESS_KEY and the same /var/lib/databend/meta volume.
    To start empty in memory instead, remove the volumes.
EOF
            exit 1
        fi
    done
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

function setup_minio {
    echo "==> Downloading MinIO server..."
    arch=$(uname -m)
    case $arch in
    "x86_64")
        platform="amd64"
        ;;
    "aarch64")
        platform="arm64"
        ;;
    *)
        echo "==> Unsupported architecture: $arch"
        exit 1
        ;;
    esac
    curl -sSLo /usr/bin/minio "https://dl.min.io/server/minio/release/linux-${platform}/minio"
    echo "==> MinIO server downloaded."
    chmod +x /usr/bin/minio
    mkdir -p /var/lib/minio
    # make sure the bucket exists
    mkdir -p "/var/lib/minio/$AWS_S3_BUCKET"
    MINIO_ROOT_USER="$AWS_ACCESS_KEY_ID" MINIO_ROOT_PASSWORD="$AWS_SECRET_ACCESS_KEY" minio server /var/lib/minio &>/tmp/std-minio.log &
    PROCESSES+=($!)
    # wait for minio to be ready
    sleep 1
}

function setup_query_storage {
    AWS_S3_BUCKET=${AWS_S3_BUCKET:-"databend"}
    if [[ -n $MINIO_ENABLED ]]; then
        AWS_S3_ENDPOINT=${AWS_S3_ENDPOINT:-"http://0.0.0.0:9000"}
        AWS_ACCESS_KEY_ID=${AWS_ACCESS_KEY_ID:-"minioadmin"}
        AWS_SECRET_ACCESS_KEY=${AWS_SECRET_ACCESS_KEY:-"minioadmin"}
        setup_minio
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
endpoint_url = "$AWS_S3_ENDPOINT"
access_key_id = "$AWS_ACCESS_KEY_ID"
secret_access_key = "$AWS_SECRET_ACCESS_KEY"
EOF
        ;;

    *)
        echo "==> Unsupported storage type: $QUERY_STORAGE_TYPE"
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
