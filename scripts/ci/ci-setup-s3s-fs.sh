#!/bin/bash
# Copyright 2020-2021 The Databend Authors.
# SPDX-License-Identifier: Apache-2.0.
#
# macOS runners have no docker for minio: serve the same buckets on
# 127.0.0.1:9900 with s3s-fs, an S3 server backed by a local directory.
# Versioning is not supported.

set -ex

S3S_DATA=${S3S_DATA:-/tmp/s3s-data}

if ! pgrep -x s3s-fs >/dev/null; then
	command -v s3s-fs >/dev/null || cargo install s3s-fs --version 0.17.0 --features binary --locked
	mkdir -p "$S3S_DATA"
	nohup s3s-fs --host 127.0.0.1 --port 9900 \
		--access-key minioadmin --secret-key minioadmin \
		"$S3S_DATA" >/tmp/s3s-fs.log 2>&1 &
	python3 scripts/ci/wait_tcp.py --timeout 30 --port 9900
fi

# A bucket is a directory under the data root.
mkdir -p "$S3S_DATA/testbucket" "$S3S_DATA/spillbucket" "$S3S_DATA/backupbucket"

if [ "${TEST_MINIO_CP_DATA:-false}" = "true" ]; then
	mkdir -p "$S3S_DATA/testbucket/data"
	cp -R tests/data/. "$S3S_DATA/testbucket/data/"
fi
