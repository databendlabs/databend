#!/bin/bash
# Copyright 2020-2021 The Databend Authors.
# SPDX-License-Identifier: Apache-2.0.
#
# Starts the S3 server of the test deployments on 127.0.0.1:9900, see
# scripts/ci/deploy/config. Every test job starts it through `setup_test`,
# and some jobs call it again for versioning or test data, so each step is
# safe to repeat.
#
# TEMPORARY: this line only makes dev.yml run the Linux test jobs; revert before merge.

set -ex

if ! docker ps --format '{{.Names}}' | grep -qx minio; then
	docker run -d --network host --name minio \
		-e "MINIO_ACCESS_KEY=minioadmin" \
		-e "MINIO_SECRET_KEY=minioadmin" \
		-e "MINIO_ADDRESS=:9900" \
		-v /tmp/data:/data \
		-v /tmp/config:/root/.minio \
		minio/minio server /data
	python3 scripts/ci/wait_tcp.py --timeout 30 --port 9900
fi

export AWS_ACCESS_KEY_ID=minioadmin
export AWS_SECRET_ACCESS_KEY=minioadmin
export AWS_EC2_METADATA_DISABLED=true

for bucket in testbucket spillbucket backupbucket; do
	aws --endpoint-url http://127.0.0.1:9900/ s3api head-bucket --bucket "$bucket" 2>/dev/null ||
		aws --endpoint-url http://127.0.0.1:9900/ s3 mb "s3://$bucket"
done

if [ "${TEST_MINIO_ENABLE_VERSION:-false}" = "true" ]; then
	aws --endpoint-url http://127.0.0.1:9900/ s3api put-bucket-versioning --bucket testbucket --versioning-configuration Status=Enabled
fi

if [ "${TEST_MINIO_CP_DATA:-false}" = "true" ]; then
	aws --endpoint-url http://127.0.0.1:9900/ s3 cp tests/data s3://testbucket/data --recursive --no-progress
fi
