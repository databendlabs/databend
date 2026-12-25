#!/bin/bash
# Copyright 2022 The Databend Authors.
# SPDX-License-Identifier: Apache-2.0.

set -e

SCRIPT_PATH="$(cd "$(dirname "$0")" >/dev/null 2>&1 && pwd)"
cd "$SCRIPT_PATH/../../.." || exit
BUILD_PROFILE=${BUILD_PROFILE:-debug}

if [ $# -eq 1 ]; then
	num=$1
	node_group=""
elif [ $# -eq 2 ]; then
	num=$1
	node_group=$2
else
	echo "Usage: $0 <number> - Start number of databend-query with system-managed mode"
	exit 1
fi

if ! [[ "$num" =~ ^[0-9]*$ ]]; then
	echo "Error: Argument must be an integer."
	exit 1
fi

stop_process_by_name() {
	local bin=$1
	pgrep -x "$bin" >/dev/null 2>&1 || return 0
	killall "$bin" 2>/dev/null || true
	for _ in $(seq 1 15); do
		pgrep -x "$bin" >/dev/null 2>&1 || return 0
		sleep 0.2
	done
	echo "The $bin is not killed. force killing."
	killall -9 "$bin" 2>/dev/null || true
	for _ in $(seq 1 10); do
		pgrep -x "$bin" >/dev/null 2>&1 || return 0
		sleep 0.1
	done
}

# Caveat: has to kill query first.
# `query` tries to remove its liveness record from meta before shutting down.
# If meta is stopped, `query` will receive an error that hangs graceful
# shutdown.
stop_process_by_name databend-query
stop_process_by_name databend-meta

echo 'Start Meta service HA cluster(3 nodes)...'

mkdir -p ./.databend/

nohup ./target/${BUILD_PROFILE}/databend-meta -c scripts/ci/deploy/config/databend-meta-node-1.toml >./.databend/meta-1.out 2>&1 &
python3 scripts/ci/wait_tcp.py --timeout 30 --port 9191

# wait for cluster formation to complete.
sleep 1

nohup ./target/${BUILD_PROFILE}/databend-meta -c scripts/ci/deploy/config/databend-meta-node-2.toml >./.databend/meta-2.out 2>&1 &
python3 scripts/ci/wait_tcp.py --timeout 30 --port 28202

# wait for cluster formation to complete.
sleep 1

nohup ./target/${BUILD_PROFILE}/databend-meta -c scripts/ci/deploy/config/databend-meta-node-3.toml >./.databend/meta-3.out 2>&1 &
python3 scripts/ci/wait_tcp.py --timeout 30 --port 28302

# wait for cluster formation to complete.
sleep 1

port_is_in_use() {
	python3 - "$1" <<'PY'
import socket, sys
port = int(sys.argv[1])
with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
    sock.settimeout(0.2)
    sys.exit(0 if sock.connect_ex(("127.0.0.1", port)) == 0 else 1)
PY
}

find_available_port() {
	python3 - <<'PY'
import socket
with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
    sock.bind(("127.0.0.1", 0))
    print(sock.getsockname()[1])
PY
}

start_databend_query() {
	local http_port=$1
	local mysql_port=$2
	local log_dir=$3
	local node_group=$4
	system_managed_config="./scripts/ci/deploy/config/databend-query-node-system-managed.toml"

	temp_file=$(mktemp)

	if [ -f "$system_managed_config" ]; then
		sed -e "s/flight_port/$(find_available_port)/g" \
			-e "s/admin_api_port/$(find_available_port)/g" \
			-e "s/metric_api_port/$(find_available_port)/g" \
			-e "s/mysql_port/${mysql_port}/g" \
			-e "s/http_port/${http_port}/g" \
			-e "s/query_logs/${log_dir}/g" \
			-e "s/node_group/node_group=\"${node_group}\"/g" \
			"$system_managed_config" >"$temp_file"

		if [ $? -eq 0 ]; then
			echo "Start databend-query on port $http_port..."
			nohup target/${BUILD_PROFILE}/databend-query -c $temp_file --internal-enable-sandbox-tenant &

			echo "Waiting on databend-query 10 seconds..."
			python3 scripts/ci/wait_tcp.py --timeout 30 --port $http_port
		else
			echo "Error occurred during port replacement."
			rm -f "$temp_file"
			exit 1
		fi
	else
		echo "Error: system-managed config file is not exists."
		exit 1
	fi
}

if ! port_is_in_use 8000; then
	start_databend_query 8000 3307 "logs_1" $node_group
	num=$((num - 1))
fi

for ((i = 0; i < $num; i++)); do
	http_port=$(find_available_port)
	mysql_port=$(find_available_port)
	start_databend_query $http_port $mysql_port "logs_$http_port" $node_group
done
