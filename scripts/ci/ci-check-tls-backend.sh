#!/bin/bash
# Copyright 2020-2025 The Databend Authors.
# SPDX-License-Identifier: Apache-2.0.

# Checks the TLS backend in the dependency graph.
#
# - TLS runs on rustls with the aws-lc-rs provider, which provides the post-quantum key
#   exchange (X25519MLKEM768). See `databend_common_base::tls`.
# - OpenSSL must stay out. Cargo features are additive, so one dependency that asks for
#   reqwest's default TLS backend (`native-tls`) brings it back for the whole graph.

set -e

cd "$(dirname "$0")/../.." || exit

banned=(openssl openssl-sys native-tls native-tls-crate hyper-tls)
required=(aws-lc-rs)

found=()
for crate in "${banned[@]}"; do
	if grep -qx "name = \"$crate\"" Cargo.lock; then
		found+=("$crate")
	fi
done

if [[ ${#found[@]} -ne 0 ]]; then
	echo "Found banned crates in Cargo.lock: ${found[*]}" >&2
	echo >&2
	echo "TLS must run on rustls; OpenSSL must not come back into the graph." >&2
	echo "To find the dependent crate:" >&2
	echo "  cargo tree --workspace --target x86_64-unknown-linux-gnu -e normal,build,features -i openssl-sys" >&2
	echo >&2
	echo "Fix it by asking the dependency for a rustls backend instead, e.g." >&2
	echo '  reqwest = { version = "0.12", default-features = false, features = ["rustls-tls-native-roots-no-provider"] }' >&2
	echo "and, if it is a third-party crate that does not allow this, send it upstream or patch it." >&2
	exit 1
fi

for crate in "${required[@]}"; do
	if ! grep -qx "name = \"$crate\"" Cargo.lock; then
		echo "Missing required crate in Cargo.lock: $crate" >&2
		echo "TLS needs the aws-lc-rs provider of rustls for post-quantum key exchange." >&2
		exit 1
	fi
done

echo "TLS backend: rustls + aws-lc-rs, no OpenSSL"
