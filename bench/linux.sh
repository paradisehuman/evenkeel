#!/bin/sh
# Runs benchmark scenarios in a Linux container. On a Mac this keeps VPN and
# firewall extensions, which inspect every new connection, out of the numbers.
# The image is built from scratch, so nothing is downloaded.
#
#   bench/linux.sh overhead slow failover idle tune
set -eu
cd "$(dirname "$0")/.."
dir=$(mktemp -d)
trap 'rm -rf "$dir"; docker rmi -f evenkeel-bench > /dev/null 2>&1 || true' EXIT
export CGO_ENABLED=0 GOOS=linux
go build -o "$dir/bench" ./bench
go build -o "$dir/evenkeel" ./cmd/evenkeel
printf 'FROM scratch\nCOPY bench evenkeel /\nENV EVENKEEL=/evenkeel\nENTRYPOINT ["/bench"]\n' > "$dir/Dockerfile"
docker build -q -t evenkeel-bench "$dir" > /dev/null
for scenario in "$@"; do
	printf '\n## %s\n\n' "$scenario"
	docker run --rm --init --tmpfs /tmp --ulimit nofile=65536:65536 evenkeel-bench "$scenario"
done
