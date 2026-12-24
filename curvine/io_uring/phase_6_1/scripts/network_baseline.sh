#!/usr/bin/env bash
set -euo pipefail

readonly role=${1:?usage: network_baseline.sh server|client [server-private-ip] [output-dir]}
readonly server_ip=${2:-${SERVER_PRIVATE_IP:-}}
readonly output=${3:-./network-baseline}
readonly port=${IPERF_PORT:-5201}
mkdir -p "$output"

case "$role" in
    server)
        [[ -n "$server_ip" ]]
        iperf3 -s -1 -B "$server_ip" -p "$port" \
            | tee "$output/iperf3-server.txt"
        ;;
    client)
        [[ -n "$server_ip" ]]
        iperf3 -c "$server_ip" -p "$port" -t 10 -J \
            > "$output/iperf3-client.json"
        python3 - "$output/iperf3-client.json" <<'PY'
import json
import sys
value = json.load(open(sys.argv[1]))["end"]
sent = value["sum_sent"]
received = value["sum_received"]
print(json.dumps({
    "sent_gbps": sent["bits_per_second"] / 1e9,
    "received_gbps": received["bits_per_second"] / 1e9,
    "retransmits": sent["retransmits"],
}, indent=2))
PY
        ;;
    *)
        echo "role must be server or client" >&2
        exit 2
        ;;
esac
