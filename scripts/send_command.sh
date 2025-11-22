#!/bin/bash
set -euo pipefail

if [ "$#" -lt 2 ]; then
  echo "Usage: $0 <server_addr> <command...>"
  exit 1
fi

SERVER_ADDR="$1"
shift
COMMAND="$*"

python3 - "$SERVER_ADDR" "$COMMAND" <<'PY'
import json
import socket
import sys
import time

if len(sys.argv) < 3:
    print("Missing arguments for Python helper")
    sys.exit(1)

server_addr = sys.argv[1]
command = sys.argv[2]

if ":" not in server_addr:
    print("Invalid server address. Use host:port")
    sys.exit(1)

host, port = server_addr.rsplit(":", 1)

try:
    port = int(port)
except ValueError:
    print(f"Invalid port number: {port}")
    sys.exit(1)

payload = {
    "method": "ExecuteCommand",
    "params": {"Command": command},
    "id": int(time.time() * 1_000_000),
}

encoded = json.dumps(payload).encode("utf-8")

with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as sock:
    sock.settimeout(2.0)
    sock.sendto(encoded, (host, port))
    try:
        data, _ = sock.recvfrom(4096)
    except socket.timeout:
        print("Command sent, but no response received (timeout).")
        sys.exit(0)

    try:
        response = json.loads(data.decode("utf-8"))
    except json.JSONDecodeError as exc:
        print(f"Failed to decode response: {exc}")
        print(data.decode("utf-8", errors="replace"))
        sys.exit(1)

    if response.get("error"):
        print(f"Server error: {response['error']}")
        sys.exit(1)

    result = response.get("result")
    if isinstance(result, dict) and "Message" in result:
        print(result["Message"])
    else:
        print(json.dumps(result, indent=2))
PY
