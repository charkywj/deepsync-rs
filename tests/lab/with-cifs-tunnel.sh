#!/usr/bin/env bash
# Run a lab command with DXN CIFS reachable through the approved data-network
# SSH gateway. The CIFS clients still target the CTDB VIPs; a root-installed
# nft redirect sends those connections to loopback forwards owned by this user.
set -euo pipefail
umask 077

gateway="${LAB_CIFS_TUNNEL_GATEWAY:-10.128.135.164}"
forward_user="${LAB_CIFS_TUNNEL_USER:-terrasync-fwd}"
ci_dir="${LAB_CIFS_TUNNEL_CI_DIR:-${LAB_HDFS_CI_DIR:-$HOME/.local/share/terrasync-hdfs-ci}}"
source_data="${LAB_CIFS_SOURCE_DATA:-10.30.3.151}"
dest_data="${LAB_CIFS_DEST_DATA:-10.30.3.152}"
source_port="${LAB_CIFS_TUNNEL_SOURCE_PORT:-14451}"
dest_port="${LAB_CIFS_TUNNEL_DEST_PORT:-14452}"
ssh_pid=""

for file in "$ci_dir/tunnel_key" "$ci_dir/known_hosts"; do
  [[ -r "$file" ]] || { echo "CIFS tunnel prerequisite unavailable: $file" >&2; exit 2; }
done
[[ $# -gt 0 ]] || { echo 'CIFS tunnel requires a command' >&2; exit 2; }

cleanup() {
  local status=$?
  trap - EXIT INT TERM HUP
  if [[ -n "$ssh_pid" ]]; then
    kill "$ssh_pid" 2>/dev/null || true
    wait "$ssh_pid" 2>/dev/null || true
  fi
  exit "$status"
}
trap cleanup EXIT INT TERM HUP

rules="$(sudo -n /usr/sbin/nft list table inet terrasync_cifs)" || {
  echo 'CIFS tunnel firewall cannot be verified' >&2
  exit 2
}
normalized="$(printf '%s' "$rules" | python3 -c 'import sys; print(" ".join(sys.stdin.read().split()))')"
expected="table inet terrasync_cifs { chain output { type nat hook output priority dstnat; policy accept; ip daddr $source_data tcp dport 445 meta skuid $(id -u) redirect to :$source_port ip daddr $dest_data tcp dport 445 meta skuid $(id -u) redirect to :$dest_port } }"
[[ "$normalized" == "$expected" ]] || {
  echo 'CIFS tunnel firewall configuration differs from the approved rules' >&2
  exit 2
}

ssh -N -T -i "$ci_dir/tunnel_key" \
  -o BatchMode=yes -o IdentitiesOnly=yes -o ConnectTimeout=10 -o ExitOnForwardFailure=yes \
  -o ServerAliveInterval=10 -o ServerAliveCountMax=3 -o StrictHostKeyChecking=yes \
  -o "UserKnownHostsFile=$ci_dir/known_hosts" \
  -L "127.0.0.1:$source_port:$source_data:445" \
  -L "127.0.0.1:$dest_port:$dest_data:445" \
  "$forward_user@$gateway" &
ssh_pid=$!

for _ in $(seq 1 100); do
  kill -0 "$ssh_pid" 2>/dev/null || { wait "$ssh_pid" || true; echo 'CIFS tunnel failed to start' >&2; exit 1; }
  if (echo > "/dev/tcp/127.0.0.1/$source_port") 2>/dev/null &&
    (echo > "/dev/tcp/127.0.0.1/$dest_port") 2>/dev/null; then
    break
  fi
  sleep 0.1
done
for port in "$source_port" "$dest_port"; do
  (echo > "/dev/tcp/127.0.0.1/$port") 2>/dev/null || { echo 'CIFS tunnel did not become ready' >&2; exit 1; }
done

"$@"
