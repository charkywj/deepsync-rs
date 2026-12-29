#!/usr/bin/env bash
source "$(dirname "${BASH_SOURCE[0]}")/common.sh"

matrix_paths() {
  run_id="$1"
  validate_run_id "$run_id"
  repo_root="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
  lab_root="/tmp/deepsync-lab/$run_id/single-process-matrix"
  state_home="${TS_SINGLE_STATE_ROOT:-$HOME/.local/state/deepsync-single-matrix}"
  state_root="$state_home/$run_id"
  results_root="$state_root/evidence"
  aggregate="$results_root/matrix.json"
  binary="$state_root/driver"
  export TS_SINGLE_MATRIX_RUN_ID="$run_id" TS_SINGLE_CIFS_RECEIPT="$state_root/cifs-receipt.json"
  export LAB_CIFS_NIGHTLY_USERNAME LAB_CIFS_NIGHTLY_PASSWORD
  export LAB_HDFS_LOCATION LAB_HDFS_ADMIN_USER LAB_HDFS_CONFIG_DIR LAB_HDFS_KEYTAB
  export LAB_HDFS_BASE_PATH
  if [[ -z "${LAB_HDFS_NAMESPACE_ANCHOR:-}" && -z "${LAB_HDFS_BLOCK_POOL_ID:-}" ]]; then
    unset LAB_HDFS_NAMESPACE_ANCHOR LAB_HDFS_BLOCK_POOL_ID
  fi
  hdfs_scope="${run_id%%-*}-$(printf %s "$run_id" | sha256sum | cut -d' ' -f1)-matrix"
  nfs40_uid="$(id -u)"
  nfs40_gid="$(id -g)"
  nfs40_mount="nfs://$LAB_NFS40_DATA$LAB_NFS40_EXPORT?version=4.0&noresvport=true&uid=$nfs40_uid&gid=$nfs40_gid"
  matrix_prefix="ci/$run_id/single-process-matrix"
}

evidence() {
  local command="$1"
  shift
  python3 "$repo_root/tests/lab/single-matrix-evidence.py" "$command" "$results_root" "$@"
}

watch_matrix_cancellation() {
  cancelled=false
  trap 'cancelled=true' INT TERM HUP
}

run_bounded() {
  local deadline="$1" parent="$BASHPID"
  shift
  [[ "$cancelled" == false ]] || return 143
  # 监督进程独立于调用方的进程组。即使调用方被杀，它仍持锁直到操作及 worker 退出。
  setsid python3 "$repo_root/tests/lab/run-single-matrix-operation.py" \
    "$parent" "$deadline" "${matrix_kill_grace:-4}" "$@" &
  wait_matrix_child "$!"
}

wait_matrix_child() {
  local pid="$1" status=0
  if [[ "$cancelled" == false ]]; then
    wait "$pid" || status=$?
  fi
  if [[ "$cancelled" == true ]]; then
    kill -TERM "$pid" 2>/dev/null || true
    while kill -0 "$pid" 2>/dev/null; do
      wait "$pid" || true
    done
    return 143
  fi
  return "$status"
}

record_operation() {
  local name="$1" mutates="$2" deadline="$3" attempt status=0
  shift 3
  local endpoints=()
  while [[ "$1" != -- ]]; do endpoints+=("$1"); shift; done
  shift
  attempt="$(evidence begin "$name" "$mutates" "${endpoints[@]}")" || return
  # 下游原始输出只进入私有临时文件。公开证据仅保留允许列表中的诊断字段。
  run_bounded "$deadline" "$@" >"$raw_log" 2>&1 || status=$?
  if (( status == 0 )) && [[ "${2:-}" == --delete-verified-hdfs-run ]] &&
    ! grep -Fxq -- 'HDFS_CLEANUP_VERIFIED' "$raw_log"; then
    status=1
  fi
  evidence finish "$attempt" "$status" "$raw_log" || return
  return "$status"
}

matrix_hdfs_base() {
  local root
  root="$(hdfs_run_root "$hdfs_scope")" || return
  printf '%s\n' "${root%/$hdfs_scope/hdfs}"
}

matrix_driver_sha() {
  sha256sum <"$binary" | cut -d' ' -f1
}

delete_matrix_hdfs() {
  record_operation hdfs.delete true 45s hdfs:destination -- "$binary" "$1" "$hdfs_base" "$hdfs_scope"
}

cifs_action() {
  local action="$1" role="$2" deadline="$3" mutates=false operation="$1"
  case "$action" in claim|delete) mutates=true ;; esac
  if [[ "$action" == confirm ]]; then operation=delete; fi
  record_operation "cifs.$operation.$role" "$mutates" "$deadline" "cifs_fas2750:$role" -- \
    "$binary" "--$action-cifs-run" "$run_id" "$role"
}
