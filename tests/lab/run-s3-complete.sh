#!/usr/bin/env bash
# Called under the shared lab lock, after prepare-run.sh.
set -euo pipefail
umask 077
source "$(dirname "$0")/common.sh"
run_id="${1:?run id required}"
validate_run_id "$run_id"
require_s3_credentials
binary="${DEEPSYNC_BINARY:-${CARGO_TARGET_DIR:-target}/release/deepsync}"
directory="$LAB_NFS3_EXPORT/ci/$run_id/slow-complete"
prefix="ci/$run_id/slow-complete/"
cleanup() {
  local status=$?
  rm -rf -- "$work"
  python3 tests/lab/s3_helper.py abort-multipart-prefix --endpoint "$LAB_DEST_DATA" \
    --bucket "$LAB_S3_BUCKET" --prefix "$prefix" || status=1
  python3 tests/lab/s3_helper.py delete-prefix --endpoint "$LAB_DEST_DATA" \
    --bucket "$LAB_S3_BUCKET" --prefix "$prefix" || status=1
  exit "$status"
}
python3 tests/lab/s3_helper.py verify-clean-prefix --endpoint "$LAB_DEST_DATA" \
  --bucket "$LAB_S3_BUCKET" --prefix "$prefix"
work="$(mktemp -d)"
trap cleanup EXIT
ssh_lab_root "$LAB_SOURCE_MGMT" \
  "mkdir '$directory' && printf '%s' '$run_id' > '$directory/payload' &&
   truncate -s 4294967296 '$directory/payload' && chmod 755 '$directory' && chmod 644 '$directory/payload'"
expected="$(ssh_lab_root "$LAB_SOURCE_MGMT" "sha256sum '$directory/payload'" | cut -d' ' -f1)"
printf '[sync]\nis_source_reserved = true\n[database]\nenabled = false\n' > "$work/config.toml"
unset S3_OPERATION_TIMEOUT
python3 tests/lab/s3_complete.py --binary "$binary" --config "$work/config.toml" \
  --source "nfs://${LAB_SOURCE_DATA}${LAB_NFS3_EXPORT}:/ci/$run_id/slow-complete?version=3&noresvport=true" \
  --endpoint "$LAB_DEST_DATA:9000" --bucket "$LAB_S3_BUCKET" --prefix "${prefix%/}" \
  --size 4294967296 --sha256 "$expected" --delay 70
ssh_lab_root "$LAB_SOURCE_MGMT" "test -f '$directory/payload'"
