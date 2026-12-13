"""Verify the four single-process scan and migration paths across task runs."""

from contextlib import contextmanager
import http.server
import json
import os
from pathlib import Path
import signal
import stat
import subprocess
import threading
import time
import urllib.parse
import uuid

from copy_generation_result import Fault, Relay as CopyRelay
from copy_takeover import generations, rows, sql, wait_for
from scan_generation_result import Relay as ScanRelay, archived_reports, manifest, run_scan

ACTIONS = ("new", "changed", "deleted", "renamed")
NO_DELTA = (0, 0, 0, 0)


def contents(path):
    files = {}
    for file in path.iterdir():
        # 独立核对不更新 atime，保持生产流程的元数据校验输入。
        descriptor = os.open(file, os.O_RDONLY | os.O_NOATIME)
        with os.fdopen(descriptor, "rb") as stream:
            files[file.name] = (stream.read(), stat.S_IMODE(os.fstat(stream.fileno()).st_mode))
    return files


class StalledCompletion(Fault):
    def __init__(self):
        super().__init__()
        self.ready = threading.Event()
        self.release = threading.Event()


class CopyRelayWithCompletionStall(CopyRelay):
    def handle_database(self, body):
        fault = self.server.fault
        if isinstance(fault, StalledCompletion):
            query = (urllib.parse.unquote_plus(self.path).encode() + body[:2048]).upper()
            if b"FROM BASE_MIG_RESULT FINAL" in query and b"IS_DIR = TRUE" in query and b"COPY_EXECUTION_ID" in query:
                # 目录收尾查询仍在途时发出取消，且没有提交写入在上游排队。
                fault.ready.set()
                fault.release.wait(20)
                return
        super().handle_database(body)


def scan_baseline(database, mode, *, retained=False):
    if mode == "cluster":
        state, = rows(f"SELECT epoch FROM {database}.state FINAL WHERE job_id='scan_result'")
        table = "base"
        scope = " AND job_id='scan_result' AND NOT is_deleted"
    else:
        state, = rows(f"SELECT scan_epoch AS epoch FROM {database}.state_scan_result FINAL WHERE baseline_committed")
        table = "base_scan_result"
        scope = ""
    if retained:
        token = manifest(database, mode)["baseline_snapshot"]
        snapshot, = rows(
            f"SELECT name FROM system.tables WHERE database='{database}' AND endsWith(name,'{token}_base')"
        )
        table = snapshot["name"]
    entries = rows(
        f"SELECT relative_path,size FROM {database}.{table} FINAL WHERE is_regular_file{scope} ORDER BY relative_path"
    )
    return int(state["epoch"]), {row["relative_path"]: int(row["size"]) for row in entries}


def scan_events(database, mode, epoch):
    if mode == "cluster":
        table = "incremental"
        scope = f"job_id='scan_result' AND epoch={epoch}"
    else:
        table = "incremental_scan_result"
        scope = f"toUnixTimestamp64Nano(create_at)>={epoch}"
    return rows(f"SELECT relative_path,operation_type FROM {database}.{table} FINAL WHERE {scope} "
                "ORDER BY relative_path,operation_type")

def copy_evidence(database, job):
    state, = rows(
        f"SELECT scan_state,baseline_committed,copy_execution_id,state_version,copy_baseline_sequence "
        f"FROM {database}.state_{job} FINAL"
    )
    facts = rows(
        f"SELECT relative_path,copy_sequence,copy_execution_id,copy_path_confirmed,copy_data_confirmed "
        f"FROM {database}.base_{job} FINAL ORDER BY relative_path"
    )
    return state, facts


def delta_counts(detail):
    return tuple(detail[f"{action}_count"] for action in ACTIONS)


def check_report(report, mode, files, written, delta=None):
    detail = report["detail"]
    assert report["is_final"] and report["generation_commit_result"] == "committed", report
    assert (detail["kind"], detail["scanned_files"], detail["transferred_bytes"]) == (mode, files, written), detail
    assert report["task_error_count"] == detail["error_count"] == 0, report
    if delta is not None:
        assert delta_counts(detail) == delta, detail


def run_case(binary, output, database, copy_relay, scan_relay, mode, objects):
    output.mkdir()
    source, target = output / "source", output / "target"
    source.mkdir()
    target.mkdir()

    def write_config(name, relay, *, retain=True):
        config = output / f"{name}.toml"
        config.write_text(f"""
[sync]
is_source_reserved = {str(retain).lower()}
enable_integrity_check = true
[database]
enabled = true
batch_size = 20
[database.clickhouse]
mode = "{mode}"
{('cluster = "notification_cluster"' if mode == "cluster" else '')}
dsn = "http://127.0.0.1:{relay.server_port}"
database = "{database}"
username = "default"
""")
        return config

    config = write_config("config", copy_relay)
    move_config = write_config("move", copy_relay, retain=False)
    scan_config = write_config("scan-cancel", scan_relay)
    scan_attempts = set()
    copy_attempts = {}
    copy_baselines = {}

    def execute(name, command, *, options=(), scan_fault=False, copy_fault=None,
                retain=True, plan_mode="incremental", reasons=("retained_source_facts",),
                job=None, paths=None, cancel_when=None):
        if job is None:
            job = "scan_result" if command == "scan" else "mig_result"
        if paths is None:
            paths = (source,) if command == "scan" else (source, target)
        copy_relay.fault = StalledCompletion() if copy_fault == "stalled_completion" else Fault(copy_fault)
        fault = copy_relay.fault
        args = [str(binary), "-c", str(config if retain else move_config), command, "--id", job,
                *options, *(str(path) for path in paths)]
        environment = {key: value for key, value in os.environ.items() if not key.startswith("TERRASYNC_LAB_SCAN_")}
        if scan_fault:
            environment["TERRASYNC_LAB_SCAN_FAIL_AFTER_EVENTS"] = "1"
        environment["CARGO_MANIFEST_DIR"] = str(output / name / "fixture")
        log_path = output / f"{name}.log"
        with log_path.open("wb") as log:
            with subprocess.Popen(args, cwd=output, env=environment, stdout=log, stderr=subprocess.STDOUT) as process:
                try:
                    if copy_fault == "stalled_completion":
                        assert fault.ready.wait(20), log_path
                    if cancel_when is not None:
                        wait_for(cancel_when, f"no in-flight file data in {log_path}", seconds=20)
                    if copy_fault in ("stalled_completion", "active_data"):
                        process.send_signal(signal.SIGINT)
                    status = process.wait(timeout=10 if copy_fault in ("stalled_completion", "active_data") else 60)
                finally:
                    if process.poll() is None:
                        process.kill()
                        process.wait()
                    if copy_fault == "stalled_completion":
                        fault.release.set()
        if scan_fault:
            assert "Lab failure after durable events, before base update" in log_path.read_text(), log_path
        if copy_fault == "before":
            assert (fault.writes, fault.published, fault.denied) == (1, 0, 1), vars(fault)
        if copy_fault in ("stalled_completion", "active_data"):
            assert (fault.writes, fault.published) == (0, 0), vars(fault)
            assert status > 0, (name, status, log_path)
        else:
            assert (status != 0) == bool(scan_fault or copy_fault), (name, status, log_path)

        attempts = scan_attempts if command == "scan" else copy_attempts.setdefault(job, {})
        reports = [
            value for value in archived_reports(database, job)
            if value["callback_identity"]["attempt_id"] not in attempts
        ]
        evidence = {"exit_status": status, "reports": reports}
        if job == "scan_result":
            evidence["manifest"] = manifest(database, mode)
        assert reports, (name, log_path)
        identity, = {value["callback_identity"]["attempt_id"] for value in reports}
        report = max(reports, key=lambda value: value["callback_identity"]["sequence"])
        if scan_fault or copy_fault:
            assert report["is_final"] and report["generation_commit_result"] == "not_committed", report
            has_errors = bool(report["task_error_count"] or report["detail"]["error_count"])
            assert has_errors == (copy_fault != "active_data"), report
            if copy_fault == "stalled_completion":
                codes = {event["code"] for archived in reports
                         for event in (archived.get("diagnostics") or {}).get("events", [])}
                assert "clickhouse_termination_unconfirmed" in codes, reports
        if command == "scan":
            scan_attempts.add(identity)
        else:
            sequence = len(attempts) + 1
            known_generations = generations(database, job)
            assert [g["sequence"] for g in known_generations] == list(range(1, sequence + 1)), known_generations
            generation = known_generations[-1]
            execution = generation["request"]["execution_id"]
            assert execution not in attempts, generation
            attempts[execution] = sequence
            phase = {None: "completed", "before": "failed", "stalled_completion": "failed", "active_data": "cancelled"}[copy_fault]
            assert generation["phase"] == phase and generation["baseline_prepared"], generation
            assert generation["request"]["source_cleanup"] == ("retain" if retain else "delete_selected_ready"), generation
            assert generation["request"]["contract"]["verification"] == "full", generation
            assert generation["request"]["runtime"]["transfer_mode"] == "Direct", generation
            assert generation["plan"]["mode"] == plan_mode, generation
            assert generation["plan"]["reasons"] == list(reasons), generation
            migration = report["migration"]
            assert (migration["execution_id"], migration["generation"], migration["phase"]) == (
                execution, sequence, phase,
            ), report
            assert migration["plan"] == generation["plan"], report
            state, facts = copy_evidence(database, job)
            if plan_mode == "full":
                copy_baselines[job] = sequence
            copy_baseline = copy_baselines[job]
            assert state["copy_execution_id"] == execution, state
            assert int(state["state_version"]) == 3 * sequence + (copy_fault is None), state
            assert bool(state["baseline_committed"]) == (copy_fault is None), state
            assert int(state["copy_baseline_sequence"]) == copy_baseline, state
            for fact in facts:
                assert copy_baseline <= int(fact["copy_sequence"]) <= sequence, fact
                assert attempts[fact["copy_execution_id"]] == int(fact["copy_sequence"]), fact
            evidence.update(generation=generation, state=state, facts=facts)
        (output / f"{name}.json").write_text(json.dumps(evidence, indent=2) + "\n")
        return report, evidence

    def scan(name, **kwargs):
        return execute(name, "scan", **kwargs)[0]

    def copy(name, **kwargs):
        return execute(name, "sync", **kwargs)

    def write(name, value):
        path = source / name
        path.write_bytes(value)
        path.chmod(0o640)

    def expect_scan_baseline(previous, files):
        current = scan_baseline(database, mode)
        assert current[0] > previous
        assert current[1] == {name: len(data) for name, (data, _) in files.items()}, current
        return current

    def expect_confirmed(evidence, files):
        confirmed = {fact["relative_path"] for fact in evidence["facts"]
                     if fact["copy_path_confirmed"] and fact["copy_data_confirmed"]}
        assert confirmed == set(files), evidence

    for name, value in (("stable", b"same"), ("changed", b"before"), ("missing", b"gone")):
        write(name, value)
    initial = contents(source)
    check_report(scan("scan-full"), "Full", 3, 0)
    first_scan = expect_scan_baseline(0, initial)
    report, full = copy("copy-full", plan_mode="full", reasons=("first_generation",))
    check_report(report, "Full", 3, sum(len(data) for data, _ in initial.values()))
    expect_confirmed(full, initial)
    assert contents(target) == contents(source) == initial

    check_report(scan("scan-unchanged"), "Incremental", 3, 0, NO_DELTA)
    previous_scan = expect_scan_baseline(first_scan[0], initial)
    report, unchanged = copy("copy-unchanged")
    check_report(report, "Incremental", 3, 0, NO_DELTA)
    expect_confirmed(unchanged, initial)

    changed = b"changed after baseline"
    added = b"added"
    write("changed", changed)
    write("added", added)
    (source / "missing").unlink()
    current = contents(source)
    scan("scan-rejected", scan_fault=True)
    assert scan_baseline(database, mode) == previous_scan
    check_report(scan("scan-retry"), "Incremental", 3, 0, (1, 1, 1, 0))
    recovered_scan = expect_scan_baseline(previous_scan[0], current)
    events = scan_events(database, mode, recovered_scan[0])
    assert [(event["relative_path"], event["operation_type"]) for event in events] == [
        ("added", "new"), ("changed", "data_changed"), ("missing", "deleted"),
    ], events
    (output / "scan-retry-events.json").write_text(json.dumps(events, indent=2) + "\n")
    check_report(scan("scan-after-retry"), "Incremental", 3, 0, NO_DELTA)
    previous_scan = expect_scan_baseline(recovered_scan[0], current)
    assert contents(target) == initial, contents(target)

    report, changed_copy = copy("copy-changed")
    check_report(report, "Incremental", 3, len(changed) + len(added), (1, 1, 1, 0))
    expect_confirmed(changed_copy, current)
    assert contents(target) == contents(source) == current

    write("changed", b"changed before rejection")
    current = contents(source)
    report, rejected = copy("copy-rejected", copy_fault="before")
    assert report["detail"]["transferred_bytes"] == len(b"changed before rejection"), report
    assert delta_counts(report["detail"]) == (0, 1, 0, 0), report
    assert rejected["state"]["scan_state"] == changed_copy["state"]["scan_state"], rejected
    expect_confirmed(rejected, current)
    assert contents(target) == current, contents(target)
    report, retry = copy("copy-retry")
    check_report(report, "Incremental", 3, 0, NO_DELTA)
    expect_confirmed(retry, current)
    assert retry["state"]["scan_state"] != rejected["state"]["scan_state"], retry

    write("cancelled", b"new arrival during interrupted round")
    current = contents(source)
    cancelled_scan = run_scan(binary, output, scan_config, source, database, "scan-cancelled",
                              scan_relay, fault="cancel-before", outcome="not_committed", failed=True)
    scan_attempts.add(cancelled_scan["callback_identity"]["attempt_id"])
    assert scan_baseline(database, mode, retained=True) == previous_scan
    check_report(scan("scan-after-cancel"), "Incremental", 4, 0, (1, 1, 0, 0))
    expect_scan_baseline(previous_scan[0], current)

    report, interrupted = copy("copy-stalled-completion-cancelled", copy_fault="stalled_completion")
    detail = report["detail"]
    assert detail["scanned_files"] == 4 and delta_counts(detail) == (1, 0, 0, 0), report
    assert detail["transferred_bytes"] == len(current["cancelled"][0]), report
    assert interrupted["state"]["scan_state"] == retry["state"]["scan_state"], interrupted
    expect_confirmed(interrupted, current)
    assert contents(target) == contents(source) == current
    report, after_interrupt = copy("copy-after-cancel")
    check_report(report, "Incremental", 4, 0, NO_DELTA)
    expect_confirmed(after_interrupt, current)
    assert after_interrupt["state"]["scan_state"] != interrupted["state"]["scan_state"], after_interrupt

    exclude_stable = ("--exclude", 'name=="stable"')
    previous_scan = scan_baseline(database, mode)
    check_report(scan("scan-filtered", options=exclude_stable), "Incremental", 3, 0, (0, 0, 1, 0))
    selected = {name: value for name, value in current.items() if name != "stable"}
    filtered_scan = expect_scan_baseline(previous_scan[0], selected)
    assert contents(source) == contents(target) == current
    check_report(scan("scan-unfiltered"), "Incremental", 4, 0, (1, 0, 0, 0))
    expect_scan_baseline(filtered_scan[0], current)

    (source / "stable").unlink()
    report, filtered = copy("copy-filtered", options=exclude_stable,
                            reasons=("retained_source_facts", "filtered_selection", "selection_changed"))
    check_report(report, "Incremental", 3, 0, NO_DELTA)
    assert filtered["generation"]["plan"]["target_cleanup"] == "preserve", filtered
    retention = [
        event["retention"] for archived in filtered["reports"]
        for event in (archived.get("diagnostics") or {}).get("events", [])
        if event["code"] == "target_preserved"
    ]
    assert any(item["reason"] == "filtered_selection" and item["scope"] == "source_range"
               and item["source_presence"] == "unknown" for item in retention), filtered
    expect_confirmed(filtered, current)
    assert contents(source) == selected
    assert contents(target) == current, contents(target)

    # 构造已复制文件之后发生的访问时间漂移，不改变内容、模式或修改时间。
    changed_source = source / "added"
    saved = changed_source.stat()
    os.utime(changed_source, ns=(saved.st_atime_ns + 3_600_000_000_000, saved.st_mtime_ns))
    report, moved = copy("copy-remove-source", retain=False,
                         reasons=("retained_source_facts", "selection_changed", "source_cleanup"))
    check_report(report, "Incremental", 3, 0, NO_DELTA)
    assert moved["generation"]["plan"]["target_cleanup"] == "preserve" and not moved["facts"], moved
    assert contents(source) == {} and contents(target) == current
    write("after-move", b"new after source removal")
    report, restarted = copy("copy-after-move", plan_mode="full", reasons=("previous_source_deleted",))
    check_report(report, "Full", 1, len(b"new after source removal"))
    assert restarted["generation"]["plan"]["target_cleanup"] == "preserve", restarted
    expect_confirmed(restarted, contents(source))
    assert contents(target) == {**current, **contents(source)}
    verify_active_copy_cancellation(execute, output)
    verify_object_versions(execute, mode, objects)
    print(f"{mode}: full/incremental scan and migration, failure, cancellation, selection, source policy and versions verified",
          flush=True)


def verify_active_copy_cancellation(execute, output):
    source, target = output / "active-source", output / "active-target"
    source.mkdir()
    target.mkdir()
    paths = (source, target)
    payload = b"migration fixture " * 400_000
    for job, strategy in (("active_full", "full"), ("active_incremental", "incremental")):
        old = target / "payload"
        if old.exists():
            old.unlink()
            (source / "payload").unlink()
        if strategy == "incremental":
            (source / "baseline").write_bytes(b"already there")
            report, _ = execute(f"{job}-baseline", "sync", job=job, paths=paths, plan_mode="full",
                                reasons=("first_generation",))
            check_report(report, "Full", 1, len(b"already there"))
        previous = contents(target)
        (source / "payload").write_bytes(payload)
        reasons = ("first_generation",) if strategy == "full" else ("retained_source_facts",)

        def started():
            for path in target.iterdir():
                try:
                    size = path.stat().st_size
                except FileNotFoundError:
                    continue
                if path.name != "baseline" and 0 < size < len(payload):
                    return True
            return False

        report, stopped = execute(f"{job}-cancelled", "sync", job=job, paths=paths,
                                  options=("--qos", "256KiB/s", "--block-size", "64KiB"),
                                  copy_fault="active_data", plan_mode=strategy, reasons=reasons, cancel_when=started)
        assert report["detail"]["transferred_bytes"] == report["in_flight_bytes"] == 0, report
        assert not any(fact["relative_path"] == "payload" and fact["copy_data_confirmed"]
                       for fact in stopped["facts"]), stopped
        assert contents(target) == previous, target
        report, _ = execute(f"{job}-retry", "sync", job=job, paths=paths)
        check_report(report, "Incremental", len(previous) + 1, len(payload), (1, 0, 0, 0))
        assert contents(target) == contents(source), target


def verify_object_versions(execute, mode, objects):
    client, buckets, urls = objects
    key = f"{mode}/payload"
    payloads = [b"old object version", b"current version", b"new current version"]
    first_generation = ("first_generation",)

    def publish(payload):
        client.put_object(Bucket=buckets["source"], Key=key, Body=payload)

    def versions(kind):
        listed = client.list_object_versions(Bucket=buckets[kind], Prefix=key)
        assert not listed.get("DeleteMarkers"), listed
        result = []
        for version in listed["Versions"]:
            assert version["Key"] == key, version
            body = client.get_object(Bucket=buckets[kind], Key=key, VersionId=version["VersionId"])["Body"]
            with body:
                result.append(body.read())
        return result

    for payload in payloads[:2]:
        publish(payload)
    roots = {kind: f"{url}/{mode}" for kind, url in urls.items()}
    report, _ = execute("version-scan-full", "scan", job="version_scan", paths=(roots["source"],))
    check_report(report, "Full", 1, 0)
    for kind in ("history", "latest"):
        expected = payloads[:2] if kind == "history" else payloads[1:2]
        report, evidence = execute(f"version-{kind}-full", "sync", job=f"version_{kind}",
                                   paths=(roots["source"], roots[kind]), plan_mode="full", reasons=first_generation)
        check_report(report, "Full", 1, sum(map(len, expected)))
        assert report["migration"]["target_history"] == (kind == "history"), report
        assert len(evidence["facts"]) == len(expected), evidence
        assert versions(kind) == expected[::-1], kind

    publish(payloads[-1])
    report, _ = execute("version-scan-incremental", "scan", job="version_scan", paths=(roots["source"],))
    check_report(report, "Incremental", 1, 0, (1, 0, 0, 0))
    for kind in ("history", "latest"):
        for suffix, transferred in (("changed", len(payloads[-1])), ("unchanged", 0)):
            report, evidence = execute(f"version-{kind}-{suffix}", "sync", job=f"version_{kind}",
                                       paths=(roots["source"], roots[kind]))
            delta = NO_DELTA
            if transferred:
                delta = (1, 0, 0, 0) if kind == "history" else (0, 1, 0, 0)
            check_report(report, "Incremental", 1, transferred, delta)
            expected = payloads if kind == "history" else payloads[-1:]
            assert len(evidence["facts"]) == len(expected), evidence
            assert versions(kind) == expected[::-1], (kind, suffix)
    assert versions("source") == payloads[::-1]


@contextmanager
def versioned_buckets():
    import boto3
    from botocore.config import Config
    from botocore.exceptions import EndpointConnectionError

    user, password = "migration-test", "migration-test-isolated-only"
    client = boto3.client("s3", endpoint_url="http://127.0.0.1:19000",
                          aws_access_key_id=user, aws_secret_access_key=password,
                          region_name="us-east-1",
                          config=Config(s3={"addressing_style": "path"}, proxies={},
                                        connect_timeout=2, read_timeout=5, retries={"total_max_attempts": 1}))
    for attempt in range(60):
        try:
            client.list_buckets()
            break
        except EndpointConnectionError:
            if attempt == 59:
                raise
            time.sleep(0.25)

    buckets = {}
    try:
        for kind in ("source", "history", "latest"):
            bucket = f"baseline-{kind}-{uuid.uuid4().hex}"
            client.create_bucket(Bucket=bucket)
            buckets[kind] = bucket
            if kind != "latest":
                client.put_bucket_versioning(Bucket=bucket, VersioningConfiguration={"Status": "Enabled"})
        urls = {kind: f"s3://{user}:{password}@{bucket}.127.0.0.1:19000" for kind, bucket in buckets.items()}
        yield client, buckets, urls
    finally:
        for bucket in buckets.values():
            listed = client.list_object_versions(Bucket=bucket)
            for obj in listed.get("Versions", []) + listed.get("DeleteMarkers", []):
                client.delete_object(Bucket=bucket, Key=obj["Key"], VersionId=obj["VersionId"])
            client.delete_bucket(Bucket=bucket)


def run():
    binary = Path(os.environ["LAB_TERRASYNC_BIN"]).resolve(strict=True)
    output = Path(os.environ["LAB_MIGRATION_BASELINE_LOG_DIR"]).resolve()
    output.mkdir(parents=True, exist_ok=False)
    with (
        http.server.ThreadingHTTPServer(("127.0.0.1", 0), CopyRelayWithCompletionStall) as copy_relay,
        http.server.ThreadingHTTPServer(("127.0.0.1", 0), ScanRelay) as scan_relay,
        versioned_buckets() as objects,
    ):
        for relay in (copy_relay, scan_relay):
            relay.callbacks = []
            threading.Thread(target=relay.serve_forever, daemon=True).start()
        try:
            for mode in ("single", "cluster"):
                database = f"ts_migration_baseline_{uuid.uuid4().hex}"
                cluster = " ON CLUSTER notification_cluster" if mode == "cluster" else ""
                sql(f"CREATE DATABASE {database}{cluster}")
                scan_relay.mode = mode
                try:
                    run_case(binary, output / mode, database, copy_relay, scan_relay, mode, objects)
                finally:
                    sql(f"DROP DATABASE {database}{cluster} SYNC")
        finally:
            copy_relay.shutdown()
            scan_relay.shutdown()
