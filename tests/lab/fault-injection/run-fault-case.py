#!/usr/bin/env python3
"""故障注入用例引擎(manifest 驱动,零第三方依赖)。

用例即数据:manifest/*.json 声明关键字、步骤与校验;本引擎负责生命周期:
  preflight -> 持 flock -> workdir/数据集 -> steps -> checks -> verdict.json -> cleanup

模式:
  --list                 列出全部用例
  --describe             打印被选用例的 JSON(需 --case 或 --keywords)
  --dry-run              打印执行计划与 preflight 阻塞项(exit 0,不执行)
  --run                  实际执行(exit: 0 通过 / 1 失败 / 2 阻塞或错误)

选取:
  --case ID
  --keywords phase=scan.full,fault_layer=host-power
      列表值关键字按任一元素相交匹配;* 匹配一切;给定的每个维度都必须命中。
  --gate ci|nightly|release|manual
      按门禁过滤,可与 --case/--keywords 组合;nightly 批量挂接用 --gate nightly。

模板变量(优先级 --var > 内置 > 环境变量):
  ${ENGINE_DIR} ${EVIDENCE_DIR} ${WORK_DIR} ${RUN_ID} ${CASE_ID} ${DATASET_DIR} ${DEEPSYNC_BIN}

step 种类: spawn / expect-exit / hook / sleep
check 种类: command / hook
hook 契约: hooks/<name>.py 接收 --args '<json>'(已模板解析);环境变量 FI_EVIDENCE_DIR /
FI_CASE_ID / FI_RUN_ID / FI_HOOK;exit 0 为通过;可向 EVIDENCE_DIR 写 measurements.json
(引擎合并进 verdict 的 measurements,缺省补 detection_ms/recovery_ms/cancel_ms 等 null)。
trigger 条件原样传给 hook,由 hook 自行评估(必须事件触发,禁止 sleep 定时注入)。

证据目录: evidence/<run-id>/<case-id>/{plan.json, verdict.json, *.log, measurements.json}
锁: 默认 evidence/.lock;真实 lab 请设 FI_LOCK_FILE=/tmp/terrasync-lab-tests.lock 复用跨仓库锁。
"""

from __future__ import annotations

import argparse
import fcntl
import json
import os
import re
import shlex
import shutil
import signal
import subprocess
import sys
import time
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Dict, List, Optional, Tuple

ENGINE_DIR = Path(__file__).resolve().parent
MANIFEST_DIR = ENGINE_DIR / "manifest"
HOOK_DIR = ENGINE_DIR / "hooks"
EVIDENCE_ROOT = ENGINE_DIR / "evidence"

GATES = ("ci", "nightly", "release", "manual")
REQUIRED_KEYWORDS = ("phase", "fault_layer", "fault_point", "fault_mode", "protocol_path",
                     "ch_deployment", "verify", "dataset")
STEP_KINDS = ("spawn", "expect-exit", "hook", "sleep")
CHECK_KINDS = ("command", "hook")
MEASUREMENT_KEYS = ("detection_ms", "recovery_ms", "cancel_ms", "injection_target", "injection_method")
VAR_RE = re.compile(r"\$\{([A-Za-z_][A-Za-z0-9_]*)\}")


class Blocked(Exception):
    """preflight 不通过或资源不可用;引擎拒绝执行。"""


@dataclass
class Case:
    id: str
    title: str
    gate: str
    keywords: Dict[str, Any]
    preconditions: List[str]
    budget: Dict[str, str]
    dataset: Optional[str]
    workdir_files: Dict[str, str]
    variables: Dict[str, str]
    steps: List[Dict[str, Any]]
    checks: List[Dict[str, Any]]
    cleanup: List[Any]
    uncovered: List[str]
    notes: List[str]
    source: str
    raw: Dict[str, Any]

    @property
    def label(self) -> str:
        return f"{self.id} [{self.gate}] {self.title}"


def utcnow() -> str:
    return time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())


def load_cases(manifest_dir: Path = MANIFEST_DIR) -> List[Case]:
    cases: List[Case] = []
    seen: Dict[str, str] = {}
    if manifest_dir == MANIFEST_DIR and not (manifest_dir / "smb-lisa.json").is_file():
        raise Blocked("missing smb-lisa.json")
    for path in sorted(manifest_dir.glob("*.json")):
        try:
            data = json.loads(path.read_text(encoding="utf-8"))
        except json.JSONDecodeError as exc:
            raise Blocked(f"{path.name}: JSON 解析失败: {exc}") from exc
        if path.name == "smb-lisa.json":
            from smb_cases import generate
            expected = sorted(generate(), key=lambda item: item["id"])
            if data.get("cases") != expected:
                raise Blocked("SMB manifest 不完整或编号漂移，请核对 smb_cases.py 与生成结果")
        for index, item in enumerate(data.get("cases", [])):
            source = f"{path.name}#{index}"
            if not isinstance(item, dict) or "id" not in item:
                raise Blocked(f"{path.name}: 第 {index} 个用例缺少 id")
            case_id = item["id"]
            if case_id in seen:
                raise Blocked(f"用例 id 重复: {case_id}({seen[case_id]} 与 {source})")
            missing = [key for key in ("gate", "keywords", "steps", "checks") if key not in item]
            if missing:
                raise Blocked(f"{source}({case_id}): 缺少字段 {missing}")
            seen[case_id] = source
            case = Case(
                id=case_id,
                title=item.get("title", ""),
                gate=item["gate"],
                keywords=item["keywords"],
                preconditions=list(item.get("preconditions", [])),
                budget=dict(item.get("budget", {})),
                dataset=item.get("dataset"),
                workdir_files=dict(item.get("workdir_files", {})),
                variables=dict(item.get("variables", {})),
                steps=list(item["steps"]),
                checks=list(item["checks"]),
                cleanup=list(item.get("cleanup", [])),
                uncovered=list(item.get("uncovered", [])),
                notes=list(item.get("notes", [])),
                source=str(path.relative_to(ENGINE_DIR)),
                raw=item,
            )
            if case.gate not in GATES:
                raise Blocked(f"{case_id}: gate 必须为 {GATES} 之一")
            for key, value in case.variables.items():
                if not isinstance(value, str):
                    raise Blocked(f"{case_id}: variables.{key} 必须是字符串")
            for dim in REQUIRED_KEYWORDS:
                if not case.keywords.get(dim):
                    raise Blocked(f"{case_id}: keywords.{dim} 缺失")
            cases.append(case)
    if not cases:
        raise Blocked(f"{manifest_dir} 下没有用例")
    return cases


def _matches(case_value: Any, wanted: str) -> bool:
    if wanted == "*":
        return True
    if isinstance(case_value, list):
        return wanted in case_value
    return case_value == wanted


def parse_keywords(text: str) -> Dict[str, str]:
    filters: Dict[str, str] = {}
    for part in text.split(","):
        part = part.strip()
        if not part:
            continue
        if "=" not in part:
            raise Blocked(f"关键字格式错误: {part}(应为 键=值)")
        key, value = part.split("=", 1)
        filters[key.strip()] = value.strip()
    return filters


def select(cases: List[Case], case_id: Optional[str] = None, filters: Optional[Dict[str, str]] = None) -> List[Case]:
    selected = list(cases)
    if case_id:
        selected = [case for case in selected if case.id == case_id]
        if not selected:
            raise Blocked(f"未找到用例 {case_id}")
    for dim, wanted in (filters or {}).items():
        selected = [case for case in selected if _matches(case.keywords.get(dim), wanted)]
    if not selected:
        raise Blocked("没有用例匹配选取条件")
    return selected


def parse_duration(text: Any, default: Optional[float] = None) -> Optional[float]:
    if text is None:
        return default
    match = re.fullmatch(r"\s*(\d+)(s|m|h)\s*", str(text))
    if not match:
        raise Blocked(f"非法时长: {text!r}(示例 30s / 5m / 1h)")
    return int(match.group(1)) * {"s": 1, "m": 60, "h": 3600}[match.group(2)]


def collect_var_names(value: Any) -> List[str]:
    names: List[str] = []
    if isinstance(value, str):
        names.extend(match.group(1) for match in VAR_RE.finditer(value))
    elif isinstance(value, list):
        for item in value:
            names.extend(collect_var_names(item))
    elif isinstance(value, dict):
        for item in value.values():
            names.extend(collect_var_names(item))
    return names


def deep_resolve(value: Any, variables: Dict[str, str]) -> Any:
    if isinstance(value, str):
        def substitute(match: "re.Match") -> str:
            name = match.group(1)
            if name not in variables:
                raise Blocked(f"未解析变量 ${{{name}}}")
            return variables[name]
        return VAR_RE.sub(substitute, value)
    if isinstance(value, list):
        return [deep_resolve(item, variables) for item in value]
    if isinstance(value, dict):
        return {key: deep_resolve(item, variables) for key, item in value.items()}
    return value


NATIVE_PRECONDITIONS = {
    "python3": lambda: True,
    "docker": lambda: shutil.which("docker") is not None,
    "tc": lambda: shutil.which("tc") is not None,
    "nsenter": lambda: shutil.which("nsenter") is not None,
}


def validate_structure(case: Case) -> List[str]:
    problems: List[str] = []
    if not re.fullmatch(r"(FT_STD|FI_(PRC|QUC|RPC|NET|DBW|CBH|PWR)|MT_(DSET|ENG)|PR_(LOAD|LAT))-[A-Z0-9_]+-[0-9]{4}", case.id):
        problems.append("invalid case ID")
    if not all((case.title, case.preconditions, case.steps, case.checks, case.cleanup,
                case.budget.get("total"), case.dataset in case.keywords["dataset"])):
        problems.append("missing case metadata")
    if "scenario" in case.raw:
        from smb_cases import build_case
        if case.raw != build_case(case.raw["scenario"]):
            problems.append("case differs from canonical SMB plan")
        if {check["verify"] for check in case.checks} != set(case.keywords["verify"]):
            problems.append("missing driver checks")
        return problems
    for key, value in case.variables.items():
        if not isinstance(key, str) or not isinstance(value, str):
            problems.append(f"variables.{key}: 必须为字符串键值")
    spawn_names = set()
    for position, step in enumerate(case.steps):
        name = step.get("name") or f"step-{position}"
        kind = step.get("kind")
        if kind not in STEP_KINDS:
            problems.append(f"step {name}: 未知 kind {kind!r}")
            continue
        if kind == "spawn":
            if name in spawn_names:
                problems.append(f"step {name}: spawn 名称重复")
            command = step.get("command")
            if not isinstance(command, list) or not command or not all(isinstance(part, str) for part in command):
                problems.append(f"step {name}: command 必须是非空字符串列表")
            if "env" in step and not isinstance(step["env"], dict):
                problems.append(f"step {name}: env 必须是对象")
            spawn_names.add(name)
        elif kind == "expect-exit":
            if step.get("spawn") not in spawn_names:
                problems.append(f"step {name}: expect-exit 必须引用先前定义的 spawn(得到 {step.get('spawn')!r})")
            if not isinstance(step.get("expect"), dict):
                problems.append(f"step {name}: expect 必须是对象")
        elif kind == "hook" and not step.get("hook"):
            problems.append(f"step {name}: 缺少 hook 名称")
        elif kind == "sleep":
            try:
                parse_duration(step.get("seconds", "0s"))
            except Blocked as exc:
                problems.append(str(exc))
    check_ids = set()
    for position, check in enumerate(case.checks):
        cid = check.get("id") or f"check-{position}"
        if cid in check_ids:
            problems.append(f"check {cid}: id 重复")
        check_ids.add(cid)
        kind = check.get("kind")
        if kind not in CHECK_KINDS:
            problems.append(f"check {cid}: 未知 kind {kind!r}")
        elif kind == "command":
            command = check.get("command")
            if not isinstance(command, list) or not command or not all(isinstance(part, str) for part in command):
                problems.append(f"check {cid}: command 必须是非空字符串列表")
            if not isinstance(check.get("expect"), dict):
                problems.append(f"check {cid}: expect 必须是对象")
            elif unknown := sorted(set(check["expect"]) - {"exit", "stdout_contains", "stdout_matches"}):
                problems.append(f"check {cid}: 未知 expect 键 {unknown}(仅允许 exit/stdout_contains/stdout_matches)")
        elif kind == "hook" and not check.get("hook"):
            problems.append(f"check {cid}: 缺少 hook 名称")
    covered = {check.get("verify") for check in case.checks}
    if any(step["kind"] == "expect-exit" or step.get("hook") == "run-deepsync-on-survivor" for step in case.steps):
        covered.add("exit")
    for missing in sorted(set(case.keywords["verify"]) - covered):
        problems.append(f"缺少校验 {missing}")
    for entry in case.cleanup:
        if isinstance(entry, dict) and entry.get("kind") == "hook" and not entry.get("hook"):
            problems.append("cleanup 的 hook 条目缺少 hook 名称")
    return problems


def preflight(case: Case, variables: Dict[str, str]) -> Tuple[List[str], List[str]]:
    warnings: List[str] = []
    blockers: List[str] = []
    blockers.extend(validate_structure(case))
    for name in sorted(set(collect_var_names(case.raw))):
        if name not in variables:
            blockers.append(f"未解析变量 ${{{name}}}(用 --var {name}=... 或环境变量提供)")
    for item in list(case.steps) + list(case.checks) + [x for x in case.cleanup if isinstance(x, dict)]:
        hook = item.get("hook")
        if hook and not (HOOK_DIR / f"{hook}.py").is_file():
            where = item.get("name") or item.get("id") or "?"
            blockers.append(f"缺少 hook: hooks/{hook}.py(被 {where} 引用)")
    for name in case.preconditions:
        checker = NATIVE_PRECONDITIONS.get(name)
        if checker is None:
            warnings.append(f"前置条件 '{name}' 引擎无法自动检查,需人工/lab 确认")
        elif not checker():
            blockers.append(f"前置条件不满足: {name}")
    if case.dataset:
        joined = json.dumps(case.raw.get("steps", []), ensure_ascii=False)
        if "build.py" not in joined:
            warnings.append(f"声明了数据集 {case.dataset},但步骤中未发现引用 build.py 的构建/校验步骤")
    for note in case.notes:
        warnings.append(f"note: {note}")
    return warnings, blockers


def tail(text: str, limit: int = 2000) -> str:
    text = text.strip()
    if len(text) <= limit:
        return text
    return text[:limit] + f"... [+{len(text) - limit} 字符]"


def append_log(evidence_dir: Path, name: str, text: str) -> None:
    with open(evidence_dir / name, "ab") as handle:
        handle.write(text.encode("utf-8", errors="replace"))


def run_capture(command: List[str], timeout: Optional[float], cwd: Optional[str] = None,
                env: Optional[Dict[str, str]] = None) -> subprocess.CompletedProcess:
    return subprocess.run(command, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, timeout=timeout, cwd=cwd, env=env)


def run_hook(hook: str, args: Dict[str, Any], evidence_dir: Path, variables: Dict[str, str], timeout: float, log_name: str) -> Dict[str, Any]:
    script = HOOK_DIR / f"{hook}.py"
    env = dict(os.environ)
    env.update({
        "FI_HOOK": hook,
        "FI_EVIDENCE_DIR": str(evidence_dir),
        "FI_CASE_ID": variables.get("CASE_ID", ""),
        "FI_RUN_ID": variables.get("RUN_ID", ""),
    })
    command = [sys.executable, str(script), "--args", json.dumps(args, ensure_ascii=False)]
    completed = run_capture(command, timeout, cwd=variables.get("WORK_DIR"), env=env)
    output = completed.stdout.decode("utf-8", errors="replace")
    append_log(evidence_dir, log_name, output)
    return {
        "status": "passed" if completed.returncode == 0 else "failed",
        "exit_code": completed.returncode,
        "detail": tail(output),
    }


def budget_left(deadline, limit=None):
    seconds = max(0.0, deadline - time.monotonic())
    return min(seconds, limit) if limit is not None else seconds


def reap(process):
    try:
        try:
            os.killpg(process.pid, signal.SIGKILL)
        except ProcessLookupError:
            pass
        process.wait(timeout=10)
        return "SIGKILL"
    except (OSError, subprocess.TimeoutExpired) as exc:
        return f"reap failed pid={process.pid}: {exc}"


def execute_steps(case: Case, variables: Dict[str, str], evidence_dir: Path, deadline: float) -> List[Dict[str, Any]]:
    results: List[Dict[str, Any]] = []
    spawned: Dict[str, Dict[str, Any]] = {}
    try:
        for position, step in enumerate(case.steps):
            name = step.get("name") or f"step-{position}"
            kind = step.get("kind")
            record: Dict[str, Any] = {"name": name, "kind": kind, "status": "pending"}
            results.append(record)
            if time.monotonic() > deadline:
                record.update(status="failed", detail="总预算耗尽")
                break
            started = time.monotonic()
            try:
                if kind == "spawn":
                    command = deep_resolve(step["command"], variables)
                    step_env = deep_resolve(step.get("env", {}), variables)
                    if "LAB_REMOTE_CALLBACK_PORT" in variables and "--remote" in command:
                        step_env["LAB_REMOTE_CALLBACK_PORT"] = variables["LAB_REMOTE_CALLBACK_PORT"]
                    spawn_env = None
                    if step_env:
                        spawn_env = dict(os.environ)
                        spawn_env.update({str(key): str(value) for key, value in step_env.items()})
                    workdir = Path(variables["WORK_DIR"])
                    workdir.mkdir(parents=True, exist_ok=True)
                    log_path = evidence_dir / step.get("log", f"{name}.log")
                    with open(log_path, "ab") as log:
                        process = subprocess.Popen(
                            command, stdout=log, stderr=subprocess.STDOUT, cwd=str(workdir), start_new_session=True, env=spawn_env
                        )
                    spawned[name] = {"process": process, "started": started}
                    record.update(status="spawned", pid=process.pid)
                elif kind == "expect-exit":
                    target = spawned.get(step.get("spawn"))
                    if target is None:
                        record.update(status="failed", detail=f"spawn 目标 {step.get('spawn')!r} 未成功启动")
                    else:
                        process = target["process"]
                        expect = step.get("expect", {})
                        within = budget_left(deadline, parse_duration(expect.get("within")))
                        try:
                            code = process.wait(timeout=within)
                            record.update(status="exited", exit_code=code)
                            if expect.get("zero") and code != 0:
                                record.update(status="failed", detail=f"期望零退出码,实际 {code}")
                            elif expect.get("nonzero") and code == 0:
                                record.update(status="failed", detail="期望非零退出码,实际 0")
                        except subprocess.TimeoutExpired:
                            record.update(status="failed", detail=f"timeout {within}s: {reap(process)}")
                elif kind == "hook":
                    args = deep_resolve(step.get("args", {}), variables)
                    if step.get("trigger") is not None:
                        args = dict(args)
                        args["trigger"] = deep_resolve(step["trigger"], variables)
                    outcome = run_hook(step["hook"], args, evidence_dir, variables, budget_left(deadline), step.get("log", f"{name}.log"))
                    record.update(status=outcome["status"], exit_code=outcome["exit_code"], detail=outcome["detail"])
                elif kind == "sleep":
                    seconds = parse_duration(step.get("seconds", "0s"), default=0.0) or 0.0
                    remaining = deadline - time.monotonic()
                    if seconds > remaining:
                        record.update(status="failed", detail="sleep 超出剩余预算")
                    else:
                        time.sleep(seconds)
                        record.update(status="done")
            except Blocked as exc:
                record.update(status="blocked", detail=str(exc))
            except subprocess.TimeoutExpired:
                record.update(status="failed", detail="hook/命令超时")
            except Exception as exc:  # 引擎容错:记录后继续产出 verdict
                record.update(status="error", detail=f"{type(exc).__name__}: {exc}")
            record["duration_ms"] = int((time.monotonic() - started) * 1000)
    finally:
        for target in spawned.values():
            process = target["process"]
            if process.poll() is None:
                results.append(dict(name="reap", status="failed", detail=reap(process)))
    return results


def execute_checks(case: Case, variables: Dict[str, str], evidence_dir: Path, deadline: float) -> List[Dict[str, Any]]:
    results: List[Dict[str, Any]] = []
    for position, check in enumerate(case.checks):
        cid = check.get("id") or f"check-{position}"
        record: Dict[str, Any] = {"id": cid, "verify": check.get("verify", ""), "status": "pending"}
        results.append(record)
        if time.monotonic() > deadline:
            record.update(status="fail", detail="总预算耗尽")
            continue
        started = time.monotonic()
        try:
            if check.get("kind") == "hook":
                args = deep_resolve(check.get("args", {}), variables)
                outcome = run_hook(check["hook"], args, evidence_dir, variables, budget_left(deadline), f"check-{cid}.log")
                record["status"] = "pass" if outcome["status"] == "passed" else "fail"
                record["detail"] = outcome.get("detail", "")
            else:
                command = deep_resolve(check["command"], variables)
                timeout = parse_duration(check.get("timeout"), default=budget_left(deadline))
                completed = run_capture(command, budget_left(deadline, timeout), cwd=variables.get("WORK_DIR"))
                output = completed.stdout.decode("utf-8", errors="replace")
                append_log(evidence_dir, f"check-{cid}.log", output)
                expect = check.get("expect", {})
                problems: List[str] = []
                if "exit" in expect and completed.returncode != expect["exit"]:
                    problems.append(f"exit={completed.returncode},期望 {expect['exit']}")
                if "stdout_contains" in expect and expect["stdout_contains"] not in output:
                    problems.append(f"stdout 缺少子串: {expect['stdout_contains']!r}")
                if "stdout_matches" in expect and not re.search(expect["stdout_matches"], output):
                    problems.append(f"stdout 不匹配正则: {expect['stdout_matches']!r}")
                record["status"] = "fail" if problems else "pass"
                record["exit_code"] = completed.returncode
                record["detail"] = "; ".join(problems) if problems else tail(output, 400)
        except Blocked as exc:
            record.update(status="blocked", detail=str(exc))
        except subprocess.TimeoutExpired:
            record.update(status="fail", detail="校验命令超时")
        except Exception as exc:
            record.update(status="error", detail=f"{type(exc).__name__}: {exc}")
        record["duration_ms"] = int((time.monotonic() - started) * 1000)
    return results


def run_cleanup(case: Case, variables: Dict[str, str], evidence_dir: Path, deadline: float) -> List[Dict[str, Any]]:
    results: List[Dict[str, Any]] = []
    for entry in case.cleanup:
        if isinstance(entry, dict) and entry.get("kind") == "hook":
            try:
                args = deep_resolve(entry.get("args", {}), variables)
                outcome = run_hook(entry["hook"], args, evidence_dir, variables, budget_left(deadline), "cleanup.log")
                results.append({"hook": entry["hook"], "status": outcome["status"], "detail": outcome.get("detail", "")})
            except Exception as exc:
                results.append({"hook": entry.get("hook"), "status": "error", "detail": str(exc)})
        else:
            results.append({"note": str(entry)})
    return results


def acquire_lock() -> Any:
    lock_path = Path(os.environ.get("FI_LOCK_FILE", str(EVIDENCE_ROOT / ".lock")))
    lock_path.parent.mkdir(parents=True, exist_ok=True)
    handle = open(lock_path, "a+")
    try:
        fcntl.flock(handle.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
    except OSError:
        handle.close()
        raise Blocked(f"锁被占用: {lock_path}(真实 lab 请设 FI_LOCK_FILE=/tmp/terrasync-lab-tests.lock 复用跨仓库锁)")
    return handle


def build_variables(case: Case, evidence_dir: Path, run_id: str, overrides: Dict[str, str]) -> Dict[str, str]:
    builtins = {
        "ENGINE_DIR": str(ENGINE_DIR),
        "EVIDENCE_DIR": str(evidence_dir),
        "WORK_DIR": str(evidence_dir / "work"),
        "RUN_ID": run_id,
        "CASE_ID": case.id,
        "DATASET_DIR": str(evidence_dir / "dataset" / case.dataset) if case.dataset else str(evidence_dir / "dataset"),
        "DEEPSYNC_BIN": os.environ.get("DEEPSYNC_BIN", "deepsync"),
    }
    # 优先级:--var > 内置 > 环境变量 > 用例级默认(case.variables)
    resolution_base = dict(os.environ)
    resolution_base.update(builtins)
    case_defaults = {key: deep_resolve(value, resolution_base) for key, value in case.variables.items()}
    variables = dict(case_defaults)
    variables.update(os.environ)
    variables.update(builtins)
    variables.update(overrides)
    return variables


def finish_verdict(verdict: Dict[str, Any], evidence_dir: Path, status: str) -> None:
    verdict["status"] = status
    verdict["finished_at"] = utcnow()
    (evidence_dir / "verdict.json").write_text(
        json.dumps(verdict, ensure_ascii=False, indent=1) + "\n", encoding="utf-8"
    )


def run_case(case: Case, overrides: Dict[str, str]) -> int:
    run_id = time.strftime("%Y%m%dT%H%M%SZ", time.gmtime()) + f"-{os.getpid()}"
    evidence_dir = EVIDENCE_ROOT / run_id / case.id
    evidence_dir.mkdir(parents=True, exist_ok=True)
    variables = build_variables(case, evidence_dir, run_id, overrides)
    verdict: Dict[str, Any] = {
        "case_id": case.id,
        "run_id": run_id,
        "gate": case.gate,
        "keywords": case.keywords,
        "manifest": case.source,
        "started_at": utcnow(),
        "status": "blocked",
        "steps": [],
        "checks": [],
        "measurements": {},
        "uncovered": list(case.uncovered),
        "warnings": [],
        "evidence_dir": str(evidence_dir),
    }
    warnings, blockers = preflight(case, variables)
    verdict["warnings"] = warnings
    plan = {
        "generated_at": utcnow(),
        "manifest": case.source,
        "case": case.raw,
        "variables": {key: variables[key] for key in ("ENGINE_DIR", "EVIDENCE_DIR", "WORK_DIR", "RUN_ID", "CASE_ID", "DATASET_DIR", "DEEPSYNC_BIN")},
        "overrides": overrides,
        "preflight": {"warnings": warnings, "blockers": blockers},
    }
    (evidence_dir / "plan.json").write_text(json.dumps(plan, ensure_ascii=False, indent=1) + "\n", encoding="utf-8")
    if blockers:
        verdict["blockers"] = blockers
        finish_verdict(verdict, evidence_dir, "blocked")
        print(f"[blocked] {case.label}", file=sys.stderr)
        for blocker in blockers:
            print(f"  - {blocker}", file=sys.stderr)
        return 2
    lock = acquire_lock()
    try:
        total_budget = parse_duration(case.budget.get("total"), default=3600.0) or 3600.0
        deadline = time.monotonic() + total_budget
        workdir = Path(variables["WORK_DIR"])
        workdir.mkdir(parents=True, exist_ok=True)
        for name, content in case.workdir_files.items():
            target = workdir / name
            target.parent.mkdir(parents=True, exist_ok=True)
            target.write_text(deep_resolve(content, variables), encoding="utf-8")
        try:
            if any(check.get("hook") == "verify-remote-callback" for check in case.checks):
                from remote_callback import capture
                with capture(evidence_dir) as port:
                    variables["LAB_REMOTE_CALLBACK_PORT"] = port
                    step_results = execute_steps(case, variables, evidence_dir, deadline)
            else:
                step_results = execute_steps(case, variables, evidence_dir, deadline)
            check_results = execute_checks(case, variables, evidence_dir, deadline)
            measurements_path = evidence_dir / "measurements.json"
            if measurements_path.is_file():
                try:
                    verdict["measurements"] = json.loads(measurements_path.read_text(encoding="utf-8"))
                except json.JSONDecodeError as exc:
                    verdict["measurements"] = {"error": f"measurements.json 无效: {exc}"}
            for key in MEASUREMENT_KEYS:
                verdict["measurements"].setdefault(key, None)
            verdict["steps"] = step_results
            verdict["checks"] = check_results
        finally:
            verdict["cleanup"] = run_cleanup(case, variables, evidence_dir, time.monotonic() + 1200)
        failed = any(item.get("status") in ("failed", "error", "blocked", "fail") for item in step_results + check_results + verdict["cleanup"])
        finish_verdict(verdict, evidence_dir, "failed" if failed else "passed")
        print(f"[{verdict['status']}] {case.label}  run={run_id}")
        for item in step_results:
            print(f"  step {item['name']}: {item['status']}" + (f" - {item.get('detail', '')}" if item.get("detail") else ""))
        for item in check_results:
            print(f"  check {item['id']}: {item['status']}" + (f" - {item.get('detail', '')}" if item.get("detail") else ""))
        print(f"  evidence: {evidence_dir}")
        return 1 if failed else 0
    except Blocked as exc:
        finish_verdict(verdict, evidence_dir, "blocked")
        print(f"[blocked] {case.label}: {exc}", file=sys.stderr)
        return 2
    except Exception as exc:
        finish_verdict(verdict, evidence_dir, "error")
        print(f"[error] {case.label}: {type(exc).__name__}: {exc}", file=sys.stderr)
        return 2
    finally:
        try:
            fcntl.flock(lock.fileno(), fcntl.LOCK_UN)
            lock.close()
        except OSError:
            pass


def dry_run(case: Case, overrides: Dict[str, str]) -> None:
    from nightly import LOCAL
    if case.id not in LOCAL:
        print(json.dumps(case.raw, ensure_ascii=False, indent=1))
        if not shutil.which(os.getenv("LISA_FI_DRIVER", "")):
            print("[BLOCKER] missing executable LISA_FI_DRIVER")
        return
    provisional = EVIDENCE_ROOT / "<run-id>" / case.id
    variables = build_variables(case, provisional, "<run-id>", overrides)
    warnings, blockers = preflight(case, variables)
    print(f"== {case.label}")
    print(f"   manifest: {case.source}   dataset: {case.dataset or '-'}")
    print(f"   keywords: {json.dumps(case.keywords, ensure_ascii=False)}")
    print(f"   budget: {json.dumps(case.budget, ensure_ascii=False)}")
    print("   preflight:")
    if blockers:
        for blocker in blockers:
            print(f"     [BLOCKER] {blocker}")
    else:
        print("     无阻塞项")
    for warning in warnings:
        print(f"     [warn] {warning}")
    print("   steps:")
    for position, step in enumerate(case.steps):
        name = step.get("name") or f"step-{position}"
        try:
            if step.get("kind") == "spawn":
                rendered = " ".join(shlex.quote(part) for part in deep_resolve(step["command"], variables))
            else:
                rendered = json.dumps(deep_resolve(step, variables), ensure_ascii=False)
            print(f"     {position + 1}. [{step.get('kind')}] {name}: {rendered}")
        except Blocked as exc:
            print(f"     {position + 1}. [{step.get('kind')}] {name}: <未解析: {exc}>")
    print("   checks:")
    for position, check in enumerate(case.checks):
        cid = check.get("id") or f"check-{position}"
        try:
            if check.get("kind") == "hook":
                rendered = f"hook {check.get('hook')} args={json.dumps(deep_resolve(check.get('args', {}), variables), ensure_ascii=False)}"
            else:
                rendered = " ".join(shlex.quote(part) for part in deep_resolve(check["command"], variables))
                rendered += f" expect={json.dumps(check.get('expect', {}), ensure_ascii=False)}"
            print(f"     {position + 1}. [{check.get('verify', '-')}] {cid}: {rendered}")
        except Blocked as exc:
            print(f"     {position + 1}. [{check.get('verify', '-')}] {cid}: <未解析: {exc}>")
    print(f"   cleanup: {json.dumps(case.cleanup, ensure_ascii=False)}")
    print(f"   uncovered: {json.dumps(case.uncovered, ensure_ascii=False)}")
    print()


def list_cases(cases: List[Case]) -> None:
    print(f"{'ID':<22} {'GATE':<8} {'PHASE':<20} {'LAYER':<17} {'POINT':<15} {'PATH':<26} TITLE")
    for case in sorted(cases, key=lambda item: item.id):
        keywords = case.keywords
        paths = keywords.get("protocol_path", [])
        paths_text = ",".join(paths) if isinstance(paths, list) else str(paths)
        print(
            f"{case.id:<22} {case.gate:<8} {str(keywords.get('phase', '')):<20} "
            f"{str(keywords.get('fault_layer', '')):<17} {str(keywords.get('fault_point', '')):<15} "
            f"{paths_text:<26} {case.title}"
        )


def main(argv: Optional[List[str]] = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    modes = parser.add_mutually_exclusive_group(required=True)
    modes.add_argument("--list", action="store_true", help="列出全部用例")
    modes.add_argument("--describe", action="store_true", help="打印被选用例 JSON")
    modes.add_argument("--dry-run", action="store_true", help="打印执行计划,不执行")
    modes.add_argument("--run", action="store_true", help="实际执行")
    parser.add_argument("--case", help="按 ID 选取用例")
    parser.add_argument("--keywords", help="按关键字维度选取,如 phase=scan.full,fault_layer=host-power")
    parser.add_argument("--gate", choices=GATES, help="按门禁过滤,可与 --case/--keywords 组合")
    parser.add_argument("--var", action="append", default=[], metavar="K=V", help="覆盖模板变量,可多次")
    args = parser.parse_args(argv)
    try:
        cases = load_cases()
        overrides: Dict[str, str] = {}
        for item in args.var:
            if "=" not in item:
                raise Blocked(f"--var 格式错误: {item}(应为 K=V)")
            key, value = item.split("=", 1)
            overrides[key] = value
        if args.list:
            matched = select(cases, args.case, parse_keywords(args.keywords) if args.keywords else None)
            list_cases([case for case in matched if not args.gate or case.gate == args.gate])
            return 0
        if not (args.case or args.keywords or args.gate):
            raise Blocked("--describe/--dry-run/--run 需要 --case、--keywords 或 --gate 选取用例")
        selected = select(cases, args.case, parse_keywords(args.keywords) if args.keywords else None)
        if args.gate:
            selected = [case for case in selected if case.gate == args.gate]
            if not selected:
                raise Blocked(f"gate={args.gate} 无用例")
        if args.describe:
            print(json.dumps([{**case.raw, "_manifest": case.source} for case in selected], ensure_ascii=False, indent=1))
            return 0
        if args.dry_run:
            for case in selected:
                dry_run(case, overrides)
            return 0
        from nightly import run_selected
        return run_selected(selected, overrides)
    except (Blocked, RuntimeError) as exc:
        print(f"blocked: {exc}", file=sys.stderr)
        return 2
    except KeyboardInterrupt:
        return 130


if __name__ == "__main__":
    sys.modules["run-fault-case"] = sys.modules[__name__]
    sys.exit(main())
