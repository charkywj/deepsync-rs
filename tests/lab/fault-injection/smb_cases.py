"""Generate reviewable manifests. Sequence numbers are stable within each ID group."""
import json
from pathlib import Path

OUTPUT = Path(__file__).parent / "manifest/smb-lisa.json"
PHASES = {
    "scan.full": ("FSCAN", "全量扫描"), "scan.incremental": ("ISCAN", "增量扫描"),
    "scan.resume": ("CSCAN", "断点续扫"), "migrate.full": ("FSYNC", "全量迁移"),
    "migrate.incremental": ("ISYNC", "增量迁移"), "migrate.resume": ("CSYNC", "断点续迁"),
}
PATHS = {"smb-rs->local": "CIFS_LOC", "local->smb-rs": "LOC_CIFS", "smb-rs->smb-rs": "CIFS_CIFS"}
# family, sequence, layer, mode, action
FAULTS = {
    "normal": ("FT_STD", 1, "none", "none", "正常完成"),
    "business-loss": ("FI_NET", 1, "storage-network", "loss", "中断业务网，保持管理网可用"),
    "management-loss": ("FI_NET", 2, "storage-network", "loss", "中断管理网，保持业务网可用"),
    "access-denied": ("FI_RPC", 1, "storage-rpc", "reject", "拒绝 SMB 路径访问"),
    "session-reset": ("FI_RPC", 2, "storage-rpc", "reset", "重置 SMB 会话并重连"),
    "share-unavailable": ("FI_RPC", 3, "storage-rpc", "disconnect", "撤销测试共享"),
    "disk-full": ("FI_RPC", 4, "storage-rpc", "reject", "耗尽目标共享配额"),
    "rename-denied": ("FI_RPC", 5, "storage-rpc", "reject", "拒绝目标发布改名"),
    "sharing-violation": ("FI_RPC", 6, "storage-rpc", "reject", "独占目标文件造成共享冲突"),
    "cluster-power": ("FI_PWR", 10, "host-power", "poweroff", "三节点同时断电后重启"),
}
ROLES = {"before-start": (1, "启动前"), "executor": (2, "执行节点"), "peer": (3, "非执行节点")}


def build_case(scenario):
    phase, path, fault = (scenario[k] for k in ("phase", "path", "fault"))
    code, label = PHASES[phase]
    scan = phase.startswith("scan.")
    resume = phase.endswith(".resume")
    incremental = phase.endswith(".incremental")
    normal = fault == "normal"
    startup = scenario.get("role") == "before-start"
    if fault == "node-power":
        offset, role = ROLES[scenario["role"]]
        family, seq = "FI_PWR", scenario["node"] * 3 + offset
        layer, mode = "host-power", "poweroff"
        action = f'{role}断电，节点 {scenario["node"]}'
    else:
        family, seq, layer, mode, action = FAULTS[fault]
        if fault == "cluster-power" and path != "smb-rs->local":
            seq = 1
    key = f'{family}-{code}_{"CIFS" if scan else PATHS[path]}-{seq:04d}'
    datasets = ["D3" if resume and not scan else "D1"]
    if incremental:
        datasets.append("D2")
    datasets.append("D6")
    pre = ["isolated-lab", "watchdog", "clickhouse-3node", "smb-rs", "http-capture"]
    if resume and not scan and path.endswith("smb-rs"):
        pre.append("protected-checkpoint-dacl")
    if layer == "host-power":
        pre.append("out-of-band-power")
    if layer == "storage-network":
        pre.append("independent-network-probes")
    steps = []

    def step(name, **args):
        steps.append(dict(kind="driver", name=name, **args))

    step("stage", datasets=datasets, path=path, client="smb-rs")
    options = ({"resume": resume} if scan else {
        "delete_target": False,
        "transfer_mode": "checkpoint" if resume or path.endswith("smb-rs") else "direct",
    })
    if incremental:
        step("commit-baseline", **options)
        step("apply-delta", dataset="D2")
    if resume:
        if scan:
            step("interrupt-after-checkpoint", resume=True, trigger="durable-scan-cursor")
        else:
            step("interrupt-after-checkpoint", transfer_mode="checkpoint",
                 trigger="durable-destination-pointer", min_bytes=64 * 1024 * 1024,
                 file="SMB 专项/large file.bin", qos="4MiB/s")
    if layer == "storage-rpc":
        target = "target" if path.startswith("local") or fault in (
            "disk-full", "rename-denied", "sharing-violation") else "source"
    elif layer == "storage-network":
        target = fault.removesuffix("-loss")
    else:
        target = scenario.get("node", "cluster")
    if startup:
        step("inject", target=target, **scenario)
    step("start", phase=phase, **options)
    if not normal and not startup:
        step("inject", target=target, trigger="progress-in-open-interval-0-1", **scenario)
    if not normal:
        step("observe", fault=fault)
        step("restore-fault")
        step("recover", rerun="always" if fault == "cluster-power" else "if-interrupted")
    step("collect", sources=["http", "clickhouse", "independent-client"])
    expected = {
        "dataset-identity": "实际源清单与夹具 SHA-256 一致",
        "exit": "最终任务成功且已提交代次",
        "callback-payload": "HTTP 执行身份、路径与原因匹配注入记录",
        "callback-error-count": "去重后累计错误数等于最终未恢复错误数",
        "ch-rows": "终报与 HTTP 一致，明细与独立清单一致",
        "no-dup-events": "规范化明细无重复",
    }
    if normal:
        expected["callback-error-count"] = "正常轮任务与条目错误数均为零"
    elif fault == "session-reset":
        expected["callback-error-count"] = "会话重连成功，瞬态错误不累计"
    elif layer == "storage-rpc":
        expected["callback-payload"] = f"故障轮报告 {target} 端受影响路径和 {fault} 原因"
    if scan:
        expected["no-skips"] = "路径完整，checkpoint 不虚进，未提前执行删除检测"
    else:
        expected["target-bytes"] = "逐文件散列一致，无残留半文件"
    if resume:
        expected["resume-completeness"] = "从非零 checkpoint 续跑并收敛"
    if fault == "cluster-power" or scenario.get("role") == "executor":
        expected["interruption"] = "关联中断轮快照与恢复轮终报"
    budget = dict(total="1800s", detect="30s")
    if scan:
        budget["scan_recovery_window"] = "3s"
    point = "none" if normal else "startup" if startup else "mid-round"
    profile = path.replace("smb-rs", "cifs_fas2750")
    return dict(id=key, title=f'{label} · {"SMB" if scan else path} · {action}',
                gate="nightly", scenario=scenario, dataset=datasets[0],
                keywords=dict(phase=phase, fault_layer=layer, fault_point=point, fault_mode=[mode],
                              protocol_path=[profile], ch_deployment="cluster-3node",
                              verify=list(expected), dataset=datasets),
                preconditions=pre, budget=budget, steps=steps,
                checks=[dict(kind="driver", id=k, verify=k, expect=v) for k, v in expected.items()],
                cleanup=["restore-fault", "verify-health", "remove-owned-fixtures"])


def generate():
    for phase in PHASES:
        for path in PATHS:
            if phase.startswith("scan.") and path != "smb-rs->local":
                continue
            for fault in FAULTS:
                if fault in ("disk-full", "rename-denied", "sharing-violation") and not path.endswith("smb-rs"):
                    continue
                yield build_case(dict(phase=phase, path=path, fault=fault))
        for node in range(3):
            for role in ROLES:
                yield build_case(dict(phase=phase, path="smb-rs->local", fault="node-power", node=node, role=role))


if __name__ == "__main__":
    rows = []
    for case in sorted(generate(), key=lambda c: c["id"]):
        fields = [f'    "{k}": {json.dumps(v, ensure_ascii=False)}' for k, v in case.items()]
        rows.append("  {\n" + ",\n".join(fields) + "\n  }")
    OUTPUT.write_text('{"schema_version": 1, "cases": [\n' + ",\n".join(rows) + "\n]}\n")
