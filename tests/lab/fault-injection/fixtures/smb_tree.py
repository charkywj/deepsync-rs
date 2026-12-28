"""Build deterministic baseline and post-mutation trees, keeping manifests outside both."""
import argparse
import hashlib
import json
from pathlib import Path

from .d1_tree import build as d1
from .d3_window import build as d3


def delta(files):
    changes = [
        ("add", "dir000/新增.txt"), ("modify", "root-file000"),
        ("delete", "root-file001"), ("rename", "root-file002"),
        ("overwrite-same-size", "root-file003"),
    ]
    files[changes[0][1]] = b"new entry"
    files[changes[1][1]] += b"changed"
    del files[changes[2][1]]
    renamed = "dir001/renamed.txt"
    files[renamed] = files.pop(changes[3][1])
    name = changes[4][1]
    files[name] = bytes(b ^ 255 for b in files[name])
    return [dict(operation=op, path=path, **({"to": renamed} if op == "rename" else {}))
            for op, path in changes]


def plan(datasets):
    if datasets[0] == "D1":
        dirs, names = d1.plan()
        base = d1
    elif datasets[0] == "D3" and "D2" not in datasets:
        dirs, names, base = [], d3.plan_files(), d3
    else:
        raise ValueError("D2 requires D1")
    files = {name: base.file_content(name, base.file_size(name)) for name in names}
    if "D6" in datasets:
        root = Path("SMB 专项")
        deep = root.joinpath(*(f"层 {i}" for i in range(12)))
        dirs.extend([str(root / "空目录"), str(deep), *(str(p) for p in deep.parents if p != Path("."))])
        # Both local and CIFS skip durable checkpoints at or below 64 MiB.
        large_mib = 96 if "D3" in datasets else 8
        files.update({str(root / "empty.bin"): b"", str(deep / "中文 file.txt"): "内容".encode(),
                      str(root / "large file.bin"): hashlib.shake_256(b"D6").digest(large_mib * 1024 * 1024)})
    return sorted(dirs), files


def tree(root, dirs, files, create):
    if create:
        root.mkdir()
        for name in dirs:
            (root / name).mkdir(parents=True, exist_ok=True)
    actual = {p.relative_to(root).as_posix() for p in root.rglob("*")}
    if not create and actual != set(dirs) | set(files):
        raise ValueError(f"unexpected paths in {root}")
    if any((root / name).is_symlink() or not (root / name).is_dir() for name in dirs):
        raise ValueError("invalid directory")
    entries = {}
    for name, payload in files.items():
        path = root / name
        if create:
            with path.open("xb") as output:
                output.write(payload)
        if path.is_symlink() or path.read_bytes() != payload:
            raise ValueError(f"content mismatch: {name}")
        entries[name] = dict(size=len(payload), sha256=hashlib.sha256(payload).hexdigest())
    return dict(dirs=dirs, files=entries)


def prepare(out, datasets, verify=False):
    out = Path(out)
    create = not out.exists() and not verify
    if create:
        out.mkdir(parents=True)
    dirs, files = plan(datasets)
    spec = dict(datasets=datasets, baseline=tree(out / "baseline", dirs, files, create))
    if "D2" in datasets:
        spec["changes"] = delta(files)
        spec["after"] = tree(out / "after", dirs, files, create)
    payload = json.dumps(spec, sort_keys=True, ensure_ascii=False, indent=1).encode()
    manifest = out / "manifest.json"
    if create:
        manifest.write_bytes(payload)
    if manifest.read_bytes() != payload:
        raise ValueError("fixture manifest mismatch")
    return hashlib.sha256(payload).hexdigest()


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("action", choices=["build", "verify"])
    parser.add_argument("--dir", required=True)
    parser.add_argument("--datasets", nargs="+", required=True, choices=["D1", "D2", "D3", "D6"])
    args = parser.parse_args()
    print(prepare(args.dir, args.datasets, args.action == "verify"))
