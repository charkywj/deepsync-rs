#!/usr/bin/env python3
"""等待文件出现且非空:args {path, timeout_s=60, poll_ms=100}。exit 0 就绪;1 超时。"""

from __future__ import annotations

import argparse
import json
import sys
import time
from pathlib import Path


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--args", required=True)
    spec = json.loads(parser.parse_args().args)
    path = Path(spec["path"])
    timeout = float(spec.get("timeout_s", 60))
    poll = max(0.01, float(spec.get("poll_ms", 100)) / 1000.0)
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        try:
            if path.is_file() and path.stat().st_size > 0:
                print(f"ready: {path}")
                return 0
        except OSError:
            pass
        time.sleep(poll)
    print(f"timeout waiting for {path}", file=sys.stderr)
    return 1


if __name__ == "__main__":
    sys.exit(main())
