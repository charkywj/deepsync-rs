import json
import os
from pathlib import Path
import sys

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
from remote_callback import verify

args = json.loads(sys.argv[2])
with (Path(os.environ["FI_EVIDENCE_DIR"]) / "callback.jsonl").open() as source:
    verify([json.loads(line) for line in source], **args)
