"""Capture actual remote sender POSTs on a per-run loopback port."""
from contextlib import contextmanager
from http.server import BaseHTTPRequestHandler, HTTPServer
import json
from pathlib import Path
import sys
from threading import Thread

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
from copy_takeover import request_body


@contextmanager
def capture(directory):
    class Receiver(BaseHTTPRequestHandler):
        timeout = 3

        def log_message(self, *_):
            pass

        def do_POST(self):
            if self.path != "/callback":
                self.send_error(404)
                return
            report = json.loads(request_body(self))
            with (directory / "callback.jsonl").open("a") as output:
                print(json.dumps(report), file=output)
            self.send_response(204)
            self.end_headers()

    with HTTPServer(("127.0.0.1", 0), Receiver) as server:
        thread = Thread(target=server.serve_forever, daemon=True)
        thread.start()
        try:
            yield str(server.server_port)
        finally:
            server.shutdown()
            thread.join()


def verify(reports, first, second, partition):
    finals = {}
    for report in reports:
        job = report["job_id"]
        if job not in (first, second):
            raise ValueError("unexpected callback job")
        identity = report["callback_identity"]
        if not identity["round_id"] or not identity["attempt_id"]:
            raise ValueError("missing callback identity")
        if report["is_final"]:
            finals[job] = report
    success = finals[second]
    if (not success["diagnostics_complete"] or success["task_error_count"] != 0
            or success["detail"]["error_count"] != 0 or not success["callback_identity"]):
        raise ValueError("invalid resume report")
    if partition:
        failed = finals[first]
        if failed["task_error_count"] != 1 or not failed["callback_identity"]:
            raise ValueError("missing partition task error")
        events = [event for report in reports if report["job_id"] == first
                  for event in (report.get("diagnostics") or {}).get("events", [])]
        if not any(event["code"] == "Copy" and "QUIC connection closed" in event["message"]
                   and all(event[k] == failed["callback_identity"][k] for k in ("attempt_id", "round_id"))
                   for event in events):
            raise ValueError("missing QUIC error detail")
    elif first in finals:
        raise ValueError("unexpected terminal callback before SIGKILL")
