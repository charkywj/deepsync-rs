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
    identities = {}
    batches = {}
    finals = {}
    errors = {}
    for report in reports:
        job = report["job_id"]
        if job not in (first, second):
            raise ValueError("unexpected callback job")
        identity = report["callback_identity"]
        attempt = (identity["round_id"], identity["attempt_id"])
        if not all(attempt) or identities.setdefault(job, attempt) != attempt:
            raise ValueError("missing or changed callback identity")
        sequence = identity["sequence"]
        if type(sequence) is not int or sequence < 0:
            raise ValueError("invalid callback sequence")
        key = (job, sequence)
        if key in batches:
            if batches[key] != report:
                raise ValueError("conflicting callback retry")
            continue
        batches[key] = report
        if report["is_final"]:
            expected = int(partition and job == first)
            if report["task_error_count"] != expected or report["detail"]["error_count"] != 0:
                raise ValueError("wrong terminal counts")
            finals.setdefault(job, []).append(sequence)
        for event in (report.get("diagnostics") or {}).get("events", []):
            if (job != first or not partition or event["code"] != "Copy"
                    or "QUIC connection closed" not in event["message"]
                    or (event["round_id"], event["attempt_id"]) != attempt
                    or not event["event_id"] or errors.setdefault(event["event_id"], event) != event):
                raise ValueError("unexpected callback diagnostic")

    for job in ([first, second] if partition else [second]):
        sequences = finals[job]
        last = max(sequences)
        if (last != max(seq for owner, seq in batches if owner == job)
                or batches[job, last]["diagnostics_complete"] is not True
                or any(batches[job, seq]["diagnostics_complete"] for seq in sequences if seq != last)):
            raise ValueError("incomplete or conflicting terminal callback")
    if partition:
        if len(errors) != 1 or identities[first] == identities[second]:
            raise ValueError("expected one QUIC diagnostic and distinct attempts")
    elif first in finals:
        raise ValueError("unexpected terminal callback before SIGKILL")
