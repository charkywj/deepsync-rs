"""Run the real sync CLI through a loopback delay on the final S3 XML only."""
import argparse
import hashlib
import http.client
import http.server
import os
from pathlib import Path
import select
import shutil
import subprocess
import tempfile
import threading
import urllib.parse

import boto3
from botocore.config import Config


def is_complete(method, path):
    query = urllib.parse.parse_qs(urllib.parse.urlsplit(path).query)
    return method == "POST" and "uploadId" in query


class Relay(http.server.BaseHTTPRequestHandler):
    def log_message(self, *_):
        pass

    def relay(self):
        upstream = http.client.HTTPConnection(self.server.endpoint, timeout=120)
        try:
            # Preserve the signed Host and stream each request in bounded chunks.
            headers = dict(self.headers)
            if self.headers.get("Transfer-Encoding"):
                raise ValueError("expected fixed-length S3 requests")
            upstream.putrequest(self.command, self.path, skip_host=True, skip_accept_encoding=True)
            for name, value in headers.items():
                upstream.putheader(name, value)
            upstream.endheaders()
            remaining = int(self.headers.get("Content-Length", 0))
            while remaining:
                chunk = self.rfile.read(min(remaining, 65536))
                if not chunk:
                    raise ConnectionError("incomplete request")
                upstream.send(chunk)
                remaining -= len(chunk)
            response = upstream.getresponse()
            complete = is_complete(self.command, self.path)
            self.send_response_only(response.status)
            for name, value in response.getheaders():
                if name.lower() not in ("connection", "transfer-encoding", "content-type"):
                    self.send_header(name, value)
            self.send_header("Content-Type", "text/event-stream" if complete else
                             response.getheader("Content-Type", "application/octet-stream"))
            self.send_header("Connection", "close")
            self.end_headers()
            if complete:
                with self.server.lock:
                    self.server.attempts += 1
                if response.status != 200 or select.select([self.connection], [], [], self.server.delay)[0]:
                    raise ConnectionError("Complete failed or client disconnected during merge")
            shutil.copyfileobj(response, self.wfile, 65536)
            if complete:
                self.server.delivered.set()
        finally:
            upstream.close()

    do_HEAD = do_GET = do_PUT = do_POST = do_DELETE = relay


def run(args):
    access, secret = os.environ["LAB_S3_ACCESS_KEY"], os.environ["LAB_S3_SECRET_KEY"]
    client = boto3.client("s3", endpoint_url="http://" + args.endpoint, aws_access_key_id=access,
                          aws_secret_access_key=secret, region_name="us-east-1",
                          config=Config(s3={"addressing_style": "path"}, proxies={}))
    with tempfile.TemporaryDirectory() as work, http.server.ThreadingHTTPServer(("127.0.0.1", 0), Relay) as server:
        server.endpoint, server.delay = args.endpoint, args.delay
        server.attempts, server.lock, server.delivered = 0, threading.Lock(), threading.Event()
        thread = threading.Thread(target=server.serve_forever)
        thread.start()
        try:
            credentials = ":".join(urllib.parse.quote(item, safe="") for item in (access, secret))
            target = f"s3://{credentials}@{args.bucket}.127.0.0.1:{server.server_port}/{args.prefix}"
            cmd = [str(args.binary.resolve()), "-c", str(args.config.resolve()), "sync",
                   "--id", "slow_complete", "--enable-integrity-check"]
            if not args.direct:
                cmd.append("--resume")
            try:
                result = subprocess.run([*cmd, args.source, target], cwd=work, timeout=900,
                                        stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
            except subprocess.TimeoutExpired:
                raise RuntimeError("slow Complete sync exceeded 900 seconds") from None
            if result.returncode or server.attempts != 1 or not server.delivered.is_set():
                raise RuntimeError(f"sync exit={result.returncode}, Complete attempts={server.attempts}, "
                                   f"delivered={server.delivered.is_set()}")
        finally:
            server.shutdown()
            thread.join()
    key = args.prefix + "/payload"
    obj = client.get_object(Bucket=args.bucket, Key=key)
    digest = hashlib.sha256()
    with obj["Body"] as stream:
        for chunk in iter(lambda: stream.read(1024 * 1024), b""):
            digest.update(chunk)
    if obj["ContentLength"] != args.size or digest.hexdigest() != args.sha256:
        raise RuntimeError("S3 payload size or SHA-256 mismatch")
    if client.list_multipart_uploads(Bucket=args.bucket, Prefix=args.prefix + "/").get("Uploads"):
        raise RuntimeError("multipart upload left open")
    print(f"verified one Complete, {args.delay}s silent body, {args.size} bytes and SHA-256")


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    for name in ("endpoint", "bucket", "prefix", "source", "sha256"):
        parser.add_argument("--" + name, required=True)
    parser.add_argument("--binary", type=Path, required=True)
    parser.add_argument("--config", type=Path, required=True)
    parser.add_argument("--size", type=int, required=True)
    parser.add_argument("--delay", type=int, default=44)
    parser.add_argument("--direct", action="store_true")
    run(parser.parse_args())
