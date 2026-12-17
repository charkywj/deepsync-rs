"""Exercise the locked CLI and real SDK with an isolated, in-memory S3 endpoint."""
import argparse
import hashlib
import logging
import os
from pathlib import Path
import sys
import tempfile

import boto3
from moto.server import ThreadedMotoServer

from s3_complete import run


def main(binary):
    os.environ.update(LAB_S3_ACCESS_KEY="ci-test", LAB_S3_SECRET_KEY="isolated-ci-only",
                      NO_PROXY="127.0.0.1", S3_IGNORE_SUBDOMAIN_BUCKETNAME="true")
    os.environ.pop("S3_OPERATION_TIMEOUT", None)
    logging.getLogger("werkzeug").setLevel(logging.ERROR)
    server = ThreadedMotoServer(ip_address="127.0.0.1", port=0, verbose=False)
    server.start()
    try:
        host, port = server.get_host_and_port()
        endpoint = f"{host}:{port}"
        client = boto3.client("s3", endpoint_url="http://" + endpoint, region_name="us-east-1",
                              aws_access_key_id=os.environ["LAB_S3_ACCESS_KEY"],
                              aws_secret_access_key=os.environ["LAB_S3_SECRET_KEY"])
        client.create_bucket(Bucket="slow-complete")
        with tempfile.TemporaryDirectory() as root:
            source = Path(root) / "source"
            source.mkdir()
            payload = source / "payload"
            data = bytes(range(256)) * (12 * 4096)
            payload.write_bytes(data)
            config = Path(root) / "config.toml"
            config.write_text("[sync]\nis_source_reserved = true\n[database]\nenabled = false\n")
            run(argparse.Namespace(binary=binary, config=config, endpoint=endpoint, bucket="slow-complete",
                                   source=str(source), prefix="direct", size=len(data), delay=44,
                                   sha256=hashlib.sha256(data).hexdigest(), direct=True))
            if payload.read_bytes() != data:
                raise RuntimeError("source changed")
    finally:
        server.stop()


if __name__ == "__main__":
    main(Path(sys.argv[1]))
