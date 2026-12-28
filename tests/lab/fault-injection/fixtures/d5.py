"""Build or independently verify a deterministic 64 MiB multipart source."""
import argparse
import hashlib
from pathlib import Path


def fixture(path, verify):
    digest = hashlib.sha256()
    with path.open("rb" if verify else "xb") as stream:
        for index in range(64):
            chunk = hashlib.shake_256(f"D5/{index}".encode()).digest(1024 * 1024)
            if verify:
                if stream.read(len(chunk)) != chunk:
                    raise ValueError(f"mismatch at MiB {index}")
            else:
                stream.write(chunk)
            digest.update(chunk)
        if verify and stream.read(1):
            raise ValueError("unexpected trailing data")
    return digest.hexdigest()


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("path", type=Path)
    parser.add_argument("--verify", action="store_true")
    args = parser.parse_args()
    print(fixture(args.path, args.verify))
