"""Run an explicit Compose operation in the context of an existing lab manifest."""

import argparse
import subprocess
from pathlib import Path

from run_lab import ROOT, Stand


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("directory", type=Path)
    parser.add_argument("arguments", nargs=argparse.REMAINDER)
    args = parser.parse_args()
    directory = args.directory.resolve()
    if directory.parent != (ROOT / ".runs").resolve() or not args.arguments:
        parser.error("provide an existing project .runs/<run_id> and Compose arguments")
    stand = Stand(directory)
    return subprocess.run(stand.command + args.arguments, cwd=ROOT, env=stand.env,
                          check=False).returncode


if __name__ == "__main__":
    raise SystemExit(main())
