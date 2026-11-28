"""A fresh heartbeat describes the NATS processing loop, not database availability."""

import json
import os
from pathlib import Path
from time import monotonic

PATH = Path("/tmp/consumer-ready")


def clear():
    PATH.unlink(missing_ok=True)


def refresh():
    temporary = PATH.with_suffix(".tmp")
    temporary.write_text(json.dumps({"pid": os.getpid(), "updated": monotonic()}))
    temporary.replace(PATH)


def healthy():
    try:
        status = json.loads(PATH.read_text())
        os.kill(status["pid"], 0)
        return 0 <= monotonic() - status["updated"] <= 5
    except (OSError, ValueError, KeyError, TypeError):
        return False


if __name__ == "__main__":
    raise SystemExit(0 if healthy() else 1)
