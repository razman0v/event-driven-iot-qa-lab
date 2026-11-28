"""Terminal progress, stage timing and live relay of subprocess log files."""
import codecs
import os
import sys
from contextlib import contextmanager
from datetime import UTC, datetime
from time import monotonic
from zoneinfo import ZoneInfo

RUNNER_TZ = ZoneInfo("Asia/Krasnoyarsk")
RUNNER_LOG = None


def use_color():
    return sys.stdout.isatty() and "NO_COLOR" not in os.environ


def announce(message, level="INFO"):
    stamp = datetime.now(UTC).astimezone(RUNNER_TZ).isoformat(timespec="seconds")
    line = f"[{stamp}] {level:<5} lab | {message}"
    if RUNNER_LOG is not None:
        try:
            with RUNNER_LOG.open("a") as output:
                output.write(line + "\n")
        except OSError:
            pass  # Progress display must not prevent resource cleanup.
    color = "\033[31m" if level == "ERROR" else "\033[33m" if level == "WARN" else "\033[36m"
    try:
        print(f"\n{color}{line}\033[0m" if use_color() else f"\n{line}", flush=True)
    except (OSError, UnicodeError):
        pass


@contextmanager
def stage(name):
    started = monotonic()
    status = {"exit_code": 0}
    announce(f"START | {name}")
    try:
        yield status
    except BaseException:
        announce(f"FAILED | {name} | duration={monotonic() - started:.2f}s", "ERROR")
        raise
    else:
        code = status["exit_code"]
        announce(f"FINISH | {name} | exit={code} | duration={monotonic() - started:.2f}s",
                 "INFO" if code == 0 else "ERROR")


def relay_log(path, offset, finished):
    """Tail only newly appended bytes; leave subprocess timeouts and exit codes intact."""
    decoder = codecs.getincrementaldecoder("utf-8")(errors="replace")
    try:
        with path.open("rb") as source:
            source.seek(offset)
            while True:
                chunk = source.read(8192)
                if chunk:
                    sys.stdout.write(decoder.decode(chunk))
                    sys.stdout.flush()
                elif finished.wait(0.05):
                    # The child has exited. Drain bytes written just before the stop signal.
                    sys.stdout.write(decoder.decode(source.read(), final=True))
                    sys.stdout.flush()
                    break
    except (OSError, UnicodeError):
        # Terminal failure must not prevent the supervisor from stopping/cleaning resources.
        pass


