"""Opt-in, run/event-scoped crash barriers. No HTTP or Docker access."""

import asyncio
import json
import os

from iot_lab.manifest import read

POINTS = {"before_commit", "after_commit_before_ack"}


class Barrier:
    @staticmethod
    def enabled(settings):
        return (os.getenv("LAB_FAILURE_MODE") == "1"
                and read(settings.manifest).get("failure_mode") is True)

    def __init__(self, settings, msg, event_id, log):
        self.settings, self.msg, self.event_id, self.log = settings, msg, str(event_id), log

    async def wait(self, point, deadline=None):
        if os.getenv("LAB_FAILURE_MODE") != "1":
            return
        settings = self.settings
        directory = settings.manifest.parent / "failpoints"
        try:
            config = read(directory / "selected.json")
        except FileNotFoundError:
            return
        if (point not in POINTS or config != {"run_id": settings.run_id,
                                             "event_id": self.event_id, "point": point}
                or not read(settings.manifest).get("failure_mode")):
            return
        marker = directory / f"{point}-{self.event_id}.reached"
        temporary = directory / f".{os.getpid()}.tmp"
        record = {**config, "stream_sequence": self.msg.metadata.sequence.stream,
                  "delivery_attempt": self.msg.metadata.num_delivered}
        try:
            with temporary.open("w") as output:
                json.dump(record, output)
                output.flush()
                os.fsync(output.fileno())
            try:
                # link publishes the complete marker atomically, without replacing an old one.
                os.link(temporary, marker)
            except FileExistsError:
                return
        finally:
            temporary.unlink(missing_ok=True)
        self.log("testpoint_reached", self.msg, self.event_id, point=point)
        release = marker.with_suffix(".release")
        remaining = None
        if deadline is not None:
            remaining = max(0, deadline.when() - asyncio.get_running_loop().time())
            deadline.reschedule(None)
        try:
            async with asyncio.timeout(60):
                while not release.exists():
                    await asyncio.sleep(0.1)
            self.log("testpoint_released", self.msg, self.event_id, point=point)
        finally:
            if deadline is not None:
                deadline.reschedule(asyncio.get_running_loop().time() + remaining)
