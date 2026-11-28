import os
import re
from dataclasses import dataclass
from pathlib import Path


@dataclass(frozen=True)
class Settings:
    run_id: str
    manifest: Path

    @classmethod
    def load(cls):
        run_id = os.environ["RUN_ID"]
        if not re.fullmatch(r"[A-Za-z0-9]{1,48}", run_id):
            raise ValueError("invalid_run_id")
        return cls(run_id, Path(os.getenv("MANIFEST", "/run/lab/manifest.json")))

    @property
    def stream(self):
        return f"LAB_{self.run_id}"

    @property
    def subject(self):
        return f"lab.{self.run_id}.measurements.v1"

    @property
    def durable(self):
        return f"INGEST_{self.run_id}"
