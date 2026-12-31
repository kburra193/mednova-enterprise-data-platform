"""One JSON record per pipeline run: what went in, what came out and how long it took."""

import json
import logging
import time
import uuid
from contextlib import contextmanager
from datetime import UTC, datetime
from pathlib import Path

log = logging.getLogger("mednova.pipeline")


class RunLog:
    def __init__(self, lake: Path) -> None:
        self.started_at = datetime.now(UTC)
        self.run_id = f"{self.started_at:%Y%m%dT%H%M%SZ}-{uuid.uuid4().hex[:6]}"
        self.folder = Path(lake) / "_runs"
        self.data: dict = {
            "run_id": self.run_id,
            "started_at": self.started_at.isoformat(),
            "status": "running",
            "seconds": {},
        }
        self._start = time.perf_counter()

    def event(self, name: str, **details) -> None:
        log.info(json.dumps({"run_id": self.run_id, "event": name, **details}, default=str))

    @contextmanager
    def stage(self, name: str):
        start = time.perf_counter()
        self.event("stage_started", stage=name)
        try:
            yield
        finally:
            self.data["seconds"][name] = round(time.perf_counter() - start, 2)
            self.event("stage_finished", stage=name, seconds=self.data["seconds"][name])

    def finish(self, status: str, error: str | None = None) -> Path:
        self.data["status"] = status
        self.data["seconds"]["total"] = round(time.perf_counter() - self._start, 2)
        if error:
            self.data["error"] = error
        self.folder.mkdir(parents=True, exist_ok=True)
        path = self.folder / f"{self.run_id}.json"
        path.write_text(json.dumps(self.data, indent=2, default=str) + "\n", encoding="utf-8")
        self.event("run_finished", status=status, log=str(path))
        return path
