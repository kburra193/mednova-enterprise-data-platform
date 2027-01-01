"""Only one run may write to a lake at a time.

Uses an operating system file lock, which is released automatically if the process dies,
so a crash cannot leave a stale lock behind. It protects one machine's filesystem only;
on object storage a table format or an orchestrator has to provide this.
"""

import os
from contextlib import contextmanager
from pathlib import Path


class PipelineLocked(RuntimeError):
    pass


@contextmanager
def lake_lock(lake: Path):
    Path(lake).mkdir(parents=True, exist_ok=True)
    handle = open(Path(lake) / "_lock", "a+")  # noqa: SIM115
    try:
        try:
            if os.name == "nt":
                import msvcrt

                handle.seek(0)
                msvcrt.locking(handle.fileno(), msvcrt.LK_NBLCK, 1)
            else:
                import fcntl

                fcntl.flock(handle, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except OSError as error:
            raise PipelineLocked(f"another run is writing to {lake}") from error
        yield
    finally:
        handle.close()
