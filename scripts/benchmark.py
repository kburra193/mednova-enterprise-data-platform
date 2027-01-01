"""Run progressively larger workloads and record what was measured.

Reads benchmarks/request.json. Before each step it estimates disk and time from the
previous step and stops if they would not fit. Every result is printed as a CI notice
and saved under bench_out/.
"""

import json
import os
import platform
import shutil
import sys
import time
from pathlib import Path

import eventlog
import measure

WORK = Path("bench_work")
OUT = Path("bench_out")
JOB_BUDGET_SECONDS = 5 * 3600
# Used only for the first step, before anything has been measured.
FIRST_DISK_MB_PER_SCALE = 150
FIRST_SECONDS_PER_SCALE = 90


def environment() -> dict:
    memory = int(Path("/proc/meminfo").read_text().split("MemTotal:")[1].split()[0]) // 1000
    return {
        "cpus": os.cpu_count(),
        "memory_mb": memory,
        "os": platform.platform(),
        "python": platform.python_version(),
        "nodes": 1,
        "commit": os.environ.get("GITHUB_SHA", "")[:7],
        "run_id": os.environ.get("GITHUB_RUN_ID", ""),
    }


def preflight(scale: int, previous: dict | None, spent: float) -> dict:
    ratio = scale / previous["scale"] if previous else scale
    disk = (
        (previous["pipeline"]["peak_extra_disk_mb"] + previous["generate"]["raw_mb"]) * ratio
        if previous
        else FIRST_DISK_MB_PER_SCALE * ratio
    )
    seconds = (previous["step_seconds"] if previous else FIRST_SECONDS_PER_SCALE) * ratio
    free = shutil.disk_usage(".").free / 1e6
    estimate = {
        "disk_mb": round(disk * 1.3),
        "seconds": round(seconds * 1.2),
        "free_disk_mb": round(free),
    }
    estimate["fits"] = disk * 1.3 < free * 0.85 and spent + seconds * 1.2 < JOB_BUDGET_SECONDS
    return estimate


def tagged(log: Path, tag: str) -> dict | None:
    for line in log.read_text(errors="replace").splitlines():
        if line.startswith(tag + " "):
            return json.loads(line[len(tag) + 1 :])
    return None


def failure(log: Path) -> list[str]:
    lines = log.read_text(errors="replace").splitlines()
    return [x[:200] for x in lines if "Error" in x or "Exception" in x][:4]


def incremental_comparison(scale: int, raw: Path, lake: Path, settings: dict) -> dict:
    """Delta initial load, one small delivery, then a full rebuild of the same data."""
    python, delta_raw, delta_lake = sys.executable, WORK / "delta_raw", WORK / "delta_lake"

    def step(name: str, command: list[str]) -> dict:
        log = WORK / f"{name}.log"
        out = measure.run(command, log=log, env=settings)
        if out["exit_code"]:
            out["error"] = failure(log)
        return out

    apply = [python, "-m", "mednova.pipeline.incremental", "--lake", str(delta_lake), "--input"]
    result = {"initial_load": step("init", [*apply, str(raw)])}
    result["generate_delta"] = step(
        "gendelta",
        [
            python,
            "-m",
            "mednova.generator",
            "--scale",
            str(scale),
            "--delta",
            "1",
            "--out",
            str(delta_raw),
        ],
    )
    result["incremental"] = step("apply", [*apply, str(delta_raw)])
    logs = sorted((delta_lake / "_runs").glob("*.json"))
    if logs:
        last = json.loads(logs[-1].read_text())
        result["incremental"].update(
            stage_seconds=last["seconds"],
            merge=last.get("merge"),
            affected_claim_numbers=last.get("affected_claim_numbers"),
            status=last["status"],
        )
    result["full_rebuild"] = step(
        "full", [python, "-m", "mednova.pipeline", "--input", str(delta_raw), "--lake", str(lake)]
    )
    result["compare"] = step("compare", [python, "scripts/compare.py", str(delta_lake), str(lake)])
    result["compare"]["tables"] = tagged(WORK / "compare.log", "COMPARE")
    result["delta_size_mb"] = measure.size_mb(delta_lake)
    return result


def run_step(request: dict, scale: int, settings: dict, extras: dict) -> dict:
    shutil.rmtree(WORK, ignore_errors=True)
    WORK.mkdir()
    raw, lake, events = WORK / "raw", WORK / "lake", WORK / "eventlog"
    events.mkdir()
    python = sys.executable
    result: dict = {"scale": scale, "settings": settings}
    started = time.perf_counter()

    generate = measure.run(
        [python, "-m", "mednova.generator", "--scale", str(scale), "--out", str(raw)],
        log=WORK / "generate.log",
    )
    if generate["exit_code"]:
        return {**result, "status": "generator failed", "generate": generate}
    manifest = json.loads((raw / "manifest" / "manifest.json").read_text())
    records = sum(
        info["rows"]
        for name, info in manifest["files"].items()
        if not name.startswith(("reference/", "manifest/"))
    )
    result["generate"] = {
        **generate,
        "raw_mb": measure.size_mb(raw),
        "unique_claims": manifest["unique_claims"],
        "delivered_records": records,
    }

    env = {**settings, "MEDNOVA_EVENTLOG": str(events)}
    pipeline = measure.run(
        [python, "-m", "mednova.pipeline", "--input", str(raw), "--lake", str(lake)],
        env=env,
        log=WORK / "pipeline.log",
        timeout=request.get("timeout_seconds", 5400),
    )
    result["pipeline"] = {**pipeline, "spark": eventlog.summarise(events)}
    if pipeline["exit_code"]:
        errors = [
            x
            for x in (WORK / "pipeline.log").read_text(errors="replace").splitlines()
            if "Error" in x or "Exception" in x
        ]
        result["status"] = "pipeline failed"
        result["error"] = [x[:200] for x in errors[:4]]
        return result
    run = json.loads(sorted((lake / "_runs").glob("*.json"))[-1].read_text())
    result["pipeline"].update(
        stage_seconds=run["seconds"],
        counts=run["counts"],
        records_per_second=round(records / pipeline["seconds"]),
        size_mb={name: measure.size_mb(lake / name) for name in ("bronze", "silver", "quarantine")},
    )
    result["status"] = "succeeded"

    if request.get("verify", True):
        verify = measure.run(
            [python, "-m", "mednova.pipeline.verify", "--input", str(raw), "--lake", str(lake)],
            env=settings,
            log=WORK / "verify.log",
        )
        lines = (WORK / "verify.log").read_text(errors="replace").splitlines()
        result["verify"] = {
            "passed": verify["exit_code"] == 0,
            "checks": [" ".join(x.split()) for x in lines if "expected=" in x],
        }
    if extras.get("plans"):
        measure.run([python, "scripts/plans.py", str(lake)], log=WORK / "plans.log", env=settings)
        result["plans"] = tagged(WORK / "plans.log", "PLANS") or failure(WORK / "plans.log")
    if extras.get("incremental"):
        result["incremental_test"] = incremental_comparison(scale, raw, lake, settings)
    result["step_seconds"] = round(time.perf_counter() - started, 1)
    return result


def main() -> int:
    request = json.loads(Path("benchmarks/request.json").read_text())
    group = sys.argv[1]
    steps = request["groups"].get(group, [])
    if not steps:
        return 0
    # Fetch the Delta jar before anything is timed.
    measure.run(
        [
            sys.executable,
            "-c",
            "from mednova.pipeline.session import get_spark; get_spark(delta=True)",
        ],
        log=OUT.parent / "warmup.log",
    )
    OUT.mkdir(exist_ok=True)
    env_info, previous, spent = environment(), None, 0.0
    print(f"::notice title=Environment::{json.dumps(env_info)}")
    for step in steps:
        scale, settings = step["scale"], step.get("settings", {})
        label = f"{scale}x {step.get('label', '')}".strip()
        estimate = preflight(scale, previous, spent)
        print(f"[{label}] estimate {estimate}", flush=True)
        if not estimate["fits"]:
            print(f"::warning title=Stopped before {label}::{json.dumps(estimate)}")
            break
        result = run_step(request, scale, settings, step)
        result.update(label=step.get("label", ""), estimate=estimate, environment=env_info)
        name = f"{scale}x-{step.get('label', 'run')}.json"
        (OUT / name).write_text(json.dumps(result, indent=1) + "\n")
        compact = {k: v for k, v in result.items() if k != "environment"}
        level = "notice" if result["status"] == "succeeded" else "warning"
        print(
            f"::{level} title=Result {label}::{json.dumps(compact, separators=(',', ':'))}",
            flush=True,
        )
        spent += result.get("step_seconds", 0)
        if result["status"] == "succeeded":
            previous = result
    shutil.rmtree(WORK, ignore_errors=True)
    return 0


if __name__ == "__main__":
    sys.exit(main())
