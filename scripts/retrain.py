"""Idempotent retraining after batch refresh or from the user timer."""
import argparse
import datetime as dt
import fcntl
import hashlib
import json
import os
from pathlib import Path
import re
import subprocess
import sys
import tempfile

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "spark/batch"))
from fit_rotation import qualifies
from spark.streaming.preflight import REGISTRY, active_path, load_model

FEATURES = ROOT / "data/rotation/features"


def snapshot_id():
    listing = subprocess.check_output(
        ["hdfs", "dfs", "-ls", "-R", "/flight/dwd/flight", "/flight/dwd/weather_hourly"],
        text=True, timeout=120)
    days = re.findall(r"/dt=(\d{8})/", listing)
    if not days:
        raise ValueError("no DWD flight partitions")
    digest = hashlib.sha256(listing.encode())
    for month in sorted({day[:4] + "-" + day[4:6] for day in days}):
        for horizon in ("30", "120"):
            path = FEATURES / horizon / (month + ".parquet")
            if not path.is_file():
                raise ValueError("missing rotation month " + month)
            digest.update(path.read_bytes())
    # Advance only when at least one month is available for the new test year.
    last = max(days)
    year = int(last[:4]) - int(last[4:] < "0131")
    return digest.hexdigest(), year


def accepted(report, baseline):
    for lead in ("120", "30"):
        row = report[lead]
        candidate = row["winner"]
        if candidate not in ("airport", "rotation"):
            return False
        val = row["validation"]
        if not qualifies(val[candidate], val[baseline]):
            return False
    return True


def write_status(state):
    tmp = REGISTRY / "status.tmp"
    tmp.write_text(json.dumps(state, indent=2, allow_nan=False))
    tmp.replace(REGISTRY / "status.json")


def publish(candidate, previous):
    model = load_model(candidate)
    if (model["version"] != candidate.stem or active_path() != previous or
            not all(item.get("rotation") for item in model["horizons"].values())):
        raise ValueError("unexpected candidate or active model changed")
    dest = REGISTRY / candidate.name
    if dest.exists():
        raise FileExistsError(dest)
    candidate.replace(dest)
    link = REGISTRY / (candidate.stem + ".link")
    link.symlink_to(dest.name)
    link.replace(REGISTRY / "active.json")


def retrain(force=False):
    REGISTRY.mkdir(parents=True, exist_ok=True)
    with (REGISTRY / "retrain.lock").open("a") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        path = REGISTRY / "status.json"
        last = json.loads(path.read_text()) if path.exists() else {}
        state = dict(started=dt.datetime.now(dt.timezone.utc).isoformat(), status="RUNNING")
        try:
            if os.getenv("PREFLIGHT_MODEL"):
                print("Manual model override, skipping automatic promotion")
                return
            previous = active_path()
            baseline = load_model(previous)["version"]
            digest, year = snapshot_id()
            if (not force and last.get("fingerprint") == digest and last.get("active") == baseline
                    and last.get("status") in ("KEPT", "PUBLISHED")):
                print("No input change, keeping", baseline)
                return
            state.update(fingerprint=digest, year=year, baseline=baseline, active=baseline)
            write_status(state)
            with tempfile.TemporaryDirectory(dir=REGISTRY) as work:
                version = dt.datetime.now(dt.timezone.utc).strftime("preflight-%Y%m%d%H%M%S")
                output = Path(work) / (version + ".json")
                subprocess.run(["spark-submit", "--master", "local[3]", "--driver-memory", "2850m",
                                "--conf", "spark.sql.shuffle.partitions=64", "--conf",
                                "spark.sql.adaptive.coalescePartitions.enabled=false", "--conf",
                                "spark.ui.showConsoleProgress=false", "--conf",
                                "spark.driver.extraJavaOptions=-XX:ActiveProcessorCount=4",
                                "spark/batch/dynamic_snapshot.py", work, "--test-year", str(year)],
                               check=True, cwd=ROOT)
                subprocess.run([sys.executable, "-u", "spark/batch/fit_rotation.py", work, str(FEATURES),
                                "--output", str(output), "--baseline", str(previous), "--test-year", str(year)],
                               check=True, cwd=ROOT)
                report = json.loads(output.with_suffix(".metrics.json").read_text())
                if snapshot_id() != (digest, year) or active_path() != previous:
                    raise RuntimeError("inputs changed during retraining")
                state.update(report=report, status="KEPT")
                if accepted(report, baseline):
                    publish(output, previous)
                    state.update(active=version, status="PUBLISHED")
        except Exception as exc:
            state.update(status="FAILED", error=type(exc).__name__)
            raise
        finally:
            if state["status"] != "RUNNING":
                state["finished"] = dt.datetime.now(dt.timezone.utc).isoformat()
                write_status(state)
                print(state["status"], state.get("active"))


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--force", action="store_true", help="repeat training, never bypass validation")
    retrain(parser.parse_args().force)
