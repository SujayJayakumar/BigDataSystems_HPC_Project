"""Run one Spark command, preserving logs, timing boundaries, and UI evidence."""

import argparse
from datetime import datetime, timezone
import hashlib
import json
import os
from pathlib import Path
import subprocess
import threading
import time

ROOT = Path(__file__).resolve().parents[1]


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--name", required=True)
    parser.add_argument("--script", required=True)
    parser.add_argument("--evidence", required=True)
    parser.add_argument("arguments", nargs=argparse.REMAINDER)
    args = parser.parse_args()
    evidence = (ROOT / args.evidence).resolve()
    if not evidence.is_relative_to(ROOT):
        raise SystemExit("Evidence must remain inside the project workspace")
    evidence.mkdir(parents=True, exist_ok=True)
    receipt_path = evidence / "receipt.json"
    if receipt_path.exists():
        raise SystemExit("Use a new evidence directory to preserve earlier attempts.")
    arguments = args.arguments[1:] if args.arguments[:1] == ["--"] else args.arguments
    container_evidence = "/workspace/" + evidence.relative_to(ROOT).as_posix()
    command = [
        "docker",
        "compose",
        "run",
        "--rm",
        "--service-ports",
        "spark",
        "/opt/spark/bin/spark-submit",
        "--driver-memory",
        "2g",
        "--master",
        "local[2]",
        "/workspace/src/" + args.script,
        "--evidence",
        container_evidence,
        "--hold-ui",
        "120",
        *arguments,
    ]
    receipt = {
        "name": args.name,
        "command": command,
        "started_at_utc": datetime.now(timezone.utc).isoformat(),
        "source_sha256": {
            p.relative_to(ROOT).as_posix(): hashlib.sha256(p.read_bytes()).hexdigest()
            for p in sorted((ROOT / "src").rglob("*.py"))
        },
    }
    receipt_path.write_text(json.dumps(receipt, indent=2), encoding="utf-8")
    with (evidence / "run.log").open("wb") as log:
        process = subprocess.Popen(
            command, cwd=ROOT, stdout=log, stderr=subprocess.STDOUT
        )

        def capture():
            while process.poll() is None:
                if (evidence / "ui_ready").exists():
                    try:
                        with (evidence / "ui_capture.log").open("wb") as capture_log:
                            result = subprocess.run(
                                [
                                    "node",
                                    str(ROOT / "tools/capture_spark.cjs"),
                                    str(evidence),
                                ],
                                cwd=ROOT,
                                stdout=capture_log,
                                stderr=subprocess.STDOUT,
                                timeout=100,
                            )
                        receipt["ui_capture_exit_code"] = result.returncode
                    except Exception as exc:
                        receipt["ui_capture_error"] = str(exc)
                    finally:
                        (evidence / "release_ui").write_text("observer finished")
                    return
                time.sleep(1)

        observer = threading.Thread(target=capture, daemon=True)
        observer.start()
        exit_code = process.wait()
        observer.join(timeout=5)
    receipt.update(
        {"ended_at_utc": datetime.now(timezone.utc).isoformat(), "exit_code": exit_code}
    )
    receipt_path.write_text(json.dumps(receipt, indent=2), encoding="utf-8")
    tail = (
        (evidence / "run.log")
        .read_text(encoding="utf-8", errors="replace")
        .splitlines()[-15:]
    )
    print("\n".join(tail), flush=True)
    print(f"{args.name}: exit {exit_code}; evidence {evidence}", flush=True)
    raise SystemExit(exit_code)


if __name__ == "__main__":
    main()
