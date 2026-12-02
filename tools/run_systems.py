"""Run storage/PySpark and streaming experiments sequentially, then validate."""

import json
from pathlib import Path
import shutil
import subprocess
import sys

ROOT = Path(__file__).resolve().parents[1]
RESULT = ROOT / "results/study"
MODEL = "/workspace/outputs/final/models/lr_current_median"


def execute(tag, script, arguments, output_argument=True):
    directory = ROOT / "outputs/final/systems" / tag
    attempt = 1
    while (directory / "evidence/receipt.json").exists():
        receipt = json.loads(
            (directory / "evidence/receipt.json").read_text(encoding="utf-8")
        )
        if receipt.get("exit_code") == 0:
            return directory
        if "exit_code" not in receipt:
            raise SystemExit(
                "A trial has no completion receipt; inspect it before restarting: "
                + str(directory)
            )
        attempt += 1
        directory = ROOT / "outputs/final/systems" / f"{tag}-attempt{attempt}"
    evidence = (directory / "evidence").relative_to(ROOT).as_posix()
    command = [
        sys.executable,
        "tools/execute.py",
        "--name",
        tag,
        "--script",
        script,
        "--evidence",
        evidence,
        "--",
        *arguments,
    ]
    if output_argument:
        command += ["--output", "/workspace/" + directory.relative_to(ROOT).as_posix()]
    result = subprocess.run(command, cwd=ROOT)
    if result.returncode:
        raise SystemExit(f"Experiment {tag} failed; evidence preserved in {directory}")
    return directory


def main():
    RESULT.mkdir(parents=True, exist_ok=True)
    index = json.loads((RESULT / "model_runs.json").read_text(encoding="utf-8"))
    if len(index) != 4 or any(
        x.get("training_exit_code") != 0 or x.get("scoring_exit_code") != 0
        for x in index
    ):
        raise SystemExit(
            "Finish the sequential model comparison before running system trials."
        )
    directory = execute("layouts", "build_layouts.py", [], False)
    shutil.copyfile(
        ROOT / "data/processed/study/layouts/layouts.json", RESULT / "layouts.json"
    )
    runs = {"batch": [], "streaming": []}
    batch = [
        ("batch_b1", "baseline", "baseline"),
        ("batch_o1", "optimized", "partitioned"),
        ("batch_o2", "optimized", "partitioned"),
        ("batch_b2", "baseline", "baseline"),
        ("batch_layout_only", "baseline", "partitioned"),
    ]
    for tag, execution, layout in batch:
        directory = execute(
            tag,
            "score_model.py",
            [
                "--model",
                MODEL,
                "--execution",
                execution,
                "--layout-path",
                "/workspace/data/processed/study/layouts/" + layout,
            ],
        )
        shutil.copyfile(directory / "metrics.json", RESULT / (tag + ".json"))
        runs["batch"].append(
            {
                "name": tag,
                "profile": execution,
                "layout": layout,
                "output": "/workspace/" + directory.relative_to(ROOT).as_posix(),
            }
        )
        (RESULT / "system_runs.json").write_text(
            json.dumps(runs, indent=2), encoding="utf-8"
        )
    for tag, profile in [
        ("stream_b1", "baseline"),
        ("stream_o1", "optimized"),
        ("stream_o2", "optimized"),
        ("stream_b2", "baseline"),
    ]:
        directory = execute(
            tag, "replay_stream.py", ["--model", MODEL, "--profile", profile]
        )
        shutil.copyfile(directory / "metrics.json", RESULT / (tag + ".json"))
        shutil.copyfile(
            directory / "evidence/progress.json", RESULT / (tag + "_progress.json")
        )
        runs["streaming"].append(
            {
                "name": tag,
                "profile": profile,
                "output": "/workspace/" + directory.relative_to(ROOT).as_posix(),
            }
        )
        (RESULT / "system_runs.json").write_text(
            json.dumps(runs, indent=2), encoding="utf-8"
        )
    execute(
        "validation",
        "validate_results.py",
        [
            "--runs",
            "/workspace/results/study/system_runs.json",
            "--output",
            "/workspace/results/study/correctness.json",
        ],
        False,
    )
    execute("stability", "check_stability.py", [], False)
    demo = execute("demo_verified", "score_model.py", ["--model", MODEL, "--latest"])
    shutil.copyfile(demo / "metrics.json", RESULT / "demo_metrics.json")
    print(
        "System trials, correctness checks, stability checks, and demo completed.",
        flush=True,
    )
    subprocess.run([sys.executable, "tools/show_results.py"], cwd=ROOT, check=True)


if __name__ == "__main__":
    main()
