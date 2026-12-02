"""Execute model-quality comparisons sequentially, preserving unsuccessful attempts."""

import json
from pathlib import Path
import shutil
import subprocess
import sys

ROOT = Path(__file__).resolve().parents[1]


def phase(name, script, arguments, relative):
    """Resume completed phases; keep a distinct receipt for each failed attempt."""
    stem = ROOT / relative
    directory, attempt = stem, 1
    while (directory / "receipt.json").exists():
        receipt = json.loads((directory / "receipt.json").read_text(encoding="utf-8"))
        if receipt.get("exit_code") == 0:
            return 0
        if "exit_code" not in receipt:
            raise SystemExit(
                "A phase has no completion receipt; inspect it before restarting: "
                + str(directory)
            )
        attempt += 1
        directory = stem.with_name(stem.name + f"-attempt{attempt}")
    return subprocess.run(
        [
            sys.executable,
            "tools/execute.py",
            "--name",
            name,
            "--script",
            script,
            "--evidence",
            directory.relative_to(ROOT).as_posix(),
            "--",
            *arguments,
        ],
        cwd=ROOT,
    ).returncode


def main():
    results = ROOT / "results/study"
    results.mkdir(parents=True, exist_ok=True)
    variants = [
        ("lr_current_median", "current", "median", "logistic"),
        ("lr_current_drop", "current", "drop", "logistic"),
        ("lr_rolling_median", "rolling", "median", "logistic"),
        ("gbt_current_median", "current", "median", "gbt"),
    ]
    index = []
    for name, features, cleaning, kind in variants:
        model = "/workspace/outputs/final/models/" + name
        train_evidence = "outputs/final/" + name + "/train_evidence"
        arguments = [
            "--output",
            model,
            "--features",
            features,
            "--cleaning",
            cleaning,
            "--model",
            kind,
        ]
        status = phase("train-" + name, "train_model.py", arguments, train_evidence)
        entry = {"name": name, "training_exit_code": status}
        if status:
            failure = ROOT / "outputs/final/models" / name / "failure.json"
            if failure.exists():
                shutil.copyfile(failure, results / (name + "_failure.json"))
            index.append(entry)
            (results / "model_runs.json").write_text(
                json.dumps(index, indent=2), encoding="utf-8"
            )
            continue
        shutil.copyfile(
            ROOT / "outputs/final/models" / name / "metadata.json",
            results / (name + "_training.json"),
        )
        shutil.copyfile(
            ROOT / "outputs/final/models" / name / "feature_weights.csv",
            results / (name + "_weights.csv"),
        )
        output = "/workspace/outputs/final/evaluations/" + name
        score_evidence = "outputs/final/" + name + "/score_evidence"
        status = phase(
            "evaluate-" + name,
            "score_model.py",
            [
                "--model",
                model,
                "--output",
                output,
                "--execution",
                "optimized",
            ],
            score_evidence,
        )
        entry["scoring_exit_code"] = status
        if not status:
            shutil.copyfile(
                ROOT / "outputs/final/evaluations" / name / "metrics.json",
                results / (name + "_metrics.json"),
            )
        index.append(entry)
        (results / "model_runs.json").write_text(
            json.dumps(index, indent=2), encoding="utf-8"
        )
        print("Finished model comparison:", entry, flush=True)
    if any(
        x.get("training_exit_code") != 0 or x.get("scoring_exit_code") != 0
        for x in index
    ):
        raise SystemExit(1)


if __name__ == "__main__":
    main()
