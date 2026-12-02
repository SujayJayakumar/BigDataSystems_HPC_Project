"""Display recorded results without Spark, Docker, or retraining."""

import argparse
import json
from pathlib import Path
from statistics import median


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--results",
        type=Path,
        default=Path(__file__).resolve().parents[1] / "results/study",
    )
    args = parser.parse_args()
    read = lambda name: json.loads((args.results / name).read_text(encoding="utf-8"))
    print("Recorded model results (seen / held-out nodes; later test period)")
    print(f"{'Model':23} {'PR-AUC':17} {'Recall, all eligible':23} {'Coverage':15}")
    for run in read("model_runs.json"):
        m = read(run["name"] + "_metrics.json")["cohorts"]
        pair = lambda k: " / ".join(f"{m[g][k]:.3f}" for g in ["seen", "heldout"])
        print(
            f"{run['name']:23} {pair('pr_auc'):17} {pair('recall_all_eligible'):23} {pair('coverage'):15}"
        )
    if (args.results / "system_runs.json").exists():
        print(
            "\nSystem timings: fixed saved model; independent batch and streaming comparisons"
        )
        runs = read("system_runs.json")
        for kind in ["batch", "streaming"]:
            grouped = {}
            for run in runs[kind]:
                m = read(run["name"] + ".json")
                group = run["profile"] + (
                    "/" + run["layout"] if kind == "batch" else ""
                )
                grouped.setdefault(group, []).append(m["elapsed_seconds"])
            for group, seconds in grouped.items():
                print(
                    f"{kind:10} {group:25}: {', '.join(f'{x:.2f}s' for x in seconds)}; median {median(seconds):.2f}s"
                )
            baseline = grouped.get(
                "baseline/baseline" if kind == "batch" else "baseline"
            )
            optimized = grouped.get(
                "optimized/partitioned" if kind == "batch" else "optimized"
            )
            if baseline and optimized:
                print(
                    f"  Measured median {kind} speedup: {median(baseline)/median(optimized):.2f}x"
                )
    if (args.results / "correctness.json").exists():
        checks = read("correctness.json")
        for kind in ["batch", "streaming"]:
            print(
                f"{kind} equivalence: {sum(x['result']['passed'] for x in checks[kind])}/{len(checks[kind])} passed"
            )
    print(
        "\nWRITEUP.md explains timing boundaries, coverage, alert policies, and limits."
    )


if __name__ == "__main__":
    main()
