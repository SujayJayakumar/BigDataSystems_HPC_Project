"""Build the compact writeup, figures, PDF, and deck data from recorded evidence.

This does not execute Spark or change any experiment. Run after run_systems.py.
Install matplotlib and reportlab to rebuild the figures/PDF.
"""

import csv
from datetime import datetime
import gzip
import hashlib
import json
from pathlib import Path
import re
import shutil
from statistics import median
import sys

ROOT = Path(__file__).resolve().parents[1]
RESULT = ROOT / "results/study"
NAMES = [
    "lr_current_median",
    "lr_current_drop",
    "lr_rolling_median",
    "gbt_current_median",
]
LABELS = [
    "LR current + median",
    "LR current + drop",
    "LR rolling + median",
    "GBT current + median",
]


def read(path):
    return json.loads(Path(path).read_text(encoding="utf-8"))


def write(path, data):
    Path(path).parent.mkdir(parents=True, exist_ok=True)
    Path(path).write_text(
        json.dumps(data, indent=2, allow_nan=False) + "\n", encoding="utf-8"
    )


def pair(metric, key, digits=3):
    return " / ".join(
        (
            "—"
            if metric["cohorts"][g].get(key) is None
            else f"{metric['cohorts'][g][key]:.{digits}f}"
        )
        for g in ["seen", "heldout"]
    )


def table(headers, rows):
    return "\n".join(
        [
            "| " + " | ".join(map(str, headers)) + " |",
            "| " + " | ".join(["---"] * len(headers)) + " |",
        ]
        + ["| " + " | ".join(map(str, row)) + " |" for row in rows]
    )


def evidence():
    """Publish a bounded, attributable snapshot; leave huge event logs local."""
    destination = RESULT / "evidence"
    index = []
    sources = sorted((ROOT / "outputs/final").rglob("receipt.json"))
    for receipt in sources:
        data = read(receipt)
        if data.get("exit_code") != 0:
            continue
        source = receipt.parent
        relative = source.relative_to(ROOT / "outputs/final")
        target = destination / relative
        target.mkdir(parents=True, exist_ok=True)
        files = []
        for name in [
            "receipt.json",
            "application.json",
            "feature_plan.txt",
            "training_plan.txt",
            "score_plan_before.txt",
            "score_plan_after.txt",
            "stream_plan.txt",
            "jobs.json",
            "stages.json",
            "sql.json",
            "storage.json",
            "executors.json",
            "run.log",
            "ui/manifest.json",
        ]:
            p = source / name
            if not p.exists():
                continue
            compressed = name in ["jobs.json", "stages.json", "sql.json", "run.log"]
            output = target / (name + (".gz" if compressed else ""))
            output.parent.mkdir(parents=True, exist_ok=True)
            raw = p.read_bytes()
            if compressed:
                # mtime=0 makes a rebuild byte-for-byte deterministic.
                output.write_bytes(gzip.compress(raw, mtime=0))
            else:
                output.write_bytes(raw)
            files.append(
                {
                    "path": output.relative_to(RESULT).as_posix(),
                    "original_bytes": len(raw),
                    "original_sha256": hashlib.sha256(raw).hexdigest(),
                }
            )
        if data["name"] in ["batch_b1", "batch_o1", "stream_b1", "stream_o1"]:
            for name in ["jobs.png", "slowest-stage.png", "streaming.png"]:
                p = source / "ui" / name
                if p.exists():
                    (target / "ui").mkdir(exist_ok=True)
                    shutil.copyfile(p, target / "ui" / name)
        index.append(
            {
                "run": data["name"],
                "local_evidence": source.relative_to(ROOT).as_posix(),
                "files": files,
            }
        )
    write(RESULT / "evidence_index.json", index)
    for name in ["manifest.json", "quality.json"]:
        shutil.copyfile(ROOT / "data/processed/study" / name, RESULT / name)
    shutil.copyfile(
        ROOT / "outputs/final/validation/tests.log", RESULT / "unit_tests.log"
    )
    return index


def stage_summary(index):
    rows = []
    for entry in index:
        source = ROOT / entry["local_evidence"]
        stages = read(source / "stages.json")
        completed = [x for x in stages if x.get("status") == "COMPLETE"]

        def seconds(s):
            return (
                datetime.fromisoformat(s["completionTime"].replace("GMT", "+00:00"))
                - datetime.fromisoformat(s["submissionTime"].replace("GMT", "+00:00"))
            ).total_seconds()

        slow = max(completed, key=seconds) if completed else {}
        rows.append(
            {
                "run": entry["run"],
                "completed_stages": len(completed),
                "tasks": sum(s.get("numCompleteTasks", 0) for s in completed),
                "input_bytes_metric": sum(s.get("inputBytes", 0) for s in completed),
                "shuffle_read_bytes_metric": sum(
                    s.get("shuffleReadBytes", 0) for s in completed
                ),
                "shuffle_write_bytes_metric": sum(
                    s.get("shuffleWriteBytes", 0) for s in completed
                ),
                "disk_spilled_bytes": sum(
                    s.get("diskBytesSpilled", 0) for s in completed
                ),
                "slowest_stage": slow.get("stageId"),
                "slowest_stage_seconds": seconds(slow) if slow else None,
                "slowest_description": slow.get("name", ""),
            }
        )
    write(RESULT / "stage_summary.json", rows)
    with (RESULT / "stage_summary.csv").open("w", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(f, fieldnames=list(rows[0]))
        writer.writeheader()
        writer.writerows(rows)
    return rows


def plots(models, runs, stability):
    import matplotlib

    matplotlib.use("Agg")
    import matplotlib.pyplot as plt
    import numpy as np

    plt.rcParams.update(
        {
            "font.family": "DejaVu Sans",
            "font.size": 10,
            "axes.spines.top": False,
            "axes.spines.right": False,
            "axes.titleweight": "bold",
            "savefig.dpi": 170,
        }
    )
    folder = RESULT / "figures"
    folder.mkdir(exist_ok=True)
    blue, teal, orange = "#2457A7", "#168274", "#CB6B34"
    fig, axes = plt.subplots(1, 2, figsize=(10.2, 3.1), layout="constrained")
    x = np.arange(2)
    for offset, name, color in [(-0.18, NAMES[0], blue), (0.18, NAMES[1], orange)]:
        m = models[name]
        axes[0].bar(
            x + offset,
            [
                m["cohorts"][g]["scored_positives"]
                / m["cohorts"][g]["eligible_positives"]
                * 100
                for g in ["seen", "heldout"]
            ],
            0.36,
            color=color,
            label="Median + flags" if name == NAMES[0] else "Drop incomplete",
        )
    axes[0].set(
        xticks=x,
        xticklabels=["Seen nodes", "Held-out nodes"],
        ylim=(0, 112),
        ylabel="Eligible positives retained (%)",
        title="Q1 · Cleaning changes coverage",
    )
    axes[0].legend(fontsize=8, loc="upper right")
    x = np.arange(3)
    for offset, group, color in [(-0.18, "seen", blue), (0.18, "heldout", teal)]:
        axes[1].bar(
            x + offset,
            [
                models[n]["cohorts"][group]["pr_auc"]
                for n in [NAMES[0], NAMES[2], NAMES[3]]
            ],
            0.36,
            color=color,
            label=group.replace("heldout", "Held-out").capitalize(),
        )
    axes[1].set(
        xticks=x,
        xticklabels=["Current LR", "Rolling LR", "Current GBT"],
        ylim=(0, 0.68),
        ylabel="Test PR-AUC",
        title="Q2 · History helps; tree is mixed",
    )
    axes[1].legend(fontsize=8)
    fig.savefig(folder / "quality.png", facecolor="white")
    plt.close(fig)
    fig, axes = plt.subplots(1, 2, figsize=(10.2, 3.1), layout="constrained")
    for n, linestyle in [(NAMES[0], "-"), (NAMES[2], "--")]:
        for g, color in [("seen", blue), ("heldout", teal)]:
            months = models[n]["months"][g]
            keys = sorted(months)
            axes[0].plot(
                [k[5:] for k in keys],
                [months[k]["recall_all_eligible"] for k in keys],
                marker="o",
                ls=linestyle,
                color=color,
                label=("Rolling" if n == NAMES[2] else "Current") + " · " + g,
            )
    axes[0].set(
        ylim=(-0.02, 1),
        ylabel="Recall on all eligible positives",
        title="Q3 · Later-month recall varies",
    )
    axes[0].legend(fontsize=7, ncol=2)
    keys = list(stability["comparisons"])
    axes[1].barh(
        np.arange(len(keys)),
        [stability["comparisons"][k]["top5_jaccard"] for k in keys],
        color=teal,
    )
    axes[1].set(
        yticks=np.arange(len(keys)),
        yticklabels=[k.replace("_", " ") for k in keys],
        xlim=(0, 1),
        xlabel="Top-5 sensor-effect Jaccard",
        title="Training-subset rank agreement",
    )
    fig.savefig(folder / "stability.png", facecolor="white")
    plt.close(fig)
    fig, axes = plt.subplots(1, 2, figsize=(10.2, 3), layout="constrained")
    groups = [
        [
            ("Baseline", "batch_b", blue),
            ("Layout only¹", "batch_layout", orange),
            ("Layout + reuse", "batch_o", teal),
        ],
        [
            ("64 files / 1 per batch", "stream_b", blue),
            ("8 files / 8 per batch", "stream_o", teal),
        ],
    ]
    for ax, kind, specs in zip(axes, ["batch", "streaming"], groups):
        for i, (label, prefix, color) in enumerate(specs):
            vals = [
                read(RESULT / (r["name"] + ".json"))["elapsed_seconds"]
                for r in runs[kind]
                if r["name"].startswith(prefix)
            ]
            ax.bar(i, median(vals), 0.6, color=color)
            ax.scatter([i] * len(vals), vals, s=25, color="#172238", zorder=3)
            ax.text(
                i, max(vals) * 1.035, f"{median(vals):.1f}s", ha="center", fontsize=9
            )
        ax.set(
            xticks=range(len(specs)),
            xticklabels=[x[0] for x in specs],
            ylabel="Elapsed seconds (lower is better)",
            title=(
                "Batch · same 396,768 score rows"
                if kind == "batch"
                else "Streaming · same final daily aggregates"
            ),
        )
        ax.set_ylim(0, ax.get_ylim()[1] * 1.13)
        ax.tick_params(axis="x", labelsize=8)
    fig.savefig(folder / "systems.png", facecolor="white")
    plt.close(fig)
    fig, ax = plt.subplots(figsize=(10.2, 1.75), layout="constrained")
    ax.set(xlim=(0, 10), ylim=(0, 2))
    ax.axis("off")

    def box(x, y, label, color=blue):
        ax.text(
            x,
            y,
            label,
            ha="center",
            va="center",
            fontsize=8,
            color=color,
            bbox={
                "boxstyle": "round,pad=.5",
                "facecolor": "#E9EFF7",
                "edgecolor": "#D5DDE9",
            },
        )

    def arrow(a, b, y):
        ax.annotate(
            "",
            xy=(b, y),
            xytext=(a, y),
            arrowprops={"arrowstyle": "->", "color": "#526078"},
        )

    for x, label in [
        (1, "Raw node Parquet"),
        (3.6, "Exchange(node) + sort\ncausal windows / labels"),
        (6.4, "Prepared Parquet\nyear / month"),
        (9, "Train → saved bundle\ntrain / validation only"),
    ]:
        box(x, 1.45, label)
    for a, b in [(1.95, 2.45), (4.8, 5.35), (7.35, 7.8)]:
        arrow(a, b, 1.45)
    for x, label in [
        (1, "Feature-ready file feed"),
        (3.6, "Load bundle + score\n(no fitting)"),
        (6.4, "Exchange(node, day)\nstateful aggregation"),
        (9, "Versioned Parquet\nlatest pointer"),
    ]:
        box(x, 0.45, label, teal)
    for a, b in [(2.05, 2.5), (4.7, 5.2), (7.6, 7.85)]:
        arrow(a, b, 0.45)
    fig.savefig(folder / "pipeline.png", facecolor="white")
    plt.close(fig)


def pdf(markdown):
    # Optional workspace installation; normal installations need no path change.
    deps = ROOT / "outputs/build_deps"
    if deps.exists():
        sys.path.insert(0, str(deps))
    from reportlab.lib import colors
    from reportlab.lib.styles import getSampleStyleSheet, ParagraphStyle
    from reportlab.lib.enums import TA_LEFT
    from reportlab.platypus import (
        SimpleDocTemplate,
        Paragraph,
        Spacer,
        Table,
        TableStyle,
        Image,
        PageBreak,
    )
    from xml.sax.saxutils import escape

    styles = getSampleStyleSheet()
    styles.add(
        ParagraphStyle(
            name="Compact", fontName="Helvetica", fontSize=9, leading=12, spaceAfter=6
        )
    )
    styles.add(
        ParagraphStyle(name="Cell", fontName="Helvetica", fontSize=7.2, leading=9)
    )
    styles["Heading1"].fontSize, styles["Heading1"].leading = 18, 21
    styles["Heading2"].fontSize, styles["Heading2"].leading = 12, 15

    def rich(s):
        s = re.sub(r"!\[.*?\]\(.*?\)", "", s)
        s = escape(s)
        s = re.sub(
            r"\[([^\]]+)\]\(([^)]+)\)",
            lambda m: '<link href="' + m[2] + '"><u>' + m[1] + "</u></link>",
            s,
        )
        s = re.sub(r"\*\*(.*?)\*\*", r"<b>\1</b>", s)
        return s.replace("`", "")

    flow, lines, i = [], markdown.splitlines(), 0
    while i < len(lines):
        line = lines[i].strip()
        if line == "<!-- PAGE -->":
            flow.append(PageBreak())
        elif line.startswith("!["):
            path = ROOT / re.search(r"\]\((.*?)\)", line)[1]
            im = Image(str(path))
            im.drawWidth, im.drawHeight = 500, 500 * im.imageHeight / im.imageWidth
            flow += [im, Spacer(1, 5)]
        elif line.startswith("|"):
            rows = []
            while i < len(lines) and lines[i].startswith("|"):
                row = [c.strip() for c in lines[i].strip().strip("|").split("|")]
                if not all(re.fullmatch(r"[-: ]+", c) for c in row):
                    rows.append([Paragraph(rich(c), styles["Cell"]) for c in row])
                i += 1
            widths = [500 / len(rows[0])] * len(rows[0])
            widths[0] *= 1.4
            difference = sum(widths) - 500
            for j in range(1, len(widths)):
                widths[j] -= difference / (len(widths) - 1)
            t = Table(rows, colWidths=widths, repeatRows=1, hAlign="LEFT")
            t.setStyle(
                TableStyle(
                    [
                        ("BACKGROUND", (0, 0), (-1, 0), colors.HexColor("#E9EFF7")),
                        ("LINEBELOW", (0, 0), (-1, 0), 0.6, colors.HexColor("#2457A7")),
                        ("VALIGN", (0, 0), (-1, -1), "TOP"),
                        ("BOTTOMPADDING", (0, 0), (-1, -1), 4),
                        ("TOPPADDING", (0, 0), (-1, -1), 4),
                    ]
                )
            )
            flow += [t, Spacer(1, 7)]
            continue
        elif line.startswith("# "):
            flow.append(Paragraph(rich(line[2:]), styles["Heading1"]))
        elif line.startswith("## "):
            flow.append(Paragraph(rich(line[3:]), styles["Heading2"]))
        elif line and not line.startswith("<!--"):
            flow.append(Paragraph(rich(line), styles["Compact"]))
        i += 1

    def footer(canvas, doc):
        canvas.setFont("Helvetica", 8)
        canvas.setFillColor(colors.HexColor("#526078"))
        canvas.drawString(
            48, 28, "M100 · Sujay Jayakumar and Yi Hung Lim · December 2, 2026"
        )
        canvas.drawRightString(548, 28, str(doc.page))

    SimpleDocTemplate(
        str(ROOT / "WRITEUP.pdf"),
        pagesize=(596, 842),
        leftMargin=48,
        rightMargin=48,
        topMargin=36,
        bottomMargin=44,
        title="M100: Measured Node Risk and System Experiments",
        author="Sujay Jayakumar and Yi Hung Lim",
    ).build(flow, onFirstPage=footer, onLaterPages=footer)


def main():
    required = [
        "correctness.json",
        "stability.json",
        "demo_metrics.json",
        "system_runs.json",
    ]
    for name in required:
        if not (RESULT / name).exists():
            raise SystemExit("Finish system experiments first: missing " + name)
    index = evidence()
    stages = stage_summary(index)
    manifest, quality = read(RESULT / "manifest.json"), read(RESULT / "quality.json")
    models = {n: read(RESULT / (n + "_metrics.json")) for n in NAMES}
    training = {n: read(RESULT / (n + "_training.json")) for n in NAMES}
    runs, layouts, correct, stability = [
        read(RESULT / n)
        for n in [
            "system_runs.json",
            "layouts.json",
            "correctness.json",
            "stability.json",
        ]
    ]
    assert all(
        x["result"]["passed"] for k in ["batch", "streaming"] for x in correct[k]
    )
    batch_b = [
        read(RESULT / (r["name"] + ".json"))["elapsed_seconds"]
        for r in runs["batch"]
        if r["name"].startswith("batch_b")
    ]
    batch_o = [
        read(RESULT / (r["name"] + ".json"))["elapsed_seconds"]
        for r in runs["batch"]
        if r["name"].startswith("batch_o")
    ]
    stream_b = [
        read(RESULT / (r["name"] + ".json"))["elapsed_seconds"]
        for r in runs["streaming"]
        if r["profile"] == "baseline"
    ]
    stream_o = [
        read(RESULT / (r["name"] + ".json"))["elapsed_seconds"]
        for r in runs["streaming"]
        if r["profile"] == "optimized"
    ]
    speed = {
        "batch": median(batch_b) / median(batch_o),
        "streaming": median(stream_b) / median(stream_o),
    }
    plots(models, runs, stability)
    model_rows = [
        [
            label,
            pair(models[n], "pr_auc"),
            pair(models[n], "recall_all_eligible"),
            pair(models[n], "false_alerts_per_node_day", 4),
            pair(models[n], "coverage"),
            f"{training[n]['fit_seconds']:.1f} / {training[n]['training_total_seconds']:.1f} / {models[n]['elapsed_seconds']:.1f}",
            f"{training[n]['policy']['alert_threshold']:g}",
        ]
        for n, label in zip(NAMES, LABELS)
    ]
    calibration_rows = [
        [
            label,
            pair(models[n], "brier_raw", 4),
            pair(models[n], "brier_calibrated", 4),
            pair(models[n], "ece_10_bins", 4),
            pair(models[n], "abstention_fraction"),
        ]
        for n, label in zip(NAMES, LABELS)
    ]
    months = sorted(models[NAMES[0]]["months"]["seen"])
    monthly_rows = []
    for month in months:
        row = [month]
        for n in [NAMES[0], NAMES[2]]:
            vals = [models[n]["months"][g][month] for g in ["seen", "heldout"]]
            row += [
                " / ".join(
                    (
                        "NA"
                        if v["pr_auc_binned_approx"] is None
                        else f"{v['pr_auc_binned_approx']:.3f}"
                    )
                    for v in vals
                ),
                " / ".join(
                    (
                        "NA"
                        if v["recall_all_eligible"] is None
                        else f"{v['recall_all_eligible']:.3f}"
                    )
                    for v in vals
                ),
            ]
        row.append(
            " / ".join(
                str(models[NAMES[0]]["months"][g][month]["eligible_positives"])
                for g in ["seen", "heldout"]
            )
        )
        monthly_rows.append(row)
    stability_rows = [
        [
            k.replace("_", " "),
            f"{v['top5_jaccard']:.3f}",
            (
                f"{v['spearman_sensor_effect']:.3f}"
                if v["spearman_sensor_effect"] is not None
                else "undefined"
            ),
        ]
        for k, v in stability["comparisons"].items()
    ]
    sys_rows = []
    for kind in ["batch", "streaming"]:
        for r in runs[kind]:
            m = read(RESULT / (r["name"] + ".json"))
            sys_rows.append(
                [
                    r["name"],
                    r.get("layout", "")
                    or str(m.get("source_files_processed", "")) + " files",
                    f"{m['elapsed_seconds']:.2f}",
                    str(m.get("nonempty_microbatches", "—")),
                ]
            )
    stage_rows = [
        [
            s["run"],
            s["completed_stages"],
            s["tasks"],
            f"{s['input_bytes_metric']/1e6:.1f}",
            f"{s['shuffle_read_bytes_metric']/1e6:.1f}",
            f"{s['disk_spilled_bytes']/1e6:.1f}",
            f"{s['slowest_stage_seconds']:.2f}",
        ]
        for s in stages
        if s["run"] in ["batch_b1", "batch_o1", "stream_b1", "stream_o1"]
    ]
    common = correct["common_cleaning_cohort"]
    demo = read(RESULT / "demo_metrics.json")
    drop_pos = " / ".join(
        f"{models[NAMES[1]]['cohorts'][g]['scored_positives']/models[NAMES[1]]['cohorts'][g]['eligible_positives']:.1%}"
        for g in ["seen", "heldout"]
    )
    legacy = ROOT / "results/legacy/diagnostic_writeup.md"
    if not legacy.exists():
        legacy.parent.mkdir(parents=True, exist_ok=True)
        old = (ROOT / "WRITEUP.md").read_text(encoding="utf-8")
        old = re.sub(r"(\]\()(?!https?://|#|/)([^)]+)(\))", r"\1../../\2\3", old)
        legacy.write_text(old, encoding="utf-8")
    saving = median(batch_b) - median(batch_o)
    layout_cost = layouts["layouts"]["partitioned"]["construction_seconds"]
    amortization = (
        f"about {layout_cost / saving:.1f} repeated queries"
        if saving > 0
        else "no observed batch payback"
    )
    lead = models[NAMES[0]]["cohorts"]
    report = f"""# M100: Node Risk and System Experiments

Sujay Jayakumar and Yi Hung Lim · December 2, 2026 · Option B

## Scope and method

Predict Nagios anomaly status **exactly 15 minutes ahead** from node telemetry; 0 is normal, 1/2 anomalous, unknown/missing targets and other time gaps are excluded. These are operational alerts, not confirmed hardware failures. [M100](https://doi.org/10.5281/zenodo.7541722) provides rack archives with per-node Parquet files and 15-minute summaries (CC BY 4.0).

The measured slice is **32 nodes, racks 17/37, {manifest['input_bytes']:,} raw Parquet bytes**, 16 predeclared power/temperature/fan channels: 2,704,347 valid-time rows → 2,413,869 eligible examples; 290,478 excluded; no duplicate node/timestamps. It exceeds 10% of this host's 8.36 GB RAM; the full 24.8 GB source was not processed. Dates span May 2020–September 2022. Frozen target-time boundaries: training before **2022-01-10 19:39 UTC**, validation before **2022-05-21 08:42 UTC**, then test. Seven systematically selected nodes are held out entirely; 25 nodes supply training/validation. Test: **309,975 seen-node rows (3,207 positives)** and **86,793 held-out rows (686 positives)**.

Python/PySpark builds causal per-node windows and partitioned Parquet → `train_model.py` fits and saves preprocessing, model, calibration and policy → `score_model.py` / `replay_stream.py` load that bundle. Scoring never fits. Medians, class weights and features use training only; unweighted logit calibration and threshold selection use seen-node validation only. Alert threshold maximizes validation F1 over a frozen grid subject to ≤0.5 false alerts per observed node-day; monitor is half that threshold, with abstain between. This band is a review heuristic. Calibration and policy share validation, so validation quality is optimistic; test remains untouched.

## Q1–Q2: Cleaning, history and nonlinear model

All paired entries below are **seen / held-out** test nodes. PR-AUC uses Spark's 1,000-bin evaluator; recall counts every eligible positive, including unscored drop rows. False-alert rate counts repeated alerts per eligible node/date. LR is capped at 20 iterations (L2=0.01); GBT at eight depth-three trees. Fit, total training/calibration and scoring times below are separate from the controlled system benchmarks.

{table(['Variant', 'PR-AUC', 'Recall', 'False alerts/day', 'Coverage', 'Fit/train/score s', 'Alert ≥'], model_rows)}

![Cleaning and model comparison](results/study/figures/quality.png)

**Cleaning:** drop retains {drop_pos} of eligible positives, despite ~98% row coverage. On the **same {common['rows']:,} complete-case test keys**, median PR-AUC={common['median_pr_auc']:.3f}, drop={common['drop_pr_auc']:.3f}: similar ranking. The whole-population difference largely concerns coverage and missingness signal. **History:** trailing inclusive one-hour mean/range/slope adds 48 features to 16 current readings, plus missing flags; slope is current minus oldest observed value per elapsed hour. Rolling LR improves PR-AUC/recall at higher fit cost and false-alert rate. **Tree:** the fixed shallow GBT is mixed. Drop and GBT choose threshold 1, yielding no alerts under this grid/budget; test results were not used to retune them.

<!-- PAGE -->
## Q3: Stability and calibration

![Time and feature stability](results/study/figures/stability.png)

{table(['Test month', 'Current PR*', 'Current recall', 'Rolling PR*', 'Rolling recall', 'Positives'], monthly_rows)}

*Monthly PR-AUC is a fixed 10,000-score-bin approximation. Pairs remain seen / held-out; NA means no positives and an undefined metric. Small positive counts make estimates fragile; later-month recall is not stable. Seven held-out nodes form one deterministic split, not node cross-validation.*

Sensor effects sum absolute coefficient × observed training SD, including missing flags. Four extra fits use **training-only** node halves or early/late time halves; agreement compares each with the full current-median fit. This is a rank inspection proxy, not causal importance.

{table(['Training comparison', 'Top-5 Jaccard', 'Spearman'], stability_rows)}

Training-subset top-five overlap ranges from 0.43 to 0.67: partial stability. The largest full-fit scaled associations are GPU-0 core temperature, CPU-0 memory power and DIMM-8 temperature.

{table(['Variant', 'Raw Brier', 'Calibrated Brier', 'ECE, 10 bins', 'Abstain fraction'], calibration_rows)}

Calibration reduces weighted-model probability error on this test slice; drift remains. Current-median onset recall is {lead['seen']['onset_recall_all_eligible']:.3f} / {lead['heldout']['onset_recall_all_eligible']:.3f}. Detected normal→anomaly transitions have a 15-minute lead **by target construction**, not a measured variable hardware-failure warning horizon. Complete curves, coefficients, validation candidates, cohort counts and all four model result records are in [results/study](results/study).

<!-- PAGE -->
## Controlled PySpark/Parquet and streaming comparisons

Same saved current-median model, calibrated policy, corpus, output population and Spark settings throughout; model fingerprints are checked. Spark 3.5.3 / Java 11 / Python 3.8 in Docker; `local[2]`, 2 GB driver, eight SQL shuffle partitions, UTC. AQE is on for batch; Spark disables it inside streaming queries. Docker has 3.99 GB RAM and eight available CPUs. Each timed trial gets a fresh Spark process; jobs run sequentially in **baseline–optimized–optimized–baseline** order. OS filesystem caches were not flushed. Two repetitions per main profile describe these runs, not statistical significance.

**Batch baseline:** 128 unpartitioned, mixed-month Parquet shards; repeated read/score lineage across evaluation actions and score writing. **Optimized:** year/month partition pruning and 29 compacted files, plus `DISK_ONLY` persistence of the narrow score table reused by those actions. Cache construction is timed. A single layout-only trial keeps recomputation as an exploratory ablation. Timers include prepared-data read, fixed-model transform, evaluation and Parquet output; common model loading and UI capture are excluded.

**Streaming baseline:** 64 pre-existing feature-ready Parquet files, one per trigger; **optimized:** eight files, up to eight per trigger. Both score with the fixed model and shuffle into node/day aggregates. `availableNow` drains the bounded input; fresh checkpoints and exact file reconciliation verify completion. Complete-mode snapshots publish immutable Parquet versions, then replace a local latest pointer. No watermark drops rows. File layout, microbatch size and snapshot cadence change together: this is a bounded throughput comparison, with fewer intermediate publications, not live-arrival latency or raw-sensor rolling-feature streaming.

{table(['Trial', 'Input layout', 'Elapsed s', 'Nonempty batches'], sys_rows)}

![Measured system timings](results/study/figures/systems.png)

**Measured median speedup:** batch **{speed['batch']:.2f}×** ({median(batch_b):.2f}→{median(batch_o):.2f}s); bounded streaming **{speed['streaming']:.2f}×** ({median(stream_b):.2f}→{median(stream_o):.2f}s). These are independent comparisons, not model-training or batch-versus-stream speedups. All four batch candidates match the reference's 396,768 keys, labels and decisions, with score error ≤1e-10. Three streaming candidates match final daily counters and rounded-score hashes, with risk-sum error ≤1e-8; every replay consumes 396,768 records and every expected file.

<!-- PAGE -->
## Bottleneck, decisions and scaling

The proposal predicted node/time shuffle and spill. The earlier two-file diagnostic observed a 390.9 s window stage; its 392-channel workload differs from this study and supplies **no speedup denominator**. Current before/after counters below sum completed stages, including model-load/setup work in the process; they are diagnostic context, not query-only byte attribution. Exact plans, application identities, raw counters and logs are linked through [the evidence index](results/study/evidence_index.json).

{table(['Run', 'Stages', 'Tasks', 'Input MB*', 'Shuffle read MB*', 'Spill MB', 'Slowest stage s'], stage_rows)}

![Pipeline and shuffle boundaries](results/study/figures/pipeline.png)

Spark process input-byte counters fall from 499.9 to 45.6 MB and tasks from 133 to 66 in the first pair; the slowest histogram stage falls from 15.26 to 5.84 s. These counters include repeated/cache reads, not unique physical dataset bytes. Partition predicates and disk-backed `InMemoryTableScan` reuse support the scan/recomputation diagnosis; the layout-only trial suggests layout supplies most of this gain. These changes do not remove preparation's node/time sort. Decisions: 16 predeclared channels, saved preprocessing, container-local scratch, and versioned snapshots that retain the last complete report during refresh.

One-time feature preparation: **{quality['elapsed_seconds']:.2f}s**. Common layout read/materialization: **{layouts['common_read_materialization_seconds']:.2f}s**; baseline/partitioned construction: **{layouts['layouts']['baseline']['construction_seconds']:.2f} / {layout_cost:.2f}s**; streaming source sharding: **{layouts['stream_feeds']['baseline']['construction_seconds']:.2f} / {layouts['stream_feeds']['optimized']['construction_seconds']:.2f}s**. Layout verification is additional setup. Partition construction alone amortizes after {amortization} at observed median batch savings, excluding common preparation/model training. Full layout-build elapsed: **{layouts['total_seconds']:.2f}s**. Do not hide these costs in a query-only claim.

At **10×**, first pressure is disk/cache capacity, file/task count and node-window shuffle; compact to useful file sizes, prune columns/months, and repartition by node for feature construction while measuring skew. At **100×**, a cluster/object store and durable sink become necessary; the retained complete-mode historical state and full snapshots grow without bound. A production stream needs event-time retention, an output mode that permits state eviction, and an appropriate transactional/idempotent sink. These are projections; no multi-node scaling was measured.

## Reproduce, demo and limits

`python tools/run_models.py` runs four training/scoring variants; `python tools/run_systems.py` builds layouts, runs controlled trials, checks equality/stability, and scores latest raw rows. The verified demo scored **{demo['latest_rows']} nodes** in **{demo['elapsed_seconds']:.2f}s**, all monitor decisions, without future labels or fitting. `python tools/show_results.py` displays saved results without Docker/training. [README](README.md) gives setup and separate commands. [Slides](presentation/deliverables/M100_Final.pptx) and [brief demo notes](presentation/NOTES.md) accompany this report. Four workflow tests and all full-data equality checks passed.

Limits: two convenience racks / 32 nodes / 16 channels; one held-out split; few anomalies in some months; coarse frozen policy grid; no live-arrival, fault-injection or distributed scaling claim. The raw replay features are prepared beforehand. No end-to-end production dashboard or Kafka broker is needed for this bounded demonstration. Earlier diagnostic details remain in [the historical appendix](results/legacy/diagnostic_writeup.md), explicitly outside the controlled comparison.

Tools: PySpark SQL/windows for preparation; Spark ML for persisted LR/GBT and calibration; Parquet/Snappy for storage; Structured Streaming/checkpoints for replay; Docker for pinned runtime; Chrome CDP for instructions and Spark UI evidence after timing; Python/Matplotlib/ReportLab for result tables, figures and PDF; PptxGenJS for editable slides. AI assisted code, experiments, documentation and presentation drafting; this disclosure does not imply course permission or independent student authorship. No coursework was submitted automatically.

References: [M100 data](https://doi.org/10.5281/zenodo.7541722); [Spark SQL tuning, v3.5.3](https://github.com/apache/spark/blob/v3.5.3/docs/sql-performance-tuning.md); [Structured Streaming, v3.5.3](https://github.com/apache/spark/blob/v3.5.3/docs/structured-streaming-programming-guide.md). Detailed machine-readable results, every trial time and source hashes accompany this writeup.
"""
    (ROOT / "WRITEUP.md").write_text(report, encoding="utf-8")
    pdf(report)
    write(
        RESULT / "presentation_data.json",
        {
            "models": {
                n: {
                    "cohorts": {
                        g: {
                            k: c[k]
                            for k in [
                                "pr_auc",
                                "scored_positives",
                                "eligible_positives",
                            ]
                        }
                        for g, c in m["cohorts"].items()
                    },
                    "months": {
                        g: {
                            month: {"recall_all_eligible": c["recall_all_eligible"]}
                            for month, c in months.items()
                        }
                        for g, months in m["months"].items()
                    },
                }
                for n, m in models.items()
            },
            "training": {
                n: {"fit_seconds": t["fit_seconds"]} for n, t in training.items()
            },
            "speedup": speed,
            "batch_seconds": {"baseline": batch_b, "optimized": batch_o},
            "streaming_seconds": {"baseline": stream_b, "optimized": stream_o},
            "common_cleaning_cohort": common,
            "stability": {"comparisons": stability["comparisons"]},
            "layouts": {
                "layouts": {"partitioned": {"construction_seconds": layout_cost}}
            },
        },
    )
    print(
        f"Built WRITEUP.md, WRITEUP.pdf, four figures and evidence index ({len(index)} successful processes)."
    )


if __name__ == "__main__":
    main()
