#!/usr/bin/env python3
"""Build report-ready, reproducible figures from the verified optimized Parquet sinks."""
import csv
import html
import json
import math
from pathlib import Path

from pyspark.sql import SparkSession, functions as F

ROOT = Path("/workspace")
INPUT = ROOT / "evidence" / "spark_study" / "optimized"
OUT = ROOT / "evidence" / "phase4_figures"


def write_csv(path, rows, fields):
    with path.open("w", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(f, fieldnames=fields)
        writer.writeheader()
        writer.writerows(rows)


def esc(v):
    return html.escape(str(v), quote=True)


def svg_header(title, desc, width=1000, height=580):
    return [
        f'<svg xmlns="http://www.w3.org/2000/svg" width="{width}" height="{height}" viewBox="0 0 {width} {height}">',
        '<rect width="100%" height="100%" fill="white"/>',
        f'<title>{esc(title)}</title><desc>{esc(desc)}</desc>',
        '<style>text{font-family:Arial,Helvetica,sans-serif;fill:#171717}.title{font-size:24px;font-weight:700}.subtitle{font-size:14px;fill:#444}.axis{stroke:#333;stroke-width:1.3}.grid{stroke:#ddd;stroke-width:1}.tick{font-size:12px;fill:#444}.label{font-size:14px;font-weight:600}.legend{font-size:13px}</style>',
    ]


def line_chart(path, title, subtitle, xlabels, series, ytitle, yformat, zero_floor=True):
    w, h = 1000, 580
    left, right, top, bottom = 88, 38, 100, 92
    plot_w, plot_h = w-left-right, h-top-bottom
    vals = [v for s in series for v in s["values"] if v is not None and math.isfinite(v)]
    lo = 0.0 if zero_floor else min(vals)
    hi = max(vals)
    if hi <= lo:
        hi = lo + 1.0
    pad = 0 if zero_floor else (hi-lo)*0.08
    hi += pad
    tick_step = (hi-lo)/5
    y = lambda v: top + plot_h - (v-lo)/(hi-lo)*plot_h
    x = lambda i: left if len(xlabels)==1 else left + i*plot_w/(len(xlabels)-1)
    parts = svg_header(title, subtitle, w, h)
    parts += [f'<text x="{left}" y="38" class="title">{esc(title)}</text>',
              f'<text x="{left}" y="64" class="subtitle">{esc(subtitle)}</text>']
    for i in range(6):
        value = lo + i*tick_step
        yy = y(value)
        parts.append(f'<line x1="{left}" y1="{yy:.1f}" x2="{w-right}" y2="{yy:.1f}" class="grid"/>')
        parts.append(f'<text x="{left-12}" y="{yy+4:.1f}" text-anchor="end" class="tick">{esc(yformat.format(value))}</text>')
    parts += [f'<line x1="{left}" y1="{top}" x2="{left}" y2="{top+plot_h}" class="axis"/>',
              f'<line x1="{left}" y1="{top+plot_h}" x2="{w-right}" y2="{top+plot_h}" class="axis"/>',
              f'<text transform="translate(24 {top+plot_h/2}) rotate(-90)" text-anchor="middle" class="label">{esc(ytitle)}</text>']
    step = max(1, math.ceil(len(xlabels)/14))
    for i, label in enumerate(xlabels):
        if i % step == 0 or i == len(xlabels)-1:
            parts.append(f'<text x="{x(i):.1f}" y="{top+plot_h+25}" text-anchor="middle" class="tick">{esc(label)}</text>')
    colors = ["#111111", "#747474", "#aaa"]
    dashes = ["", "7 5", "2 4"]
    for si, s in enumerate(series):
        points = [(x(i), y(v)) for i, v in enumerate(s["values"]) if v is not None]
        color, dash = colors[si % len(colors)], dashes[si % len(dashes)]
        coords = " ".join(f"{px:.1f},{py:.1f}" for px,py in points)
        dash_attr = f' stroke-dasharray="{dash}"' if dash else ""
        parts.append(f'<polyline points="{coords}" fill="none" stroke="{color}" stroke-width="2.6"{dash_attr}/>')
        for px,py in points:
            parts.append(f'<circle cx="{px:.1f}" cy="{py:.1f}" r="2.6" fill="{color}"/>')
        lx = left + 18 + si*245
        parts.append(f'<line x1="{lx}" y1="82" x2="{lx+35}" y2="82" stroke="{color}" stroke-width="3"{dash_attr}/>')
        parts.append(f'<text x="{lx+43}" y="87" class="legend">{esc(s["name"])}</text>')
    parts.append('</svg>')
    path.write_text("\n".join(parts), encoding="utf-8")


def scatter_chart(path, title, subtitle, rows):
    w,h=1000,580
    left,right,top,bottom=90,40,100,92
    pw,ph=w-left-right,h-top-bottom
    xs=[r["ambient_missing_pct"] for r in rows]
    ys=[r["critical_per_1000"] for r in rows]
    xmax=max(xs) if xs else 1
    xmax=max(1.0, math.ceil(xmax/5)*5)
    ymax=max(ys) if ys else 1
    ytop=math.log10(ymax+1)
    x=lambda v:left+v/xmax*pw
    y=lambda v:top+ph-(math.log10(v+1)/ytop)*ph
    parts=svg_header(title,subtitle,w,h)
    parts += [f'<text x="{left}" y="38" class="title">{esc(title)}</text>',
              f'<text x="{left}" y="64" class="subtitle">{esc(subtitle)}</text>']
    for i in range(6):
        xv=xmax*i/5
        parts.append(f'<line x1="{x(xv):.1f}" y1="{top}" x2="{x(xv):.1f}" y2="{top+ph}" class="grid"/>')
        parts.append(f'<text x="{x(xv):.1f}" y="{top+ph+24}" text-anchor="middle" class="tick">{xv:.0f}</text>')
    yticks=[0,1,10,100]
    if ymax>100:
        yticks.append(math.ceil(ymax/100)*100)
    for yv in yticks:
        if yv>ymax*1.001: continue
        parts.append(f'<line x1="{left}" y1="{y(yv):.1f}" x2="{left+pw}" y2="{y(yv):.1f}" class="grid"/>')
        parts.append(f'<text x="{left-12}" y="{y(yv)+4:.1f}" text-anchor="end" class="tick">{yv:g}</text>')
    parts += [f'<line x1="{left}" y1="{top}" x2="{left}" y2="{top+ph}" class="axis"/>',
              f'<line x1="{left}" y1="{top+ph}" x2="{left+pw}" y2="{top+ph}" class="axis"/>',
              f'<text x="{left+pw/2}" y="{h-23}" text-anchor="middle" class="label">Ambient readings missing (%)</text>',
              f'<text transform="translate(25 {top+ph/2}) rotate(-90)" text-anchor="middle" class="label">Critical Nagios intervals per 1,000 records (log scale)</text>']
    for r in rows:
        xx,yy=x(r["ambient_missing_pct"]),y(r["critical_per_1000"])
        parts.append(f'<circle cx="{xx:.1f}" cy="{yy:.1f}" r="4" fill="#292929" fill-opacity="0.55"><title>Rack {esc(r["rack"])}, node {esc(r["node_id"])}; rows={r["rows"]}; ambient missing={r["ambient_missing_pct"]:.3f}%; critical/1000={r["critical_per_1000"]:.3f}</title></circle>')
    parts.append('</svg>')
    path.write_text("\n".join(parts),encoding="utf-8")


def architecture_svg(path):
    w,h=1320,900
    p=svg_header("Implemented pipeline and shuffle boundaries",
                 "Batch pipeline showing separate analytics and model branches, Parquet sinks, and optimized shuffle/join operations.",w,h)
    p += ['<defs><marker id="arrow" markerWidth="10" markerHeight="10" refX="8" refY="3" orient="auto"><path d="M0,0 L0,6 L9,3 z" fill="#333"/></marker></defs>',
          '<text x="36" y="42" class="title">Implemented M100 batch pipeline (Spark 3.5.3, local[*])</text>',
          '<text x="36" y="68" class="subtitle">226 Parquet node files / 6.49 GB for Q1–Q3; model results use a 15-file prototype subset.</text>']
    def box(x,y,bw,bh,title,body,fill="#f5f5f5"):
        p.append(f'<rect x="{x}" y="{y}" width="{bw}" height="{bh}" rx="8" fill="{fill}" stroke="#222" stroke-width="1.5"/>')
        p.append(f'<text x="{x+bw/2}" y="{y+27}" text-anchor="middle" font-size="16" font-weight="700">{esc(title)}</text>')
        for j,line in enumerate(body):
            p.append(f'<text x="{x+12}" y="{y+53+j*19}" font-size="13">{esc(line)}</text>')
    def arrow(x1,y1,x2,y2,label=None):
        p.append(f'<line x1="{x1}" y1="{y1}" x2="{x2}" y2="{y2}" stroke="#333" stroke-width="1.8" marker-end="url(#arrow)"/>')
        if label: p.append(f'<text x="{(x1+x2)/2}" y="{(y1+y2)/2-6}" text-anchor="middle" font-size="12" fill="#333">{esc(label)}</text>')
    box(36,320,230,140,"Raw M100 source",["Per-node Parquet; 15-minute records","timestamp, value, sensor summaries"],"#eeeeee")
    box(340,105,260,145,"Q1: monthly quality",["Filter valid timestamps","Group rack + month","Exchange → final aggregate"],"#fafafa")
    box(340,325,260,145,"Q2: hourly ambient",["Filter timestamp + ambient_avg","Group rack + node + hour","64-way Exchange → aggregate"],"#fafafa")
    box(690,325,270,155,"Q3: profile join",["Q2 hourly output + node profile","64-way aggregates/exchanges","BroadcastExchange → BroadcastHashJoin"],"#fafafa")
    box(690,530,270,130,"Node profile",["Raw scan; valid timestamps","Group rack + node","Status + missingness metrics"],"#fafafa")
    box(1030,115,250,100,"Q1 Parquet sink",["434 rows; 1 compacted file"],"#eeeeee")
    box(1030,345,250,100,"Q2 Parquet sink",["4.40M rows; 4 compacted files"],"#eeeeee")
    box(1030,535,250,100,"Q3 Parquet sink",["4.40M rows; 4 compacted files"],"#eeeeee")
    box(340,700,300,145,"Model branch (separate)",["Raw telemetry → 416 numeric features","Chronological split + median imputation","Weighted logistic regression"],"#fafafa")
    box(760,700,300,145,"Model outputs",["risk_score + alert/monitor","Scores partitioned by year/month","Top coefficient CSV"],"#eeeeee")
    arrow(266,345,340,175,"raw scan")
    arrow(266,385,340,385,"raw scan")
    arrow(600,175,1030,165,"coalesce(1) + Parquet")
    arrow(600,385,690,400,"hourly rollup")
    arrow(825,530,825,480,"profile")
    arrow(960,400,1030,585,"coalesce(4) + Parquet")
    p.append('<path d="M600 350 L625 350 L625 285 L1015 285 L1015 395 L1030 395" fill="none" stroke="#333" stroke-width="1.8" marker-end="url(#arrow)"/>')
    p.append('<text x="820" y="279" text-anchor="middle" font-size="12">coalesce(4) + Parquet</text>')
    p.append('<path d="M150 460 L150 590 L690 590" fill="none" stroke="#333" stroke-width="1.8" marker-end="url(#arrow)"/>')
    p.append('<text x="420" y="584" text-anchor="middle" font-size="12">raw scan</text>')
    arrow(235,460,340,770,"raw scan")
    arrow(640,770,760,770,"scores + model")
    p += ['<text x="690" y="680" font-size="13" fill="#444">The Q1–Q3 branch does not feed the model branch.</text>',
          '<text x="36" y="880" font-size="13" fill="#444">Storage: immutable raw Parquet; compact query sinks (Q1=1, Q2/Q3=4 files); model scores partitioned by year/month. Compaction preserves rows.</text>',
          '</svg>']
    path.write_text("\n".join(p),encoding="utf-8")

def main():
    OUT.mkdir(parents=True, exist_ok=True)
    spark=(SparkSession.builder.appName("m100-phase4-figure-data")
           .master("local[*]").config("spark.sql.shuffle.partitions","64").getOrCreate())
    spark.sparkContext.setLogLevel("ERROR")
    try:
        q1=spark.read.parquet(str(INPUT/"Q1_monthly_quality"))
        q2=spark.read.parquet(str(INPUT/"Q2_node_hour_ambient"))
        q3=spark.read.parquet(str(INPUT/"Q3_hourly_with_node_profile"))

        months=(q1.withColumn("month_key",F.date_format("month","yyyy-MM"))
                .groupBy("month_key")
                .agg(F.sum("rows").alias("rows"),
                     F.sum("missing_status").alias("missing_status"),
                     F.sum("unknown_status").alias("unknown_status"),
                     F.sum(F.col("ambient_missing_rate")*F.col("rows")).alias("ambient_missing_weighted"))
                .orderBy("month_key").collect())
        monthly=[]
        for r in months:
            n=int(r["rows"])
            monthly.append({"month":r["month_key"],"rows":n,
              "missing_status_pct":100*int(r["missing_status"])/n,
              "unknown_status_pct":100*int(r["unknown_status"])/n,
              "ambient_missing_pct":100*float(r["ambient_missing_weighted"])/n})
        write_csv(OUT/"q1_monthly_quality_figure_data.csv",monthly,
                  ["month","rows","missing_status_pct","unknown_status_pct","ambient_missing_pct"])

        hourly=(q2.withColumn("hour_of_day",F.hour("hour"))
                .groupBy("hour_of_day")
                .agg(F.avg("ambient_avg_hour").alias("mean_node_hour_avg"),
                     F.avg("ambient_peak_hour").alias("mean_node_hour_peak"),
                     F.sum("intervals").alias("source_intervals"),
                     F.count("*").alias("node_hour_groups"))
                .orderBy("hour_of_day").collect())
        hourly_rows=[{"hour":int(r["hour_of_day"]),
          "mean_node_hour_avg":float(r["mean_node_hour_avg"]),
          "mean_node_hour_peak":float(r["mean_node_hour_peak"]),
          "source_intervals":int(r["source_intervals"]),
          "node_hour_groups":int(r["node_hour_groups"])} for r in hourly]
        write_csv(OUT/"q2_hour_of_day_figure_data.csv",hourly_rows,
                  ["hour","mean_node_hour_avg","mean_node_hour_peak","source_intervals","node_hour_groups"])

        profiles=(q3.select("rack","node_id","rows","critical_intervals","unknown_intervals","missing_status","ambient_missing_rate")
                  .dropDuplicates(["rack","node_id"])
                  .withColumn("ambient_missing_pct",100*F.col("ambient_missing_rate"))
                  .withColumn("critical_per_1000",1000*F.col("critical_intervals")/F.col("rows"))
                  .withColumn("missing_status_pct",100*F.col("missing_status")/F.col("rows"))
                  .orderBy("rack","node_id").collect())
        profile_rows=[{"rack":str(r["rack"]),"node_id":str(r["node_id"]),"rows":int(r["rows"]),
          "critical_intervals":int(r["critical_intervals"]),"unknown_intervals":int(r["unknown_intervals"]),
          "missing_status":int(r["missing_status"]),"ambient_missing_pct":float(r["ambient_missing_pct"]),
          "critical_per_1000":float(r["critical_per_1000"]),"missing_status_pct":float(r["missing_status_pct"])}
          for r in profiles]
        write_csv(OUT/"q3_node_profiles_figure_data.csv",profile_rows,
                  ["rack","node_id","rows","critical_intervals","unknown_intervals","missing_status","ambient_missing_pct","critical_per_1000","missing_status_pct"])
        eligible=[r for r in profile_rows if r["rows"]>=1000]
        if len(eligible)>1:
            mx=sum(r["ambient_missing_pct"] for r in eligible)/len(eligible)
            my=sum(r["critical_per_1000"] for r in eligible)/len(eligible)
            cov=sum((r["ambient_missing_pct"]-mx)*(r["critical_per_1000"]-my) for r in eligible)
            den=math.sqrt(sum((r["ambient_missing_pct"]-mx)**2 for r in eligible)*sum((r["critical_per_1000"]-my)**2 for r in eligible))
            corr=cov/den if den else None
        else: corr=None

        line_chart(OUT/"q1_monthly_data_quality.svg","Q1 — Monthly data completeness",
                   "226-node study subset; rates are weighted by records across rack-month groups.",
                   [r["month"] for r in monthly],
                   [{"name":"Nagios status missing","values":[r["missing_status_pct"] for r in monthly]},
                    {"name":"Ambient average missing","values":[r["ambient_missing_pct"] for r in monthly]}],
                   "Records missing (%)","{:.1f}%")
        line_chart(OUT/"q2_hourly_ambient_profile.svg","Q2 — Ambient readings by hour of day",
                   "Unweighted mean across node-hour groups; the peak series averages each group's maximum.",
                   [f'{r["hour"]:02d}:00' for r in hourly_rows],
                   [{"name":"Mean hourly average","values":[r["mean_node_hour_avg"] for r in hourly_rows]},
                    {"name":"Mean hourly peak","values":[r["mean_node_hour_peak"] for r in hourly_rows]}],
                   "Ambient value (dataset units)","{:.1f}",zero_floor=False)
        scatter_chart(OUT/"q3_node_coverage_vs_critical_rate.svg",
                   "Q3 — Node data coverage and critical-status rate",
                   f'{len(eligible)} nodes (>=1,000 records); four one-record nodes omitted; Pearson r={corr:.3f}; log y-axis.',
                   eligible)
        architecture_svg(OUT/"implemented_pipeline_architecture.svg")

        summary={
          "source_study":{"parquet_files":226,"input_bytes":6489956602,"rows":19014739},
          "Q1":{"output_rows":434,"months":len(monthly),
                "total_rows":sum(r["rows"] for r in monthly),
                "overall_missing_status_pct":100*sum(r["rows"]*r["missing_status_pct"]/100 for r in monthly)/sum(r["rows"] for r in monthly),
                "overall_ambient_missing_pct":100*sum(r["rows"]*r["ambient_missing_pct"]/100 for r in monthly)/sum(r["rows"] for r in monthly),
                "highest_missing_status_month":max(monthly,key=lambda r:r["missing_status_pct"]),
                "lowest_missing_status_month":min(monthly,key=lambda r:r["missing_status_pct"])},
          "Q2":{"output_rows":4399902,"hours_of_day":len(hourly_rows),
                "lowest_mean_node_hour_avg":min(hourly_rows,key=lambda r:r["mean_node_hour_avg"]),
                "highest_mean_node_hour_avg":max(hourly_rows,key=lambda r:r["mean_node_hour_avg"])},
          "Q3":{"output_rows":4399902,"unique_nodes":len(profile_rows),
                "nodes_in_rate_comparison":len(eligible),"pearson_r_ambient_missing_vs_critical_rate":corr,
                "highest_critical_rate_node":max(eligible,key=lambda r:r["critical_per_1000"]),
                "highest_ambient_missing_node":max(eligible,key=lambda r:r["ambient_missing_pct"])},
          "method_notes":["Q1 rates recomputed from grouped counts, weighted by record count.",
             "Q2 plotted values are unweighted means across node-hour groups; they are descriptive, not global interval-weighted sensor means.",
             "Q3 rates use unique per-node profiles from Q3; nodes with fewer than 1,000 records are excluded from the scatter, but retained in the CSV.",
             "Figures use saved optimized Parquet sinks. No new transformation was added to the measured Q1-Q3 pipeline."]
        }
        (OUT/"report_values.json").write_text(json.dumps(summary,indent=2),encoding="utf-8")
        print(json.dumps(summary,indent=2))
        print(f"FIGURES_AND_VALUES={OUT}")
    finally:
        spark.stop()


if __name__=="__main__": main()
