// Rebuild: npm ci && node build_deck.cjs (from presentation/source).
// Native charts, text, and diagrams remain editable in PowerPoint.
const fs = require('node:fs');
const path = require('node:path');
const Module = require('node:module');
const root = path.resolve(__dirname, '../..');
const workspaceModules = path.join(root, 'outputs/presentation_build/node_modules');
if (!fs.existsSync(path.join(__dirname, 'node_modules')) && fs.existsSync(workspaceModules)) {
  process.env.NODE_PATH = workspaceModules;
  Module._initPaths();
}
const pptxgen = require('pptxgenjs');
const {autoFontSize, calcTextBox, warnIfSlideHasOverlaps, warnIfSlideElementsOutOfBounds} = require('./lib/pptxgenjs_helpers');
const data = JSON.parse(fs.readFileSync(path.join(root, 'results/study/presentation_data.json'), 'utf8'));
const pptx = new pptxgen();
pptx.layout = 'LAYOUT_WIDE';
pptx.author = 'Sujay Jayakumar and Yi Hung Lim';
pptx.subject = 'M100 node risk: model comparisons and controlled PySpark/Parquet/streaming experiments';
pptx.title = 'M100: Node Risk and System Experiments';
pptx.company = 'Big Data Systems';
pptx.lang = 'en-US';
pptx.theme = {headFontFace: 'Arial', bodyFontFace: 'Arial', lang: 'en-US'};
const C = {ink: '18263B', muted: '526078', blue: '2457A7', teal: '168274', orange: 'CB6B34', light: 'E9EFF7', line: 'D5DDE9'};
const names = ['lr_current_median', 'lr_current_drop', 'lr_rolling_median', 'gbt_current_median'];
const m = name => data.models[name];
const med = values => values.slice().sort((a,b)=>a-b).reduce((_,v,i,a)=>a.length%2?a[Math.floor(a.length/2)]:(a[a.length/2-1]+a[a.length/2])/2,0);
function text(s, value, x, y, w, h, size=18, extra={}) {
  s.addText(value, {...autoFontSize(value, 'Arial', {x,y,w,h,fontSize:size,minFontSize:size-1,maxFontSize:size,mode:'shrink'}),
    x,y,w,h,fontFace:'Arial',color:C.ink,margin:0,breakLine:false,valign:'mid',...extra});
}
function base(number, title, subtitle, notes) {
  const s = pptx.addSlide();
  s.background = {color:'FFFFFF'};
  text(s,title,.55,.35,12.1,.58,29,{bold:true});
  text(s,subtitle,.57,1.06,12.05,.5,14,{color:C.muted});
  s.addShape(pptx.ShapeType.line,{x:.58,y:6.99,w:12.15,h:0,line:{color:C.line,width:1}});
  const f='M100 · Sujay Jayakumar & Yi Hung Lim · 2 Dec 2026 · results/study';
  s.addText(f,{...calcTextBox(10,{text:f,fontFace:'Arial',w:11.5}),x:.6,y:7.12,w:11.5,h:.18,fontSize:10,fontFace:'Arial',color:C.muted,margin:0});
  text(s,String(number),12.25,7.08,.4,.25,10,{align:'right',color:C.muted});
  s.addNotes(notes);
  return s;
}
function bar(s, series, x=.7,y=1.9,w=7.3,h=3.8, extra={}) {
  s.addChart(pptx.ChartType.bar,series,{
    x,y,w,h,barDir:'col',catAxisLabelFontFace:'Arial',catAxisLabelFontSize:12,
    valAxisLabelFontFace:'Arial',valAxisLabelFontSize:11,showLegend:series.length>1,legendPos:'b',legendFontFace:'Arial',legendFontSize:12,
    chartColors:[C.blue,C.teal,C.orange],showTitle:false,showValue:true,dataLabelPosition:'outEnd',dataLabelFormatCode:'0.00',dataLabelColor:C.ink,dataLabelBkgrdColor:'FFFFFF',dataLabelFormatCodeSourceLinked:false,dataLabelFontFace:'Arial',dataLabelFontSize:11,
    valAxisMinVal:0,valGridLine:{color:C.line,width:.5},catAxisLineColor:C.line,valAxisLineColor:C.line,showBorder:false,showCatName:false,showShadow:false,gapSizePct:75,...extra
  });
}
function line(s, series, extra={}) {
  s.addChart(pptx.ChartType.line,series,{x:.65,y:1.95,w:7.55,h:3.95,chartColors:[C.blue,C.teal,C.orange,'9562A4'],
    showLegend:true,legendPos:'b',legendFontFace:'Arial',legendFontSize:11,catAxisLabelFontFace:'Arial',catAxisLabelFontSize:11,valAxisLabelFontFace:'Arial',valAxisLabelFontSize:11,
    valAxisMinVal:0,valAxisMaxVal:1,valGridLine:{color:C.line,width:.5},lineSize:2,showMarker:true,markerSize:5,showValue:false,showBorder:false,displayBlanksAs:'gap',...extra});
}
function right(s,title,body) {
  text(s,title,8.6,2.02,4.05,.65,21,{bold:true,color:C.teal});
  text(s,body,8.6,2.88,4.05,2.65,18,{valign:'top',paraSpaceAfterPt:14,breakLine:false});
}
function takeaway(s,value) {text(s,value,.7,6.06,11.95,.65,18,{bold:true,color:C.blue});}

// 1. Diagram boxes intentionally contain their text; edges do not overlap.
{
  const s=base(1,'M100: Node Risk and System Experiments','Operational status 15 minutes ahead · Python/PySpark · pinned local Docker runtime',
    'Explain operational labels rather than hardware failures. The measured slice is 32 nodes and 16 channels. Training and validation are separate from all prediction commands. System trials use one frozen model.');
  const blocks=[['Prepare','32 nodes · 2 racks\n16 sensor channels'],['Train once','Seen-node training\nValidation calibration'],['Save bundle','Preprocessing + model\nCalibrator + policy'],['Score / replay','Later test / latest rows\nFixed model throughout']];
  blocks.forEach(([title,body],i)=>{
    const x=.72+i*3.12;
    s.addShape(pptx.ShapeType.roundRect,{x,y:2.1,w:2.7,h:1.6,rectRadius:.08,line:{color:C.line,width:1},fill:{color:C.light}});
    text(s,title,x+.17,2.3,2.36,.4,22,{bold:true,color:C.blue});
    text(s,body,x+.17,2.88,2.36,.56,15);
    if(i<3)s.addShape(pptx.ShapeType.chevron,{x:x+2.8,y:2.7,w:.22,h:.35,line:{color:C.teal},fill:{color:C.teal}});
  });
  text(s,'2.41M eligible examples',.75,4.35,5.65,.5,25,{bold:true});
  text(s,'Chronological 70 / 15 / 15 time range; 7 held-out nodes.\n396,768 later test rows; no held-out labels used for fitting.',.75,5.03,11.6,.72,18);
  takeaway(s,'Two questions: what predicts risk, and what makes the data system faster?');
}
{
  const s=base(2,'Cleaning changes who receives a score','Q1 · Frozen test population; median + missing flags versus dropping incomplete rows',
    'Show positive coverage rather than row coverage alone. Compare the two models on exactly matched complete-case rows before interpreting the whole-population PR-AUCs. The drop policy selects no alerts.');
  bar(s,[{name:'Median + flags',labels:['Seen nodes','Held-out nodes'],values:[100,100]},
    {name:'Drop incomplete',labels:['Seen nodes','Held-out nodes'],values:['seen','heldout'].map(g=>100*m(names[1]).cohorts[g].scored_positives/m(names[1]).cohorts[g].eligible_positives)}],.7,1.95,7.35,3.85,{valAxisMaxVal:112,dataLabelFormatCode:'0.0"%"',chartColors:[C.blue,C.orange]});
  const c=data.common_cleaning_cohort;
  right(s,'Matched complete cases',`${c.rows.toLocaleString()} identical test keys\n\nPR-AUC: median ${c.median_pr_auc.toFixed(3)}\nPR-AUC: drop ${c.drop_pr_auc.toFixed(3)}\n\nWhole-population scores have different coverage.`);
  takeaway(s,'High row coverage can still exclude a large share of the anomalies.');
}
{
  const s=base(3,'Rolling history improves ranking, with a cost','Q2 · Same frozen split; current readings versus trailing one-hour mean, range and slope',
    'PR-AUC is ranking quality. Rolling improves both cohorts with substantially higher fit cost. The fixed shallow tree is mixed and its validation-selected threshold yields zero alerts. Do not claim a uniformly stronger model.');
  bar(s,['seen','heldout'].map(g=>({name:g==='seen'?'Seen nodes':'Held-out nodes',labels:['Current LR','Rolling LR','Current GBT'],values:[names[0],names[2],names[3]].map(n=>m(n).cohorts[g].pr_auc)})),.7,1.95,7.4,3.85,{valAxisMaxVal:.68});
  right(s,'Training fit time',`Current LR: ${data.training[names[0]].fit_seconds.toFixed(1)} s\nRolling LR: ${data.training[names[2]].fit_seconds.toFixed(1)} s\nCurrent GBT: ${data.training[names[3]].fit_seconds.toFixed(1)} s\n\nDrop LR and GBT select a no-alert policy under the fixed grid/budget.`);
  takeaway(s,'Report PR-AUC, recall, false-alert rate and coverage together.');
}
{
  const s=base(4,'Performance and feature ranks vary over time','Q3 · 2022 test-month recall (gaps: no positives) · training-only coefficient-stability checks',
    'Do not claim time stability from aggregate PR-AUC. Some months have few positives. Extra coefficient fits use training subsets only; scaled ranks are an association proxy. Fifteen-minute lead is the target horizon.');
  const months=Object.keys(m(names[0]).months.seen).sort();
  line(s,[[names[0],'seen','Current · seen'],[names[0],'heldout','Current · held-out'],[names[2],'seen','Rolling · seen'],[names[2],'heldout','Rolling · held-out']].map(([n,g,name])=>({name,labels:months.map(k=>k.slice(5)),values:months.map(k=>m(n).months[g][k].recall_all_eligible)})));
  const agreements=Object.entries(data.stability.comparisons).map(([k,v])=>`${k.replaceAll('_',' ')}: ${v.top5_jaccard.toFixed(2)}`).join('\n');
  right(s,'Top-5 sensor agreement',agreements+'\n\nJaccard versus the full training fit; one deterministic held-out split.');
  takeaway(s,'Use later-month monitoring; sensor rankings are not causal explanations.');
}
{
  const s=base(5,'PySpark + Parquet: a controlled batch comparison','Fixed model, policy and rows · fresh Spark processes · baseline–optimized–optimized–baseline',
    'Baseline uses a constructed 128-file mixed-month layout and recomputes scores across actions. Optimized uses partition pruning, compaction and DISK_ONLY reuse of narrow scores. Cache construction and output writes are timed. Discuss the one-run layout ablation and setup costs.');
  const ablation=JSON.parse(fs.readFileSync(path.join(root,'results/study/batch_layout_only.json'),'utf8')).elapsed_seconds;
  bar(s,[{name:'Median seconds',labels:['Baseline','Layout only¹','Layout + reuse'],values:[med(data.batch_seconds.baseline),ablation,med(data.batch_seconds.optimized)]}],.7,1.95,7.35,3.9,{dataLabelFormatCode:'0.0" s"',chartColors:[C.blue,C.orange,C.teal]});
  right(s,`${data.speedup.batch.toFixed(2)}× median speedup`,`128 mixed-month files →\n29 year/month files\n\nNarrow score table reused on disk\n\n396,768 matching keys, labels and decisions; score error ≤ 1e-10.`);
  takeaway(s,'Two trials per main profile; layout-only¹ has one exploratory trial.');
}
{
  const s=base(6,'Structured Streaming: fewer batches and snapshots','Bounded feature-ready replay · same fixed model and final per-node/day aggregates',
    'All files exist before the query begins. Baseline processes one of 64 files each trigger; optimized consumes eight larger files in one main microbatch. This changes publication cadence and measures bounded throughput, not live latency. Checkpoints and source reconciliation prove the replay drained.');
  bar(s,[{name:'Median seconds',labels:['64 files / max 1','8 files / max 8'],values:[med(data.streaming_seconds.baseline),med(data.streaming_seconds.optimized)]}],.7,1.95,7.35,3.9,{dataLabelFormatCode:'0.0" s"'});
  right(s,`${data.speedup.streaming.toFixed(2)}× replay throughput`,`396,768 records reconciled\nEvery source file consumed\n\nExact final counters and score hashes; risk-sum error ≤ 1e-8\n\nFewer intermediate publications.`);
  takeaway(s,'Complete-mode state retains history; source features are prepared beforehand.');
}
{
  const s=base(7,'What the measurements support','Tradeoffs, one-time costs and the first limits at larger scale',
    'Keep the old two-file diagnostic out of speedup ratios. One-time preparation and layout construction are separate measured costs. At 10x focus on disk/file/shuffle pressure; at 100x complete-state snapshots need a different retention/output/sink design.');
  text(s,'Measured choices',.75,1.95,5.65,.45,23,{bold:true,color:C.blue});
  text(s,`Preparation: 350.8 s\nPartitioned layout: ${data.layouts.layouts.partitioned.construction_seconds.toFixed(1)} s\nTraining/calibration paid once\n\nLocal[2], 2 GB driver, 8 SQL partitions\nAQE: batch on; streaming off\nOS file caches not flushed\nTwo convenience racks; no cluster claim`,.75,2.65,5.65,2.95,19,{valign:'top'});
  text(s,'Scaling priorities',7.05,1.95,5.45,.45,23,{bold:true,color:C.teal});
  text(s,'10×: useful file sizes, column/month pruning, disk capacity and node-window skew.\n\n100×: distributed storage/compute, bounded event-time state, compatible output mode and durable sink.\n\nVerify with measurements before claiming scale.',7.05,2.65,5.45,2.95,19,{valign:'top'});
  takeaway(s,'Current evidence is a reproducible local study with explicit operating limits.');
}
{
  const s=base(8,'Demo: predictions load a saved model','Show recorded results first; latest-row scoring has no training step',
    'Run the saved-results display. Open model metadata, latest-row demo metrics/log and correctness.json. If prechecked and time permits run score_model --latest in a fresh directory. Show the optimized replay latest pointer and snapshot. AI assisted this work; see AI_USAGE.md.');
  text(s,'python tools/show_results.py',.78,2.03,11.75,.7,27,{fontFace:'Consolas',color:C.blue,bold:true});
  text(s,'1  Inspect saved model metadata and alert policy.\n2  Show latest raw-row predictions and the fixed model fingerprint.\n3  Open correctness.json and the replay’s latest completed snapshot.',.8,3.15,11.65,1.75,22,{paraSpaceAfterPt:15,valign:'top'});
  text(s,'Files: WRITEUP.md / PDF · results/study · presentation/NOTES.md\nData: Borghesi et al., M100, doi:10.5281/zenodo.7541722 (CC BY 4.0)\nAI assisted implementation, experiments and drafting; see AI_USAGE.md.',.8,5.35,11.6,.92,14,{color:C.muted,valign:'top'});
}
for (const slide of pptx._slides) {
  warnIfSlideHasOverlaps(slide,pptx);
  warnIfSlideElementsOutOfBounds(slide,pptx);
}
const destination = path.join(root,'presentation/deliverables/M100_Final.pptx');
fs.mkdirSync(path.dirname(destination),{recursive:true});
pptx.writeFile({fileName:destination});
