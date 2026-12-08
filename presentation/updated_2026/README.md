# Updated presentation

This folder contains the approved 17-slide interactive HTML presentation, a matching static PDF, and the slide-by-slide presenter guide. Download the full folder with its adjacent `assets/` folder before opening `index.html`; the cover image is loaded locally.

## Speaking split

- Sujay: slides 1–11, about 4:50. Covers the dataset, example row, model, and Q1–Q3.
- Yi Hung: slides 12–16, about 5:10. Covers the Spark physical plan, system experiments, setup, demo, and conclusion.
- Both presenters: slide 17 questions, about 2 minutes.

## Demo

The scoring code is in `src/score_model.py`, run through `tools/execute.py`. From the repository root, run:

```text
python tools/execute.py --name presentation_demo_live_dec08 --script score_model.py --evidence outputs/manual/presentation_demo_live_dec08/evidence -- --hold-ui 0 --model /workspace/outputs/final/models/lr_current_median --output /workspace/outputs/manual/presentation_demo_live_dec08/scores --latest
```

It needs Docker Compose, the downloaded local data, the saved model, and port 4040 free. In the latest verified run, Spark scored 32 nodes in about 68 seconds after roughly 20 seconds to load the model; all 32 decisions were `monitor`. Timings vary by machine. If the live run is unavailable, `python tools/show_results.py` displays previously recorded results without running Spark.

The batch and bounded file-source replay measurements compare Spark processing while holding the trained model and policy fixed. Replay reads prepared Parquet features; it is not live telemetry ingestion or a Kafka deployment.

## Data source

[M100 ExaData on Zenodo](https://zenodo.org/records/7541722) · [Borghesi et al., Scientific Data (2023)](https://doi.org/10.1038/s41597-023-02174-3).
