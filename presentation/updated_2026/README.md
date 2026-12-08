# Updated presentation for December 8

This folder contains the updated 17-slide interactive HTML deck, a static PDF copy, and the slide-by-slide presenter guide. Download the folder with the adjacent `assets/` folder before opening `index.html` locally; the cover image is loaded from that path.

## Speaking split

- Sujay: slides 1–11, about 4:50. Covers the dataset, sample record, model, and Q1–Q3.
- Yi Hung: slides 12–16, about 5:10. Starts with the Spark physical plan and continues through system experiments, setup, demo, and conclusion.
- Both: slide 17 questions, about 2 minutes.

## Demo

The scoring code already exists in `src/score_model.py` and `tools/execute.py`. From the repository root, the live latest-score demo can be run with:

```text
python tools/execute.py --name presentation_demo_1208 --script score_model.py --evidence outputs/manual/presentation_demo_1208/evidence -- --hold-ui 0 --model /workspace/outputs/final/models/lr_current_median --output /workspace/outputs/manual/presentation_demo_1208/scores --latest
```

It requires Docker Compose, the local downloaded data, and the saved model, and usually takes about one minute. Test it before presenting. The verified run scored 32 nodes in 43.04 seconds and produced 32 monitor decisions. If the live run is not ready, use the recorded output and the PDF deck.

The batch and bounded replay results are separate Spark system comparisons with the trained model and policy held fixed. Replay consumes prepared Parquet features; it is not live telemetry ingestion or a Kafka deployment.

