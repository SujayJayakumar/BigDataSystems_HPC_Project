# Dataset storage

`source_manifest.json` records the public M100 archives and official MD5 checksums. Download only racks 17 and 37 for the measured study; the manifest still lists the full source.

`raw/tarballs/` and `raw/parquet/` hold downloads and per-node inputs. `processed/study/` holds the frozen split manifest, quality counts, causal feature table and equivalent benchmark layouts. These large generated directories are ignored by Git. Published manifest/quality snapshots are in `results/study/`.

Source: [Borghesi et al., M100](https://doi.org/10.5281/zenodo.7541722), CC BY 4.0.
