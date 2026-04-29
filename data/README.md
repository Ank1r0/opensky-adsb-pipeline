# data/

This folder stores the full dataset files. They are not tracked by Git due to their size.

Running `python main.py` (Step 1) will automatically:

1. Download `20170109_16_anonymized.avro.bz2` (~3.7 GB) from the OpenSky S3 bucket
2. Extract it to `20170109_16_anonymized.avro` (~21 GB)

No manual action is required — the pipeline handles acquisition and extraction.
