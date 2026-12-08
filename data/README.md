# data/

This folder holds the raw operational ticket dataset. **The raw CSV is never
modified by the pipeline** — Bronze keeps an immutable, append-merged copy
in Delta.

## Getting the dataset

Two supported options:

### Option A — copy from the source volume (on Databricks)

`scripts/fetch_raw_data.py` runs on a Databricks cluster and copies the file
from the Unity Catalog volume to `data/raw_tickets.csv` in this repo:

```
# in a Databricks workspace with the repo synced:
python scripts/fetch_raw_data.py --source /Volumes/hyrloop_prod/hyrloop_raw/hyperloop_raw/Raw\ Ticket_DE.csv --dest data/raw_tickets.csv
```

### Option B — generate a synthetic dataset (fully local, no Databricks needed)

`scripts/generate_synthetic_data.py` produces a ~10k-row CSV that reproduces
the same messiness as the real dataset (mixed timestamp formats including
ePOCH seconds, `$`-prefixed and negative costs, `N/A`/`TBD` cost sentinels,
placeholder ticket ids, casing variants, `NULL`/`???` strings, duplicate
business keys) so the local Docker run is fully reproducible:

```
python scripts/generate_synthetic_data.py --rows 10000 --out data/raw_tickets.csv
```

## Layout

```
data/
  raw_tickets.csv          # raw input (never modified)
  processed/               # Delta bronze/silver/gold + audit tables (gitignored)
```
