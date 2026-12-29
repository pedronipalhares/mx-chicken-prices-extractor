# Mexico · Chicken prices

Follow Mexican chicken prices by cut. Changes in the mix of products can distort a simple average across quotations.

**Poultry and eggs** · Python 3.11 · [Portfolio index](https://github.com/pedronipalhares/br-slaughter-ibge-extractor/tree/portfolio)

> **Download verified** · The live run produced 4 local file(s) and passed the runner’s output checks. This confirms retrieval at test time. It does not establish that every historical period is complete.

## Data and method

**Source** — `www.economia-sniim.gob.mx`

1. [mx_chicken_prices](extractors/mx_chicken_prices.py) → `MX_CHICKEN_PRICES_BY_CUT_DAILY.csv`, `MX_CHICKEN_PRICES_BY_CUT_MONTHLY.csv`, `MX_CHICKEN_PRICES_DAILY.csv` and additional files.

**Implementation guide** — [`_build_url_whole()`](extractors/mx_chicken_prices.py#L87) · [`_build_url_cuts()`](extractors/mx_chicken_prices.py#L107) · [`_parse_table_whole()`](extractors/mx_chicken_prices.py#L125) · [`_extract_price()`](extractors/mx_chicken_prices.py#L177) · [`_parse_table_cuts()`](extractors/mx_chicken_prices.py#L188) · [`_fetch_page_async()`](extractors/mx_chicken_prices.py#L261)

## Installation

Use an isolated environment. The commands below use macOS or Linux.

```sh
git clone https://github.com/pedronipalhares/mx-chicken-prices-extractor.git
cd mx-chicken-prices-extractor
python3.11 -m venv .venv
source .venv/bin/activate
python -m pip install -r requirements.txt
```

## Access and configuration

The code does not require an API key. Access remains subject to the source provider’s terms and availability.

## Run and verify

```sh
python -m unittest -v
python run.py --check
python run.py
```

The tests load the source modules with outbound connections disabled and check local file writes, empty results, path containment and log redaction. The second command prints the [execution plan](source.json) without downloading data. The final command runs the pipeline.

## Outputs

Look under `datasets/`. The runner checks for populated files and reports how many were written during this run. A prior file can remain available when the source has no update. Check observation dates before using it.

| File or pattern | Fields and units |
| --- | --- |
| `MX_CHICKEN_PRICES_BY_CUT_DAILY.csv` | `date`, `breast`, `leg_thigh`, `offcut`, `giblets`, `whole_chicken`, `Year`, `Month`, `Day` |
| `MX_CHICKEN_PRICES_BY_CUT_MONTHLY.csv` | `Year`, `Month`, `avg_breast`, `avg_leg_thigh`, `avg_offcut`, `avg_giblets`, `avg_whole_chicken` |
| `MX_CHICKEN_PRICES_DAILY.csv` | `date`, `brand`, `presentation`, `origin`, `price`, `Year`, `Month`, `Day` |
| `MX_CHICKEN_PRICES_MONTHLY.csv` | `Year`, `Month`, `brand`, `avg_price` |

## Inspect a result

Run this from the repository root after a successful refresh.

```python
from pathlib import Path

import pandas as pd

files = sorted(Path("datasets").glob("MX_CHICKEN_PRICES_BY_CUT_DAILY.csv"))
if not files:
    raise FileNotFoundError("Check the download summary and available products.")
frame = pd.read_csv(files[0], low_memory=False)
print(files[0].name, frame.shape)
print(frame.columns.tolist())
print(frame.tail(5).to_string(index=False))
```

## Troubleshooting and reproducibility

- **Access error** — Check the provider’s availability and your access rights. For HTTP 429, wait before retrying. Keep certificate verification enabled.
- **Empty or changed output** — Compare the source release with the expected fields above. Review the parser before filling gaps or treating missing values as zero.
- **Revision history** — Archive dated copies outside Git and record the retrieval date and source release. Re-running the same query can revise prior periods.

The repository tracks code and declared reference files. Credentials, local inputs, downloaded data, logs and virtual environments stay out of Git. Review the original provider’s terms before sharing derived data.
