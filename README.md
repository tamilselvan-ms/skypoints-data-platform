# SkyPoints data platform

Assessment implementation for daily member and redemption feeds. See [source contracts](docs/contracts.md), [decisions](docs/decisions.md), and [progress](docs/progress.md).

## Local setup

Use Python 3.12 and a virtual environment.

```sh
python3.12 -m venv .venv
source .venv/bin/activate
python -m pip install -e '.[local,dev]'
pytest -q
```

DuckDB is the assessment execution backend. Keep original inputs outside Git or under the ignored `data/input/` directory.
