# Job Intelligence

Hourly job discovery and analytics pipeline using Databricks and GitHub Actions.

[Live Dashboard](https://ritesh7766.github.io/jobs-dashboard/) | [Pipeline Runs](https://github.com/Ritesh7766/jobs-backend/actions)

**Stack:** Python, PySpark, SQL, Databricks, Delta Lake, Unity Catalog, GitHub Actions, GitHub Pages

## Deployment

```bash
databricks bundle validate -t personal
databricks bundle deploy -t personal
```

## Tests

```bash
pip install -r requirements.txt
python -m unittest discover -s tests -v
```

## Schedule

Hourly via GitHub Actions (`10 * * * *`).
