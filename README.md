# Job Intelligence

Hourly job discovery and analytics pipeline built with Databricks and GitHub Actions.

[Live Dashboard](https://ritesh7766.github.io/jobs-dashboard/) | [Pipeline Runs](https://github.com/Ritesh7766/jobs-backend/actions)

## Tech Stack

`Python` `PySpark` `SQL` `Databricks` `Delta Lake` `Unity Catalog` `GitHub Actions` `GitHub Pages`

## Pipeline

```mermaid
flowchart LR
    A[Job APIs] --> B[GitHub Actions]
    B --> C[Unity Catalog Volume]
    C --> D[Bronze]
    D --> E[Silver]
    E --> F[Gold]
    F --> G[GitHub Pages Dashboard]
```

## Deployment

```cmd
databricks bundle validate -t personal
databricks bundle deploy -t personal
```

## Tests

```cmd
pip install -r requirements.txt
python -m unittest discover -s tests -v
```

## Schedule

Hourly via GitHub Actions (`10 * * * *`).
