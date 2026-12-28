# Job Intelligence v2 — hourly runner + Databricks

A fresh backend, isolated from the previous project in the Unity Catalog
schema `workspace.job_intelligence_v2`. No Streamlit and no external website
requests inside Databricks.

## Architecture

```text
GitHub Actions (one hourly cron, 10 minutes past each UTC hour)
    ├── public ATS APIs: Greenhouse, Lever, Ashby, Himalayas
    ├── upload immutable JSON.gz via Databricks Files API
    └── invoke Databricks job with exact batch_id and wait
             ├── process_landing: Bronze + incremental Silver + Gold
             └── export_dashboard: public-only JSON snapshot to volume
    ├── download and validate that exact batch's snapshot
    └── commit data/jobs.json to the separate GitHub Pages repository
```

**GitHub Actions is the only scheduler.** No native Databricks cron or file
arrival trigger, because that would compete with the workflow that launches
and waits for the exact batch. The Databricks UI can label API-started runs
"Manually" even though the GitHub workflow is scheduled. The actual hourly
schedule is in GitHub Actions. Databricks notebooks make **zero external API
requests**: the runner collects jobs and uploads files, the offline notebooks
process Delta tables and write the snapshot, and the runner downloads it.

## One-time setup

### 1. Deploy the new Databricks bundle

Extract into a **new** directory, e.g. C:\Ritesh\job-intelligence-v2.
Do not overwrite or delete the previous job/schema.

From CMD in that directory, with the modern Databricks CLI authenticated
to your existing workspace/profile:

```cmd
cd /d C:\Ritesh\job-intelligence-v2
databricks bundle validate -t personal && databricks bundle deploy -t personal
databricks bundle summary -t personal
```

The new job is **job-intelligence-v2-warehouse**, with two dependent tasks.
No production mode, so the old root_path production validation error is
avoided. A bootstrap run automatically creates the new schema and managed
volume if absent, then the hourly workflow uploads the first batch. No
manual run is required. The catalog must exist and the Databricks run
identity must be permitted to create a schema, managed volume, tables and
views. If you use a different catalog/schema, set BUNDLE_VAR_catalog and
BUNDLE_VAR_schema when deploying and set matching GitHub variables.

Use a new Databricks access token (revoke the one pasted into chat). Use
a token for the same user or an authorized identity with CAN MANAGE RUN
on the job plus volume access and read permissions. For CLI OAuth:
`databricks auth login --host https://YOUR-WORKSPACE.cloud.databricks.com`.

### 2. Create the two separate GitHub repositories

- Backend: **job-intelligence-v2** — push the contents of this folder to the
  default branch, including the hidden .github/workflows/hourly.yml file.
  Private is recommended; see quota note below.
- Dashboard: **job-intelligence-dashboard** — push the contents of the
  separate dashboard ZIP to the public repository's main branch.

In the dashboard repo: Settings → Pages → Build and deployment →
Deploy from a branch → main → /(root). The site is
https://YOUR-USERNAME.github.io/job-intelligence-dashboard/.

Create a **fine-grained GitHub personal access token** whose repository
access is limited to the dashboard repository and whose repository Contents
permission is Read and write. This token is used only to push data/jobs.json.
Using a PAT rather than GITHUB_TOKEN permits branch pushes to trigger Pages
deployment. Do not give access to your backend or other repositories.

### 3. Configure backend repo secrets and variables

Settings → Secrets and variables → Actions.

**Repository secrets**:

| Name | Value |
| --- | --- |
| DATABRICKS_HOST | Workspace URL (https://..., no trailing slash recommended) |
| DATABRICKS_TOKEN | Fresh Databricks personal access token |
| DASHBOARD_PUSH_TOKEN | Fine-grained GitHub token for dashboard repo only |

**Repository variable**:

| Name | Value |
| --- | --- |
| DASHBOARD_REPOSITORY | YOUR-USERNAME/job-intelligence-dashboard |

Optional variables: DATABRICKS_JOB_ID (only when exact job name lookup is
ambiguous; use new ID from bundle summary), JOBS_CATALOG (default workspace),
JOBS_SCHEMA (default job_intelligence_v2).

Enable GitHub Actions. Under Actions → Hourly job intelligence, click
Run workflow once to verify credentials, bootstrap, blocked API workaround,
and publication. Check both Databricks tasks succeed and the dashboard repo
gets data/jobs.json. That is the only initial verification. The next
hourly runs happen automatically, even with your PC switched off.

To avoid duplicate workloads, disable any earlier job-intelligence schedule
or external collector you previously enabled. This project does not delete
or modify the old schema or job.

## Reliability, scope and privacy

- The GitHub cron runs hourly (UTC minute 10, corresponding to IST minute
  40). One concurrency group ensures runner uploads do not overlap.
  GitHub may delay or skip scheduled starts, and Free Edition compute
  quotas or expired tokens can cause failures. A private GitHub repository
  may exhaust included Actions minutes at 24 runs/day, depending on actual
  durations; check usage, spending limits and quota. The schedule is best
  effort, not an SLA.
- The collector uses the public company board registry supplied with the
  previous project (36 boards), plus India-filtered Himalayas search. It has
  bounded retries, pagination caps, source-level health and no login scraping.
  The optional paid JSearch source is deliberately removed from v2. Check
  provider API policies and rate limits; failures are logged and isolated.
- Immutable landing batch ID + exact-batch job parameters + committed
  ledger prevent stale data from being silently published. Bronze stores
  scope snapshots, Silver normalizes and incrementally MERGEs listing state;
  rejected records are retained. Two missing complete board observations
  close a direct listing; incomplete, malformed and failed responses never
  close jobs by absence. Search-only entries have a ten-day last-seen TTL.
  Exact normalized URL identity is deduplicated; different URLs can still
  describe the same role.
- Greenhouse updated_at is not publication. Ashby publishedAt is the last
  published date, possibly a republish. Lever and Himalayas publication
  dates are unknown in this version; no invented recency or applicant count.
  Search/discovery time is distinguished from publication. Role and location
  classification are conservative heuristics, not eligibility guarantees.
- The export allowlist includes only public titles, company, location, public
  URLs, matching skills, role/category, source and observation dates. No raw
  descriptions, secrets, application history or personal notes. A ranked cap
  of 5,000 rows is explicit in the UI. A failed warehouse run or invalid
  snapshot never commits a new public file.
- GitHub Pages is a static public page, so application tracking is stored
  locally in the browser. It is not synchronized to the old private
  application table, which remains untouched.
- Bronze files and export snapshots are retained for replay/inspection.
  Storage grows over time; no destructive retention is configured.
- 15 deterministic Python tests verify adapters, normalization, source
  failure, snapshot validation, and mocked job invocation and publication
  gating. A live Databricks run and real GitHub Pages publishing require your
  credentials and repositories and have not been tested in this environment.

## Manual recovery (not part of routine operation)

A failed Actions run leaves the previous dashboard snapshot intact. Inspect
GitHub Actions and the corresponding Databricks run. Rerun the workflow
after correcting the cause; a new batch processes any previous uncommitted
older landing batches first. A damaged landing file is an explicit failure,
not silently ignored. Inspect and quarantine it only after diagnosis.

### Configuration reference

- `config/sources.json`: public boards and Himalayas queries.
- `src/collect.py`: external HTTP adapters, runs only on GitHub.
- `src/warehouse.py`: Delta tables and views, no network calls.
- `src/export.py`: public-only snapshot.
- `src/hourly.py`: sole hourly orchestrator, runs only on GitHub.
- `databricks.yml`: bundle, two dependent serverless notebooks.
- `.github/workflows/hourly.yml`: actual hourly schedule and cross-repo publish.
