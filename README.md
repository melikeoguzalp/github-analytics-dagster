 # GitHub Stats - Dagster Data Pipeline

A [Dagster](https://dagster.io/) data pipeline that collects, cleans, analyzes GitHub repository statistics, and exports the results as a CSV report.

It demonstrates core Dagster concepts in practice: software-defined assets, configurable resources, asset checks, jobs, schedules, and unit testing.

---

## What it does

The pipeline fetches statistics for GitHub repositories (stars, forks, commits, open issues), cleans the data, computes a popularity score for each repository, and writes the results to a CSV report.

```
raw_repos  ──►  cleaned_repos  ──►  repo_metrics  ──►  save_report
 (data ingested)  (cleaning)         (metric calculation)   (report output)
```

| Asset | Group | What it does |
|---|---|---|
| `raw_repos` | ingestion | Produces mock GitHub data for 10 repositories (stars, forks, commits, issues, language). Uses a seed for reproducibility. |
| `cleaned_repos` | transformation | Drops null rows, filters out repos with 0 stars or 0 commits, and lowercases repository names. |
| `repo_metrics` | transformation | Calculates `fork_ratio`, `issue_per_commit`, and a weighted `popularity_score`. Sorts by score. |
| `save_report` | reporting | Writes the resulting DataFrame to `github_report.csv`. |

### Popularity Score Formula

```
popularity_score = stars x 0.5 + forks x 0.3 + commits x 0.2
```

---

## Setup from scratch

### 1. Create and enter a directory

```bash
mkdir github-dagster && cd github-dagster
```

### 2. Create and activate a virtual environment

```bash
python -m venv venv
source venv/bin/activate  # Windows: venv\Scripts\activate
```

### 3. Install required packages

```bash
pip install dagster dagster-webserver pandas
```

### 4. Scaffold a Dagster project

```bash
dagster project scaffold --name github_stats
cd github_stats
```

### 5. Install the project in editable mode

```bash
pip install -e ".[dev]"
```

### 6. Start Dagster

```bash
dagster dev
```

Open the browser at [http://localhost:3000](http://localhost:3000).

---

## Project structure

```
github_stats/
├── pyproject.toml                  # Dependencies and Dagster config
├── github_report.csv               # Pipeline output (from last run)
├── github_stats/
│   ├── __init__.py                 # Package indicator
│   ├── assets.py                   # 4 software-defined assets
│   ├── checks.py                   # 6 asset checks (data quality validations)
│   ├── resources.py                # GitHubConfig configurable resource
│   └── definitions.py              # Definitions: assets + job + schedule + checks
└── github_stats_tests/
    └── test_assets.py              # 16 pytest unit tests
```

---

## Dagster concepts used

### Software-Defined Assets

Each transformation step is defined as a Dagster asset. Every asset includes group name, description, and rich metadata visible in the Dagster UI (row counts, preview tables, scores, etc.).

### Configurable Resource

`GitHubConfig` (in `resources.py`) controls pipeline behavior via configuration:

```python
class GitHubConfig(ConfigurableResource):
    use_mock: bool = True   # Set to False to switch to the real API
    mock_seed: int = 42     # Seed for reproducible mock data
    repo_count: int = 10    # Number of repos to process
    github_token: str = ""  # GitHub PAT for real API
```

### Asset Checks

Six automated data quality checks run after materializations:

| Check | Asset | Verifies |
|---|---|---|
| `raw_repos_has_required_columns` | `raw_repos` | Expected 6 columns exist |
| `raw_repos_not_empty` | `raw_repos` | At least one row exists |
| `cleaned_repos_no_nulls` | `cleaned_repos` | No null cells after cleaning |
| `cleaned_repos_positive_values` | `cleaned_repos` | All stars > 0 and commits > 0 |
| `repo_metrics_positive_scores` | `repo_metrics` | No negative popularity scores |
| `repo_metrics_sorted_descending` | `repo_metrics` | Output is correctly sorted |

### Job and Schedule

```python
# Job that materializes all assets
daily_job = define_asset_job(name="daily_github_stats", selection="*")

# Schedule that triggers every day at 09:00
daily_schedule = ScheduleDefinition(
    name="daily_github_schedule",
    job=daily_job,
    cron_schedule="0 9 * * *",
)
```

---

## Usage

### Via the Dagster UI

After running `dagster dev` you can:

- Materialize individual assets or the entire pipeline
- Inspect asset metadata (row counts, previews, scores)
- View asset check results
- Enable or disable the daily schedule

### Via CLI

```bash
dagster job execute -m github_stats.definitions -j daily_github_stats
```

### Run tests

```bash
pytest github_stats_tests -v
```

---

## Output

After a successful run, `github_report.csv` looks like:

| repo_name | stars | forks | commits | open_issues | language | fork_ratio | issue_per_commit | popularity_score |
|---|---|---|---|---|---|---|---|---|
| pytorch | 94850 | 18432 | 2105 | 312 | Python | 0.194 | 0.148 | 53509.0 |
| pandas | 92506 | 17401 | 1983 | 287 | Python | 0.188 | 0.145 | 51004.8 |
| django | 89696 | 15234 | 4123 | 198 | TypeScript | 0.170 | 0.048 | 50391.4 |
| react | 84810 | 3214 | 1765 | 445 | JavaScript | 0.038 | 0.252 | 43580.2 |
| numpy | 78236 | 8795 | 3842 | 105 | Python | 0.112 | 0.027 | 41903.1 |
| ... | ... | ... | ... | ... | ... | ... | ... | ... |

---

## Switching to the real GitHub API

`GitHubConfig` is designed for an easy transition:

1. Add `PyGithub` to `pyproject.toml` dependencies
2. In `assets.py` check `github_config.use_mock` — when `False`, fetch real data using `Github(github_config.github_token)`
3. Set `use_mock=False` via Dagster Definitions or environment configuration

---

## Dependencies

| Package | Purpose |
|---|---|
| `dagster` | Data pipeline orchestration |
| `dagster-cloud` | Dagster+ cloud deployment support |
| `pandas` | DataFrame operations |
| `dagster-webserver` *(dev)* | Dagster UI (local development) |
| `pytest` *(dev)* | Unit testing |

Requires Python `>=3.10,<3.15`.
