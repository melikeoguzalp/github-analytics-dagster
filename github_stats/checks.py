import pandas as pd
from dagster import AssetCheckResult, MetadataValue, asset_check

from .assets import cleaned_repos, raw_repos, repo_metrics

REQUIRED_RAW_COLS = {"repo_name", "stars", "forks", "commits", "open_issues", "language"}


@asset_check(
    asset=raw_repos,
    description="Verifies that all expected columns are present in the raw data.",
)
def raw_repos_has_required_columns(raw_repos: pd.DataFrame) -> AssetCheckResult:
    missing = REQUIRED_RAW_COLS - set(raw_repos.columns)
    return AssetCheckResult(
        passed=len(missing) == 0,
        metadata={
            "missing_columns": MetadataValue.text(str(missing) if missing else "none"),
            "actual_columns": MetadataValue.text(", ".join(raw_repos.columns)),
        },
    )


@asset_check(
    asset=raw_repos,
    description="Verifies that raw data contains at least one row.",
)
def raw_repos_not_empty(raw_repos: pd.DataFrame) -> AssetCheckResult:
    row_count = len(raw_repos)
    return AssetCheckResult(
        passed=row_count > 0,
        metadata={"row_count": MetadataValue.int(row_count)},
    )


@asset_check(
    asset=cleaned_repos,
    description="Verifies that cleaned data has no null values in any column.",
)
def cleaned_repos_no_nulls(cleaned_repos: pd.DataFrame) -> AssetCheckResult:
    null_count = int(cleaned_repos.isnull().sum().sum())
    return AssetCheckResult(
        passed=null_count == 0,
        metadata={"total_null_cells": MetadataValue.int(null_count)},
    )


@asset_check(
    asset=cleaned_repos,
    description="Verifies that all repos have positive star and commit counts after cleaning.",
)
def cleaned_repos_positive_values(cleaned_repos: pd.DataFrame) -> AssetCheckResult:
    bad_stars = int((cleaned_repos["stars"] <= 0).sum())
    bad_commits = int((cleaned_repos["commits"] <= 0).sum())
    return AssetCheckResult(
        passed=bad_stars == 0 and bad_commits == 0,
        metadata={
            "repos_with_zero_stars": MetadataValue.int(bad_stars),
            "repos_with_zero_commits": MetadataValue.int(bad_commits),
        },
    )


@asset_check(
    asset=repo_metrics,
    description="Verifies that all popularity scores are non-negative.",
)
def repo_metrics_positive_scores(repo_metrics: pd.DataFrame) -> AssetCheckResult:
    negative_count = int((repo_metrics["popularity_score"] < 0).sum())
    return AssetCheckResult(
        passed=negative_count == 0,
        metadata={"negative_score_count": MetadataValue.int(negative_count)},
    )


@asset_check(
    asset=repo_metrics,
    description="Verifies that the output is sorted by popularity_score in descending order.",
)
def repo_metrics_sorted_descending(repo_metrics: pd.DataFrame) -> AssetCheckResult:
    scores = repo_metrics["popularity_score"].tolist()
    is_sorted = scores == sorted(scores, reverse=True)
    return AssetCheckResult(
        passed=is_sorted,
        metadata={"first_score": MetadataValue.float(scores[0] if scores else 0.0)},
    )
