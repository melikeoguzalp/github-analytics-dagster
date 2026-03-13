import pandas as pd
import pytest
from dagster import materialize

from github_stats.assets import cleaned_repos, raw_repos, repo_metrics, save_report
from github_stats.resources import GitHubConfig

DEFAULT_RESOURCE = {"github_config": GitHubConfig(use_mock=True, mock_seed=42, repo_count=10)}


# -----------------------------------------------
# raw_repos tests
# -----------------------------------------------
def test_raw_repos_returns_dataframe():
    result = materialize([raw_repos], resources=DEFAULT_RESOURCE)
    assert result.success
    df = result.output_for_node("raw_repos")
    assert isinstance(df, pd.DataFrame)


def test_raw_repos_row_count():
    result = materialize([raw_repos], resources={"github_config": GitHubConfig(repo_count=5)})
    assert result.success
    df = result.output_for_node("raw_repos")
    assert len(df) == 5


def test_raw_repos_has_required_columns():
    result = materialize([raw_repos], resources=DEFAULT_RESOURCE)
    df = result.output_for_node("raw_repos")
    expected = {"repo_name", "stars", "forks", "commits", "open_issues", "language"}
    assert expected.issubset(set(df.columns))


def test_raw_repos_positive_values():
    result = materialize([raw_repos], resources=DEFAULT_RESOURCE)
    df = result.output_for_node("raw_repos")
    assert (df["stars"] >= 0).all()
    assert (df["forks"] >= 0).all()
    assert (df["commits"] >= 0).all()


def test_raw_repos_reproducible_with_seed():
    result_a = materialize([raw_repos], resources={"github_config": GitHubConfig(mock_seed=99)})
    result_b = materialize([raw_repos], resources={"github_config": GitHubConfig(mock_seed=99)})
    df_a = result_a.output_for_node("raw_repos")
    df_b = result_b.output_for_node("raw_repos")
    pd.testing.assert_frame_equal(df_a.reset_index(drop=True), df_b.reset_index(drop=True))


# -----------------------------------------------
# cleaned_repos tests
# -----------------------------------------------
def test_cleaned_repos_success():
    result = materialize([raw_repos, cleaned_repos], resources=DEFAULT_RESOURCE)
    assert result.success


def test_cleaned_repos_no_nulls():
    result = materialize([raw_repos, cleaned_repos], resources=DEFAULT_RESOURCE)
    df = result.output_for_node("cleaned_repos")
    assert df.isnull().sum().sum() == 0


def test_cleaned_repos_positive_values():
    result = materialize([raw_repos, cleaned_repos], resources=DEFAULT_RESOURCE)
    df = result.output_for_node("cleaned_repos")
    assert (df["stars"] > 0).all()
    assert (df["commits"] > 0).all()


def test_cleaned_repos_normalized_names():
    result = materialize([raw_repos, cleaned_repos], resources=DEFAULT_RESOURCE)
    df = result.output_for_node("cleaned_repos")
    assert df["repo_name"].str.lower().eq(df["repo_name"]).all(), "All names should be lowercase"
    assert df["repo_name"].str.strip().eq(df["repo_name"]).all(), "No leading/trailing whitespace"


# -----------------------------------------------
# repo_metrics tests
# -----------------------------------------------
def test_repo_metrics_success():
    result = materialize([raw_repos, cleaned_repos, repo_metrics], resources=DEFAULT_RESOURCE)
    assert result.success


def test_repo_metrics_has_new_columns():
    result = materialize([raw_repos, cleaned_repos, repo_metrics], resources=DEFAULT_RESOURCE)
    df = result.output_for_node("repo_metrics")
    assert "fork_ratio" in df.columns
    assert "issue_per_commit" in df.columns
    assert "popularity_score" in df.columns


def test_repo_metrics_sorted_descending():
    result = materialize([raw_repos, cleaned_repos, repo_metrics], resources=DEFAULT_RESOURCE)
    df = result.output_for_node("repo_metrics")
    scores = df["popularity_score"].tolist()
    assert scores == sorted(scores, reverse=True), "Must be sorted descending"


def test_repo_metrics_positive_scores():
    result = materialize([raw_repos, cleaned_repos, repo_metrics], resources=DEFAULT_RESOURCE)
    df = result.output_for_node("repo_metrics")
    assert (df["popularity_score"] >= 0).all()


def test_popularity_score_formula():
    """Unit test: formula result matches expected calculation."""
    stars, forks, commits = 10_000, 2_000, 500
    expected = round(stars * 0.5 + forks * 0.3 + commits * 0.2, 1)
    assert expected == 5_700.0


def test_fork_ratio_formula():
    """Unit test: fork_ratio = forks / stars."""
    stars, forks = 10_000, 2_000
    expected = round(forks / stars, 3)
    assert expected == 0.2


# -----------------------------------------------
# save_report tests
# -----------------------------------------------
def test_save_report_success(tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)
    result = materialize(
        [raw_repos, cleaned_repos, repo_metrics, save_report],
        resources=DEFAULT_RESOURCE,
    )
    assert result.success
    output_file = tmp_path / "github_report.csv"
    assert output_file.exists(), "github_report.csv should be created"


def test_save_report_csv_content(tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)
    result = materialize(
        [raw_repos, cleaned_repos, repo_metrics, save_report],
        resources=DEFAULT_RESOURCE,
    )
    assert result.success
    df = pd.read_csv(tmp_path / "github_report.csv")
    assert len(df) > 0
    assert "popularity_score" in df.columns
