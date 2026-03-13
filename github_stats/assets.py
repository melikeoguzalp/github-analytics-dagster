import random

import pandas as pd
from dagster import MaterializeResult, MetadataValue, Output, asset

from .resources import GitHubConfig

REPO_NAMES = [
    "react",
    "vue",
    "django",
    "fastapi",
    "tensorflow",
    "pytorch",
    "numpy",
    "pandas",
    "flask",
    "nextjs",
]


# -----------------------------------------------
# ASSET 1: Ham veriyi üret
# -----------------------------------------------
@asset(
    group_name="ingestion",
    description=(
        "Simulates GitHub API calls and returns raw repository statistics. "
        "Uses mock data seeded for reproducibility. "
        "In production, swap this with real PyGithub API calls."
    ),
)
def raw_repos(github_config: GitHubConfig):
    """Mock GitHub repo verisi üretir (GitHubConfig resource'undan seed alır)"""
    random.seed(github_config.mock_seed)

    repos = REPO_NAMES[: github_config.repo_count]
    data = []
    for repo in repos:
        data.append(
            {
                "repo_name": repo,
                "stars": random.randint(1_000, 100_000),
                "forks": random.randint(100, 20_000),
                "commits": random.randint(50, 5_000),
                "open_issues": random.randint(0, 500),
                "language": random.choice(
                    ["Python", "JavaScript", "TypeScript", "C++"]
                ),
            }
        )

    df = pd.DataFrame(data)

    return Output(
        value=df,
        metadata={
            "num_repos": MetadataValue.int(len(df)),
            "use_mock": MetadataValue.bool(github_config.use_mock),
            "mock_seed": MetadataValue.int(github_config.mock_seed),
            "preview": MetadataValue.md(df.to_markdown(index=False)),
        },
    )


# -----------------------------------------------
# ASSET 2: Veriyi temizle
# -----------------------------------------------
@asset(
    group_name="transformation",
    description=(
        "Removes rows with null values, filters out repos with 0 stars or 0 commits, "
        "and normalizes repo names to lowercase."
    ),
)
def cleaned_repos(raw_repos: pd.DataFrame) -> Output:
    """Hatalı ve eksik kayıtları temizler"""
    df = raw_repos.copy()

    rows_before = len(df)
    df = df.dropna()
    df = df[df["stars"] > 0]
    df = df[df["commits"] > 0]
    df["repo_name"] = df["repo_name"].str.lower().str.strip()
    rows_after = len(df)

    return Output(
        value=df,
        metadata={
            "rows_before": MetadataValue.int(rows_before),
            "rows_after": MetadataValue.int(rows_after),
            "rows_dropped": MetadataValue.int(rows_before - rows_after),
            "preview": MetadataValue.md(df.to_markdown(index=False)),
        },
    )


# -----------------------------------------------
# ASSET 3: Metrikleri hesapla
# -----------------------------------------------
@asset(
    group_name="transformation",
    description=(
        "Computes per-repo metrics: fork_ratio, issue_per_commit, and a weighted "
        "popularity_score (stars×0.5 + forks×0.3 + commits×0.2). "
        "Output is sorted descending by popularity_score."
    ),
)
def repo_metrics(cleaned_repos: pd.DataFrame) -> Output:
    """Her repo için ek metrikler hesaplar"""
    df = cleaned_repos.copy()

    df["fork_ratio"] = (df["forks"] / df["stars"]).round(3)
    df["issue_per_commit"] = (df["open_issues"] / df["commits"]).round(3)
    df["popularity_score"] = (
        df["stars"] * 0.5 + df["forks"] * 0.3 + df["commits"] * 0.2
    ).round(1)

    df = df.sort_values("popularity_score", ascending=False).reset_index(drop=True)

    top_repo = df.iloc[0]

    return Output(
        value=df,
        metadata={
            "num_repos": MetadataValue.int(len(df)),
            "top_repo": MetadataValue.text(top_repo["repo_name"]),
            "top_score": MetadataValue.float(float(top_repo["popularity_score"])),
            "avg_popularity": MetadataValue.float(
                round(float(df["popularity_score"].mean()), 1)
            ),
            "preview": MetadataValue.md(
                df[["repo_name", "stars", "forks", "popularity_score"]].to_markdown(
                    index=False
                )
            ),
        },
    )


# -----------------------------------------------
# ASSET 4: CSV'e kaydet
# -----------------------------------------------
@asset(
    group_name="reporting",
    description="Writes the final metrics DataFrame to github_report.csv.",
)
def save_report(repo_metrics: pd.DataFrame) -> MaterializeResult:
    """Sonuçları CSV olarak kaydeder"""
    output_path = "github_report.csv"
    repo_metrics.to_csv(output_path, index=False)

    return MaterializeResult(
        metadata={
            "output_path": MetadataValue.path(output_path),
            "num_rows": MetadataValue.int(len(repo_metrics)),
            "columns": MetadataValue.text(", ".join(repo_metrics.columns.tolist())),
        }
    )
