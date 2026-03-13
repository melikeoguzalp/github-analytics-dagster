from dagster import Definitions, ScheduleDefinition, define_asset_job, load_assets_from_modules

from . import assets
from .checks import (
    cleaned_repos_no_nulls,
    cleaned_repos_positive_values,
    raw_repos_has_required_columns,
    raw_repos_not_empty,
    repo_metrics_positive_scores,
    repo_metrics_sorted_descending,
)
from .resources import GitHubConfig

all_assets = load_assets_from_modules([assets])

# Tüm asset'leri çalıştıran job
daily_job = define_asset_job(
    name="daily_github_stats",
    selection="*",
)

# Her gün sabah 09:00'da tetiklenen schedule
daily_schedule = ScheduleDefinition(
    name="daily_github_schedule",
    job=daily_job,
    cron_schedule="0 9 * * *",
)

defs = Definitions(
    assets=all_assets,
    jobs=[daily_job],
    schedules=[daily_schedule],
    asset_checks=[
        raw_repos_has_required_columns,
        raw_repos_not_empty,
        cleaned_repos_no_nulls,
        cleaned_repos_positive_values,
        repo_metrics_positive_scores,
        repo_metrics_sorted_descending,
    ],
    resources={
        "github_config": GitHubConfig(),
    },
)
