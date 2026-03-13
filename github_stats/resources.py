from dagster import ConfigurableResource


class GitHubConfig(ConfigurableResource):
    """
    GitHub data source configuration.

    When use_mock=True (default), generates reproducible random data.
    Set use_mock=False and provide a real GitHub token to hit the actual API.
    """

    use_mock: bool = True
    mock_seed: int = 42
    repo_count: int = 10
    github_token: str = ""
