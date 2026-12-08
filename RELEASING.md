# Releasing `trelis-sdk`

## PyPI Trusted Publishing (OIDC)

`.github/workflows/publish.yml` publishes Python wheels and source distributions via PyPI OpenID Connect (OIDC) Trusted Publishing (`pypa/gh-action-pypi-publish@release/v1`) inside the GitHub Actions `pypi` environment. No long-lived `PYPI_API_TOKEN` secret is required.

### One-time PyPI setup

In PyPI (`https://pypi.org/manage/account/publishing/`), add Trusted Publishers using these identical GitHub values:

- **Owner:** `TrelisResearch`
- **Repository name:** `trelis-sdk`
- **Workflow name:** `publish.yml`
- **Environment name:** `pypi`

Add pending publishers for the two new plugin packages:

1. `livekit-plugins-trelis` (pending publisher)
2. `pipecat-trelis` (pending publisher)

For the core Python SDK package (`python/pyproject.toml`), note that `trelis` already exists on PyPI up to `1.3.0` (from `TrelisResearch/trelis-jupyter-assistant`). Before publishing `python/`, either:

- attach Trusted Publishing on the existing `trelis` PyPI project and bump `python/pyproject.toml` to `2.0.0`, or
- rename `python/pyproject.toml` to `trelis-sdk` and register `trelis-sdk` as a pending publisher.

### Publishing

- **Manual publish (recommended for initial rollout):** run the `Publish Packages` workflow via `workflow_dispatch` and choose `plugins_only` (publishes `livekit-plugins-trelis` and `pipecat-trelis`) or `all`.
- **Tag-based publish:** once PyPI Trusted Publishers are configured, set repository variable `PYPI_PUBLISH_ENABLED=true` and push a `v*` tag (e.g. `v0.1.0`).
