"""Print which plugins have a small fix to publish: only the last part of the version went up.

A new feature or a breaking change raises an earlier part, and a person publishes those.
"""

import json
import tomllib
import urllib.request
from pathlib import Path

PLUGINS = {"pipecat": "pipecat-trelis", "livekit": "livekit-plugins-trelis"}


def is_small_fix(published: str, new: str) -> bool:
    old_parts, new_parts = (tuple(map(int, version.split("."))) for version in (published, new))
    return new_parts[:2] == old_parts[:2] and new_parts > old_parts


if __name__ == "__main__":
    assert is_small_fix("0.4.0", "0.4.1") and is_small_fix("0.4.9", "0.4.10")
    assert not any(is_small_fix("0.4.1", new) for new in ("0.4.1", "0.4.0", "0.5.0", "1.4.2"))
    for name, package in PLUGINS.items():
        new = tomllib.loads(Path("plugins", package, "pyproject.toml").read_text())["project"]["version"]
        with urllib.request.urlopen(f"https://pypi.org/pypi/{package}/json", timeout=20) as response:
            published = json.load(response)["info"]["version"]
        print(f"{name}={str(is_small_fix(published, new)).lower()}")
