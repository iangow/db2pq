from pathlib import Path

try:
    import tomllib
except ModuleNotFoundError:  # Python 3.9 and 3.10
    import tomli as tomllib

import db2pq


def test_version_matches_pyproject():
    with (Path(__file__).parents[1] / "pyproject.toml").open("rb") as f:
        assert db2pq.__version__ == tomllib.load(f)["project"]["version"]
