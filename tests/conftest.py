import sys
from datetime import date
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))

from cryptolake.config import Settings  # noqa: E402


@pytest.fixture
def settings(tmp_path, monkeypatch) -> Settings:
    monkeypatch.setenv("CL_DATA_DIR", str(tmp_path / "data"))
    monkeypatch.setenv("CL_START_DATE", "2024-01-01")  # smaller dataset keeps tests fast
    return Settings.from_env()


@pytest.fixture
def as_of() -> date:
    return date(2024, 9, 30)
