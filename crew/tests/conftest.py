import json
from pathlib import Path

import pytest

from shopil_crew.evidence import Snapshot


@pytest.fixture
def data():
    return json.loads(
        (Path(__file__).parent / "fixtures" / "synthetic-1.json").read_bytes()
    )


@pytest.fixture
def snap(data):
    return Snapshot(json.dumps(data).encode())
