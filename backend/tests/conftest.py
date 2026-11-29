"""Shared pytest fixtures: isolated schema, run-row helper, demo payload."""
import sys

import pytest

sys.path.insert(0, "/workspace/backend")

from sqlalchemy import text  # noqa: E402

from src.database import engine  # noqa: E402
from src.domain.fixtures import SAMPLE  # noqa: E402
from src.domain.inputs import Payload  # noqa: E402
from src.encoding import checksum, now_ms  # noqa: E402
from src.models import inputs, metadata, runs  # noqa: E402


ACTOR = "operator@demo.local"


@pytest.fixture(scope="session", autouse=True)
def schema():
    assert engine.url.database == "scenario_test", "测试只能连接独立的 scenario_test 库"
    metadata.drop_all(engine)
    metadata.create_all(engine)
    with engine.begin() as conn:
        conn.execute(text(
            "INSERT INTO users (email, role, password_hash) VALUES (:e, 'operator', 'x:y')"
        ), {"e": ACTOR})
    yield
    metadata.drop_all(engine)


@pytest.fixture
def clean_work():
    """每个用例清空业务/工作区表，保留用户。"""
    with engine.begin() as conn:
        for table in (
            "work_candidate", "partition_progress", "work_pickup", "work_delivery",
            "run_evidence", "runs", "input_batches", "audit_events",
        ):
            conn.execute(text(f"DELETE FROM {table}"))
    yield


@pytest.fixture
def payload():
    return Payload.model_validate(SAMPLE)


def make_batch(conn, payload: Payload) -> str:
    from uuid import uuid4

    batch_id = str(uuid4())
    data = payload.model_dump(mode="json")
    conn.execute(inputs.insert().values(
        id=batch_id, label="test", owner=ACTOR, checksum=checksum(data),
        payload=data, is_demo=False, created_at_ms=now_ms(),
    ))
    return batch_id


def make_run(conn, run_id: str, batch_id: str, claim: str, lease_ms: int = 60000):
    conn.execute(runs.insert().values(
        id=run_id, input_id=batch_id, actor=ACTOR, status="running",
        created_at_ms=now_ms(), attempts=1, claim=claim, lease_at_ms=now_ms() + lease_ms,
    ))


@pytest.fixture
def run_factory(payload):
    from uuid import uuid4

    def _make(claim: str | None = None, lease_ms: int = 60000):
        run_id = str(uuid4())
        claim = claim or str(uuid4())
        with engine.begin() as conn:
            batch_id = make_batch(conn, payload)
            make_run(conn, run_id, batch_id, claim, lease_ms)
        return run_id, claim

    return _make
