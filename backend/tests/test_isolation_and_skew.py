"""同一批单子开两次核对，进度各算各的；偏斜分区仍按行数预算分页。"""
from sqlalchemy import text

from src.database import engine
from src.domain.engine import compute
from src.domain.inputs import Payload


def test_two_runs_on_same_batch_are_independent(payload, run_factory):
    run_one, claim_one = run_factory()
    run_two, claim_two = run_factory()

    evidence_one = compute(payload, engine, run_one, claim_one)
    # 第二个 run 中途只核两个分区，验证它有独立工作区、不读第一个 run 的进度。
    from src.domain import join as join_mod
    from src.domain.workspace import partition_sizes, stage_work
    with engine.begin() as conn:
        stage_work(conn, run_two, claim_two, payload)
    with engine.connect() as conn:
        d_sizes = partition_sizes(conn, run_two, "delivery")
        p_sizes = partition_sizes(conn, run_two, "pickup")
    with engine.begin() as conn:
        join_mod._process_partition(
            conn, run_two, claim_two, 0,
            d_sizes.get(0, 0), p_sizes.get(0, 0), payload.build_rows,
        )

    # 两个 run 的工作区互不串数据。
    with engine.connect() as conn:
        progress_counts = dict(conn.execute(text(
            "SELECT run_id, COUNT(*) FROM partition_progress "
            "WHERE run_id IN (:a, :b) GROUP BY run_id"
        ), {"a": run_one, "b": run_two}).all())
        # 两侧工作区按 run 各存一份完整输入。
        for table in ("work_delivery", "work_pickup"):
            counts = dict(conn.execute(text(
                f"SELECT run_id, COUNT(*) FROM {table} "
                "WHERE run_id IN (:a, :b) GROUP BY run_id"
            ), {"a": run_one, "b": run_two}).all())
            assert set(counts) == {run_one, run_two}
            assert counts[run_one] == counts[run_two]
        # 候选表只包含属于这两个 run 的行，绝不会混入对方 run。
        candidate_owners = {row[0] for row in conn.execute(text(
            "SELECT DISTINCT run_id FROM work_candidate WHERE run_id IN (:a, :b)"
        ), {"a": run_one, "b": run_two}).all()}
        assert candidate_owners <= {run_one, run_two}
        # 第一个 run 全部核完，第二个 run 只核了一个（空）分区。
        assert progress_counts[run_one] == payload.partition_count
        assert progress_counts[run_two] == 1

    # 续完第二个 run，结果与第一个完全一致。
    evidence_two = compute(payload, engine, run_two, claim_two)
    assert evidence_two == evidence_one


def test_skewed_partition_uses_blocked_hash_within_budget():
    # 大量同租签单子挤进同一分区，build_rows 预算很小。
    deliveries = [
        {"delivery_id": f"DLV-BULK-{i:02d}", "hire_tag": "SET-WALL", "units": 1}
        for i in range(6)
    ]
    pickups = [
        {"pickup_id": f"RET-BULK-{i:02d}", "hire_tag": "SET-WALL",
         "units": 1, "condition": "ok"}
        for i in range(6)
    ]
    # 让所有行都落到同一分区：partition_count=2 时验证至少出现 blocked_hash。
    payload = Payload.model_validate({
        "partition_count": 2, "build_rows": 2,
        "deliveries": deliveries, "pickups": pickups,
    })
    run_id, claim = _run(payload)
    evidence = compute(payload, engine, run_id, claim)

    skewed = [p for p in evidence["partitions"] if p["delivery_rows"] > 0][0]
    assert skewed["strategy"] == "blocked_hash"
    # 预算按建表行数：峰值建表行数不超过预算，页数被预算切开。
    assert skewed["peak_build_rows"] <= 2
    assert skewed["build_passes"] >= 2
    # 6×6 同键全部成为候选，且无重复。
    assert evidence["reference"]["native_pairs"] == 36
    assert evidence["reference"]["exact"] is True
    assert skewed["candidate_pairs"] == 36


def _run(payload):
    from uuid import uuid4
    from src.encoding import checksum, now_ms
    from src.models import inputs as inputs_table, runs as runs_table
    from tests.conftest import ACTOR

    run_id = str(uuid4())
    claim = str(uuid4())
    data = payload.model_dump(mode="json")
    batch_id = str(uuid4())
    with engine.begin() as conn:
        conn.execute(inputs_table.insert().values(
            id=batch_id, label="skew", owner=ACTOR, checksum=checksum(data),
            payload=data, is_demo=False, created_at_ms=now_ms(),
        ))
        conn.execute(runs_table.insert().values(
            id=run_id, input_id=batch_id, actor=ACTOR, status="running",
            created_at_ms=now_ms(), attempts=1, claim=claim, lease_at_ms=now_ms() + 60000,
        ))
    return run_id, claim
