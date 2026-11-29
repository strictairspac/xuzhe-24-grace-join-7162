"""墙片扎堆：偏斜分区严格按建表行数预算分页，且续跑后逐分区候选数不变。"""
from sqlalchemy import text

from src.database import engine
from src.domain import join as join_mod
from src.domain.engine import compute
from src.domain.workspace import partition_sizes, stage_work


def _wall_payload(build_rows=2):
    from src.domain.inputs import Payload
    # 全部打同一个租签，制造最极端的单分区扎堆；partition_count=4。
    deliveries = [
        {"delivery_id": f"DLV-W{i}", "hire_tag": "SET-WALL", "units": 1} for i in range(5)
    ]
    pickups = [
        {"pickup_id": f"RET-W{i}", "hire_tag": "SET-WALL", "units": 1, "condition": "ok"}
        for i in range(5)
    ]
    return Payload.model_validate({
        "partition_count": 4, "build_rows": build_rows,
        "deliveries": deliveries, "pickups": pickups,
    })


def _busy_partition(evidence):
    return next(p for p in evidence["partitions"] if p["delivery_rows"] > 0)


def test_wall_cluster_respects_row_budget(payload_factory=_wall_payload):
    payload = _wall_payload(build_rows=2)
    run_id, claim = _make_run(payload)
    evidence = compute(payload, engine, run_id, claim)

    busy = _busy_partition(evidence)
    # 5 行建表侧、预算 2：至少 3 个建表分页，峰值绝不超过预算。
    assert busy["peak_build_rows"] <= 2
    assert busy["build_passes"] == 3
    # 同键 5×5 = 25 个候选，一个不少、一个不重。
    assert busy["candidate_pairs"] == 25
    assert evidence["reference"]["native_pairs"] == 25
    assert evidence["reference"]["exact"] is True


def test_wall_cluster_resume_keeps_partition_counts():
    payload = _wall_payload(build_rows=2)
    run_full, claim_full = _make_run(payload)
    full = compute(payload, engine, run_full, claim_full)

    run_resume, claim_a = _make_run(payload)
    with engine.begin() as conn:
        stage_work(conn, run_resume, claim_a, payload)
    with engine.connect() as conn:
        d_sizes = partition_sizes(conn, run_resume, "delivery")
        p_sizes = partition_sizes(conn, run_resume, "pickup")

    # 先只核扎堆分区之外的第一个分区，制造中断。
    first = next(i for i in range(payload.partition_count)
                 if d_sizes.get(i, 0) == 0 and p_sizes.get(i, 0) == 0)
    with engine.begin() as conn:
        join_mod._process_partition(
            conn, run_resume, claim_a, first, 0, 0, payload.build_rows,
        )

    claim_b = _rotate(run_resume, claim_a)
    resumed = compute(payload, engine, run_resume, claim_b)

    # 逐分区候选数、建表页数与一次跑完完全一致。
    for a, b in zip(full["partitions"], resumed["partitions"]):
        assert a == b
    busy = _busy_partition(resumed)
    assert busy["candidate_pairs"] == 25
    with engine.connect() as conn:
        total = conn.scalar(text(
            "SELECT COUNT(*) FROM work_candidate WHERE run_id = :r"
        ), {"r": run_resume})
        distinct = conn.scalar(text(
            "SELECT COUNT(*) FROM (SELECT DISTINCT delivery_id, pickup_id "
            "FROM work_candidate WHERE run_id = :r) t"
        ), {"r": run_resume})
    assert total == distinct == 25


def _make_run(payload):
    from uuid import uuid4
    from src.encoding import checksum, now_ms
    from src.models import inputs as inputs_table, runs as runs_table
    from tests.conftest import ACTOR

    run_id, batch_id, claim = str(uuid4()), str(uuid4()), str(uuid4())
    data = payload.model_dump(mode="json")
    with engine.begin() as conn:
        conn.execute(inputs_table.insert().values(
            id=batch_id, label="wall", owner=ACTOR, checksum=checksum(data),
            payload=data, is_demo=False, created_at_ms=now_ms(),
        ))
        conn.execute(runs_table.insert().values(
            id=run_id, input_id=batch_id, actor=ACTOR, status="running",
            created_at_ms=now_ms(), attempts=1, claim=claim, lease_at_ms=now_ms() + 60000,
        ))
    return run_id, claim


def _rotate(run_id, old_claim):
    from uuid import uuid4
    from src.encoding import now_ms
    from src.models import runs as runs_table

    new_claim = str(uuid4())
    with engine.begin() as conn:
        conn.execute(runs_table.update().where(
            runs_table.c.id == run_id, runs_table.c.claim == old_claim
        ).values(claim=new_claim, lease_at_ms=now_ms() + 60000, attempts=runs_table.c.attempts + 1))
    return new_claim
