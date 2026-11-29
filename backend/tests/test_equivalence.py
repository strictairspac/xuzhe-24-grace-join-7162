"""核对结果必须与一次跑完完全等价（候选、参考连接、退押金清单）。"""
from sqlalchemy import text

from src.database import engine
from src.domain import join as join_mod
from src.domain.engine import compute
from src.domain.oracle import candidate_preview, verify_join
from src.domain.workspace import (
    purge_run_work, stage_work,
)


def _all_candidates(run_id):
    with engine.connect() as conn:
        return conn.execute(text(
            "SELECT delivery_id, pickup_id FROM work_candidate "
            "WHERE run_id = :r ORDER BY delivery_id, pickup_id"
        ), {"r": run_id}).all()


def _drive(payload, run_id, claim, stop_after=None):
    """驱动核对；stop_after 用于在前 N 个分区后制造中断现场。"""
    with engine.begin() as conn:
        stage_work(conn, run_id, claim, payload)

    from src.domain.workspace import partition_sizes
    with engine.connect() as conn:
        d_sizes = partition_sizes(conn, run_id, "delivery")
        p_sizes = partition_sizes(conn, run_id, "pickup")

    count = payload.partition_count
    limit = count if stop_after is None else stop_after
    for partition in range(limit):
        with engine.begin() as conn:
            join_mod._process_partition(
                conn, run_id, claim, partition,
                d_sizes.get(partition, 0), p_sizes.get(partition, 0), payload.build_rows,
            )
    if stop_after is not None:
        return None

    emitted = 0
    with engine.connect() as conn:
        rows = conn.execute(text(
            "SELECT candidate_pairs FROM partition_progress "
            "WHERE run_id = :r ORDER BY partition_id"
        ), {"r": run_id}).all()
        emitted = sum(r[0] for r in rows)
        reference = verify_join(conn, run_id, emitted)
        preview = candidate_preview(conn, run_id, 100)
    return reference, preview, emitted


def rotate_claim(run_id, old_claim):
    """模拟租约过期后 worker 重新领取：换 claim、续期。"""
    from uuid import uuid4
    from src.encoding import now_ms

    new_claim = str(uuid4())
    with engine.begin() as conn:
        result = conn.execute(text(
            "UPDATE runs SET claim = :c, lease_at_ms = :lease, attempts = attempts + 1 "
            "WHERE id = :r AND claim = :old"
        ), {"c": new_claim, "lease": now_ms() + 60000, "r": run_id, "old": old_claim})
        assert result.rowcount == 1
    return new_claim


def test_one_shot_matches_fixture_expectations(payload, run_factory):
    run_id, claim = run_factory()
    evidence = compute(payload, engine, run_id, claim)

    assert evidence["reference"] == {
        "native_pairs": 12, "emitted_pairs": 12, "missing_pairs": 0, "exact": True,
    }
    assert sum(p["candidate_pairs"] for p in evidence["partitions"]) == 12
    assert evidence["candidate_preview_truncated"] is False
    # 墙片扎堆：SET-WALL 三个送抵 × 三个回收 = 9 个候选组合。
    wall = [c for c in evidence["candidate_preview"]
            if c["delivery_id"].startswith("DLV-WALL")]
    assert len(wall) == 9
    handoff = evidence["handoff"]
    assert handoff["can_close_without_review"] is False
    refund_ids = {row["delivery_id"] for row in handoff["refund_candidates"]}
    # 仅一对一、数量相同且状况完好：SET-RAIL 满足，SET-CASE 因 repair 不满足。
    assert refund_ids == {"DLV-RAIL-4"}


def test_resumed_run_produces_identical_evidence(payload, run_factory):
    run_full, claim_full = run_factory()
    full = compute(payload, engine, run_full, claim_full)

    run_resume, claim_a = run_factory()
    # 第一次领取只核完前 3 个分区后中断（租约随后过期）。
    _drive(payload, run_resume, claim_a, stop_after=3)
    with engine.connect() as conn:
        done = conn.execute(text(
            "SELECT partition_id FROM partition_progress WHERE run_id = :r ORDER BY partition_id"
        ), {"r": run_resume}).all()
    assert [r[0] for r in done] == [0, 1, 2]

    # 新租约续跑：已核完分区沿用，未核完分区整区重算。
    claim_b = rotate_claim(run_resume, claim_a)
    resumed = compute(payload, engine, run_resume, claim_b)

    assert resumed == full
    assert _all_candidates(run_resume) == _all_candidates(run_full)
    # 工作区里每个分区恰好一份进度，无重复。
    with engine.connect() as conn:
        progress = conn.execute(text(
            "SELECT partition_id, claim_id, status FROM partition_progress "
            "WHERE run_id = :r ORDER BY partition_id"
        ), {"r": run_resume}).all()
    assert len(progress) == payload.partition_count
    assert all(row.status == "done" for row in progress)
    assert {row.claim_id for row in progress} == {claim_a, claim_b}


def test_purge_clears_workspace(payload, run_factory):
    run_id, claim = run_factory()
    compute(payload, engine, run_id, claim)
    with engine.begin() as conn:
        purge_run_work(conn, run_id)
    with engine.connect() as conn:
        for table in ("work_candidate", "partition_progress", "work_pickup", "work_delivery"):
            count = conn.scalar(
                text(f"SELECT COUNT(*) FROM {table} WHERE run_id = :r"), {"r": run_id}
            )
            assert count == 0
