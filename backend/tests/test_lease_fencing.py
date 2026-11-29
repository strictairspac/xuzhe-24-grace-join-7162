"""租约栅栏：过期租约的迟到配对一律不得入库，且不能覆盖新进度。"""
import pytest
from sqlalchemy import text

from src.database import engine
from src.domain import join as join_mod
from src.domain.workspace import LeaseExpiredError, stage_work


def _sizes(run_id):
    from src.domain.workspace import partition_sizes
    with engine.connect() as conn:
        return (
            partition_sizes(conn, run_id, "delivery"),
            partition_sizes(conn, run_id, "pickup"),
        )


def test_expired_lease_cannot_write_partition(payload, run_factory):
    run_id, stale_claim = run_factory()
    with engine.begin() as conn:
        stage_work(conn, run_id, stale_claim, payload)

    # 租约过期、新进程领取。
    fresh_claim = _rotate(run_id, stale_claim)
    d_sizes, p_sizes = _sizes(run_id)

    # 原进程迟到，拿着旧 claim 试图写分区：必须被栅栏拒绝。
    with pytest.raises(LeaseExpiredError):
        with engine.begin() as conn:
            join_mod._process_partition(
                conn, run_id, stale_claim, 0,
                d_sizes.get(0, 0), p_sizes.get(0, 0), payload.build_rows,
            )

    # 迟到事务整体回滚：候选表没有任何属于旧租约的写入。
    with engine.connect() as conn:
        stale_rows = conn.scalar(text(
            "SELECT COUNT(*) FROM work_candidate WHERE run_id = :r AND claim_id = :c"
        ), {"r": run_id, "c": stale_claim})
        progress_rows = conn.scalar(text(
            "SELECT COUNT(*) FROM partition_progress WHERE run_id = :r"
        ), {"r": run_id})
    assert stale_rows == 0
    assert progress_rows == 0

    # 新租约可以正常完成同一分区。
    with engine.begin() as conn:
        stats = join_mod._process_partition(
            conn, run_id, fresh_claim, 0,
            d_sizes.get(0, 0), p_sizes.get(0, 0), payload.build_rows,
        )
    assert stats["partition"] == 0
    with engine.connect() as conn:
        claim_used = conn.execute(text(
            "SELECT DISTINCT claim_id FROM partition_progress WHERE run_id = :r"
        ), {"r": run_id}).all()
    assert {row[0] for row in claim_used} == {fresh_claim}


def test_late_pairs_after_retry_do_not_duplicate(payload, run_factory):
    """旧进程在新进程完成分区后才迟到写候选：重复配对不重复计入。"""
    run_id, claim_a = run_factory()
    with engine.begin() as conn:
        stage_work(conn, run_id, claim_a, payload)
    d_sizes, p_sizes = _sizes(run_id)

    # 旧进程先把分区 0 做完。
    with engine.begin() as conn:
        join_mod._process_partition(
            conn, run_id, claim_a, 0,
            d_sizes.get(0, 0), p_sizes.get(0, 0), payload.build_rows,
        )
    with engine.connect() as conn:
        first_count = conn.scalar(text(
            "SELECT COUNT(*) FROM work_candidate WHERE run_id = :r"
        ), {"r": run_id})

    # 租约轮换，新进程重算分区 0（清半成品 + INSERT IGNORE）。
    claim_b = _rotate(run_id, claim_a)
    with engine.begin() as conn:
        join_mod._process_partition(
            conn, run_id, claim_b, 0,
            d_sizes.get(0, 0), p_sizes.get(0, 0), payload.build_rows,
        )

    # 旧进程迟到再写同一分区：栅栏拒绝，零入库。
    with pytest.raises(LeaseExpiredError):
        with engine.begin() as conn:
            join_mod._process_partition(
                conn, run_id, claim_a, 0,
                d_sizes.get(0, 0), p_sizes.get(0, 0), payload.build_rows,
            )

    with engine.connect() as conn:
        final_count = conn.scalar(text(
            "SELECT COUNT(*) FROM work_candidate WHERE run_id = :r"
        ), {"r": run_id})
        distinct_pairs = conn.scalar(text(
            "SELECT COUNT(*) FROM (SELECT DISTINCT delivery_id, pickup_id "
            "FROM work_candidate WHERE run_id = :r) t"
        ), {"r": run_id})
    # 行数不随重试膨胀，且无重复候选对。
    assert final_count == first_count == distinct_pairs


def _rotate(run_id, old_claim):
    from uuid import uuid4
    from src.encoding import now_ms

    new_claim = str(uuid4())
    with engine.begin() as conn:
        conn.execute(text(
            "UPDATE runs SET claim = :c, lease_at_ms = :lease, attempts = attempts + 1 "
            "WHERE id = :r AND claim = :old"
        ), {"c": new_claim, "lease": now_ms() + 60000, "r": run_id, "old": old_claim})
    return new_claim
