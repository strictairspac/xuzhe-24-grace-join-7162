"""端到端走真实 worker 存取层：排队、领取、租约过期、续跑、终态清理。"""
from sqlalchemy import text

from src.services import execution
from src.constants import Status
from src.database import engine
from src.encoding import checksum
from src.models import runs as runs_table
from src.repositories import runs as runs_repo
from src.repositories.batches import create_batch


def _enqueue(payload):
    row = create_batch("集成", payload.model_dump(mode="json"), "operator@demo.local")
    queued = runs_repo.enqueue(row["id"], "operator@demo.local")
    return queued["id"]


def _work_counts(run_id):
    with engine.connect() as conn:
        return {
            table: conn.scalar(
                text(f"SELECT COUNT(*) FROM {table} WHERE run_id = :r"), {"r": run_id}
            )
            for table in ("work_delivery", "work_pickup", "work_candidate", "partition_progress")
        }


def test_happy_path_finishes_and_purges(payload):
    run_id = _enqueue(payload)
    assert execution.execute_next() is True

    run = runs_repo.get_run(run_id)
    assert run["status"] == Status.SUCCEEDED
    assert run["evidence"]["reference"]["exact"] is True
    # 成功后工作区已回收，证据已落库。
    assert all(count == 0 for count in _work_counts(run_id).values())
    assert run["checksum"] == checksum(run["evidence"])


def test_lease_expiry_then_resume_succeeds(payload, monkeypatch):
    run_id = _enqueue(payload)

    # 第一次领取：让 compute 在处理到一半时抛租约过期，模拟原进程卡死超时。
    real_compute = execution.compute
    calls = {"n": 0}

    def flaky(pl, db, rid, claim):
        calls["n"] += 1
        if calls["n"] == 1:
            # 先把工作区和部分分区落库，再令租约失效。
            from src.domain import join as join_mod
            from src.domain.workspace import partition_sizes, stage_work
            with db.begin() as conn:
                stage_work(conn, rid, claim, pl)
            with db.connect() as conn:
                d_sizes = partition_sizes(conn, rid, "delivery")
                p_sizes = partition_sizes(conn, rid, "pickup")
            with db.begin() as conn:
                join_mod._process_partition(
                    conn, rid, claim, 0,
                    d_sizes.get(0, 0), p_sizes.get(0, 0), pl.build_rows,
                )
            # worker 层面租约超时：把租约时间拨到过去，claim_next 才会重新领取。
            from src.encoding import now_ms
            with engine.begin() as conn:
                conn.execute(runs_table.update().where(runs_table.c.id == rid).values(
                    lease_at_ms=now_ms() - 1000,
                ))
            raise execution.LeaseExpiredError("simulated timeout")
        return real_compute(pl, db, rid, claim)

    monkeypatch.setattr(execution, "compute", flaky)

    # 第一次执行：过期，run 仍处于 running、未写终态证据。
    assert execution.execute_next() is True
    run = runs_repo.get_run(run_id)
    assert run["status"] == Status.RUNNING
    assert run["evidence"] is None
    partial = _work_counts(run_id)
    assert partial["partition_progress"] == 1

    # 第二次执行：claim_next 凭过期租约重新领取并续跑成功。
    monkeypatch.undo()
    assert execution.execute_next() is True
    run = runs_repo.get_run(run_id)
    assert run["status"] == Status.SUCCEEDED
    assert run["attempts"] == 2
    assert run["evidence"]["reference"]["native_pairs"] == 12
    assert all(count == 0 for count in _work_counts(run_id).values())


def test_business_error_marks_failed_and_purges(payload, monkeypatch):
    run_id = _enqueue(payload)

    def boom(pl, db, rid, claim):
        # 制造一些工作区数据后抛普通业务异常。
        from src.domain.workspace import stage_work
        with db.begin() as conn:
            stage_work(conn, rid, claim, pl)
        raise RuntimeError("boom")

    monkeypatch.setattr(execution, "compute", boom)
    assert execution.execute_next() is True

    run = runs_repo.get_run(run_id)
    assert run["status"] == Status.FAILED
    assert run["error"]
    assert all(count == 0 for count in _work_counts(run_id).values())
