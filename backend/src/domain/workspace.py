from itertools import islice
from typing import Iterator, Literal

from sqlalchemy import Connection, text

from .inputs import Payload
from .partitions import stage_rows


Side = Literal["delivery", "pickup"]
TABLES = {"delivery": "work_delivery", "pickup": "work_pickup"}
MATCHES = "work_candidate"


class LeaseExpiredError(RuntimeError):
    """当前租约已失效（被新的领取取代），本进程的写入一律作废。"""


def ensure_lease(connection: Connection, run_id: str, claim: str) -> None:
    """锁住 run 行并确认租约仍然属于本进程；过期则放弃本次写入。"""
    row = connection.execute(
        text("SELECT claim, status, lease_at_ms FROM runs WHERE id = :run_id FOR UPDATE"),
        {"run_id": run_id},
    ).first()
    if row is None or row.claim != claim or row.status != "running":
        raise LeaseExpiredError(f"run {run_id} 的租约 {claim} 已失效")


def stage_work(connection: Connection, run_id: str, claim: str, payload: Payload) -> None:
    """幂等写入本 run 的两侧工作区；续跑时已存在的行原样保留。"""
    ensure_lease(connection, run_id, claim)
    for side, slips in (("delivery", payload.deliveries), ("pickup", payload.pickups)):
        table = TABLES[side]
        existing = connection.scalar(
            text(f"SELECT COUNT(*) FROM {table} WHERE run_id = :run_id"),
            {"run_id": run_id},
        )
        if existing:
            continue
        insert = text(
            f"INSERT INTO {table} (run_id, slip_id, hire_tag, partition_id, staged_claim) "
            "VALUES (:run_id, :slip_id, :hire_tag, :partition_id, :claim)"
        )
        rows = stage_rows(slips, payload.partition_count)
        while chunk := list(islice(rows, payload.build_rows)):
            for row in chunk:
                row["run_id"] = run_id
                row["claim"] = claim
            connection.execute(insert, chunk)


def partition_sizes(connection: Connection, run_id: str, side: Side) -> dict[int, int]:
    statement = text(
        f"SELECT partition_id, COUNT(*) FROM {TABLES[side]} "
        "WHERE run_id = :run_id AND partition_id IS NOT NULL GROUP BY partition_id"
    )
    return dict(connection.execute(statement, {"run_id": run_id}).tuples().all())


def done_partition(connection: Connection, run_id: str, partition: int) -> dict | None:
    row = connection.execute(
        text("""
            SELECT partition_id, delivery_rows, pickup_rows, build_side, strategy,
                   build_passes, peak_build_rows, probe_row_reads, candidate_pairs
            FROM partition_progress
            WHERE run_id = :run_id AND partition_id = :partition AND status = 'done'
        """),
        {"run_id": run_id, "partition": partition},
    ).mappings().first()
    if row is None:
        return None
    stats = dict(row)
    # 与一次跑完的分区统计保持完全一致的字段名和键顺序。
    stats["partition"] = stats.pop("partition_id")
    return {key: stats[key] for key in (
        "partition", "delivery_rows", "pickup_rows", "build_side", "strategy",
        "build_passes", "peak_build_rows", "probe_row_reads", "candidate_pairs",
    )}


def pages(connection: Connection, run_id: str, side: Side, partition: int, size: int) -> Iterator[list]:
    statement = text(
        f"SELECT slip_id, hire_tag FROM {TABLES[side]} "
        "WHERE run_id = :run_id AND partition_id = :partition AND slip_id > :after "
        "ORDER BY slip_id LIMIT :page_size"
    )
    after = ""
    while True:
        batch = connection.execute(
            statement,
            {"run_id": run_id, "partition": partition, "after": after, "page_size": size},
        ).all()
        if not batch:
            return
        yield batch
        if len(batch) < size:
            return
        after = batch[-1].slip_id


def add_candidates(
    connection: Connection, run_id: str, claim: str, build_side: Side,
    build_ids: list[str], probe_id: str,
) -> int:
    """INSERT IGNORE：同一分区重试时，重复候选对只保留一份、不重复计入。"""
    if build_side == "delivery":
        candidates = [
            {"run_id": run_id, "claim": claim, "delivery": slip_id, "pickup": probe_id}
            for slip_id in build_ids
        ]
    else:
        candidates = [
            {"run_id": run_id, "claim": claim, "delivery": probe_id, "pickup": slip_id}
            for slip_id in build_ids
        ]
    if not candidates:
        return 0
    result = connection.execute(text(
        f"INSERT IGNORE INTO {MATCHES} (run_id, delivery_id, pickup_id, claim_id) "
        "VALUES (:run_id, :delivery, :pickup, :claim)"
    ), candidates)
    return result.rowcount


def purge_run_work(connection: Connection, run_id: str) -> None:
    """终态 run 清理工作区；不存在时静默。"""
    for table in (MATCHES, "partition_progress", TABLES["pickup"], TABLES["delivery"]):
        connection.execute(text(f"DELETE FROM {table} WHERE run_id = :run_id"), {"run_id": run_id})
