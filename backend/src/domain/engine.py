from sqlalchemy import Engine

from .handoff import handoff
from .inputs import Payload
from .join import grace_join
from .oracle import candidate_preview, verify_join
from .workspace import stage_work


CANDIDATE_PREVIEW_LIMIT = 100


def compute(payload: Payload, db: Engine, run_id: str, claim: str) -> dict:
    # 工作区按 run 持久化：同一批单子的两次核对各用各的 run，进度互不影响。
    with db.begin() as connection:
        stage_work(connection, run_id, claim, payload)

    # 已核完的分区沿用持久化进度，未核完的分区在当前租约下整区重试。
    partitions = grace_join(db, run_id, claim, payload.partition_count, payload.build_rows)
    emitted = sum(partition["candidate_pairs"] for partition in partitions)

    # 等所有分区核完，才做精确核对并出退押金清单。
    with db.connect() as connection:
        reference = verify_join(connection, run_id, emitted)
        candidates = candidate_preview(connection, run_id, CANDIDATE_PREVIEW_LIMIT)
        handoff_result = handoff(connection, run_id, payload)

    return {
        "build_row_budget": payload.build_rows,
        "partitions": partitions,
        "candidate_preview": candidates,
        "candidate_preview_truncated": emitted > len(candidates),
        "reference": reference,
        "handoff": handoff_result,
    }
