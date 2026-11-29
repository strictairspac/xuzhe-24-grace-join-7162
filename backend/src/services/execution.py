import logging

from src.database import engine
from src.domain.engine import compute
from src.domain.inputs import Payload
from src.domain.workspace import LeaseExpiredError
from src.encoding import canonical
from src.repositories.runs import claim_next, finish, mark_failed, purge_work


logger = logging.getLogger(__name__)


def execute_next() -> bool:
    claimed = claim_next()
    if claimed is None:
        return False
    run_id, claim, actor, payload = claimed
    try:
        evidence = compute(Payload.model_validate(payload), engine, run_id, claim)
        canonical(evidence)
    except LeaseExpiredError:
        # 租约已被新的领取接管：本进程迟到的结果直接丢弃，不写库、不改终态。
        logger.warning("Dropping expired lease work on run %s claim %s", run_id, claim)
        return True
    except Exception:
        logger.exception("Domain calculation failed for run %s", run_id)
        mark_failed(run_id, claim, actor, error="Business calculation failed. See worker logs.")
    else:
        if not finish(run_id, claim, actor, evidence=evidence):
            logger.warning("Ignoring result for expired claim on %s", run_id)
        else:
            purge_work(run_id)
    return True
