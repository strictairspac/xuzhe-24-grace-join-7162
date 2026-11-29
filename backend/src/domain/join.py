from collections import defaultdict

from sqlalchemy import Engine, text

from .workspace import (
    LeaseExpiredError, add_candidates, done_partition, ensure_lease, pages,
    partition_sizes,
)


def _empty_stats(partition: int, deliveries: int, pickups: int) -> dict:
    return {
        "partition": partition,
        "delivery_rows": deliveries,
        "pickup_rows": pickups,
        "build_side": None,
        "strategy": "skip_unpaired",
        "build_passes": 0,
        "peak_build_rows": 0,
        "probe_row_reads": 0,
        "candidate_pairs": 0,
    }


def _process_partition(
    connection, run_id: str, claim: str, partition: int,
    deliveries: int, pickups: int, budget: int,
) -> dict:
    # 整个分区在一个事务里完成，并先锁住 run 行做租约栅栏：
    # 租约一旦过期，原进程迟到的任何写库都会在这里被拒绝。
    ensure_lease(connection, run_id, claim)

    stats = _empty_stats(partition, deliveries, pickups)
    if not min(deliveries, pickups):
        _write_progress(connection, run_id, claim, stats)
        return stats

    build = "delivery" if deliveries <= pickups else "pickup"
    probe = "pickup" if build == "delivery" else "delivery"
    stats["build_side"] = build
    stats["strategy"] = "partition_hash" if min(deliveries, pickups) <= budget else "blocked_hash"

    # 该分区上次没核完：清掉半成品候选对后整区重算，
    # INSERT IGNORE 保证重试不会把同一候选对重复计入。
    if build == "delivery":
        cleanup = text(
            "DELETE c FROM work_candidate c "
            "JOIN work_delivery d ON d.run_id = c.run_id AND d.slip_id = c.delivery_id "
            "WHERE c.run_id = :run_id AND d.partition_id = :partition"
        )
    else:
        cleanup = text(
            "DELETE c FROM work_candidate c "
            "JOIN work_pickup p ON p.run_id = c.run_id AND p.slip_id = c.pickup_id "
            "WHERE c.run_id = :run_id AND p.partition_id = :partition"
        )
    connection.execute(cleanup, {"run_id": run_id, "partition": partition})

    emitted = 0
    for build_page in pages(connection, run_id, build, partition, budget):
        hashed = defaultdict(list)
        for row in build_page:
            hashed[row.hire_tag].append(row.slip_id)
        stats["build_passes"] += 1
        stats["peak_build_rows"] = max(stats["peak_build_rows"], len(build_page))
        for probe_page in pages(connection, run_id, probe, partition, budget):
            stats["probe_row_reads"] += len(probe_page)
            for row in probe_page:
                matches = hashed.get(row.hire_tag, [])
                emitted += add_candidates(connection, run_id, claim, build, matches, row.slip_id)
    stats["candidate_pairs"] = emitted
    _write_progress(connection, run_id, claim, stats)
    return stats


def _write_progress(connection, run_id: str, claim: str, stats: dict) -> None:
    connection.execute(text(
        """
        INSERT INTO partition_progress (
            run_id, partition_id, status, claim_id, delivery_rows, pickup_rows,
            build_side, strategy, build_passes, peak_build_rows, probe_row_reads, candidate_pairs
        ) VALUES (
            :run_id, :partition_id, 'done', :claim_id, :delivery_rows, :pickup_rows,
            :build_side, :strategy, :build_passes, :peak_build_rows, :probe_row_reads, :candidate_pairs
        )
        ON DUPLICATE KEY UPDATE
            status = VALUES(status), claim_id = VALUES(claim_id),
            delivery_rows = VALUES(delivery_rows), pickup_rows = VALUES(pickup_rows),
            build_side = VALUES(build_side), strategy = VALUES(strategy),
            build_passes = VALUES(build_passes), peak_build_rows = VALUES(peak_build_rows),
            probe_row_reads = VALUES(probe_row_reads), candidate_pairs = VALUES(candidate_pairs)
        """
    ), {
        "run_id": run_id,
        "partition_id": stats["partition"],
        "claim_id": claim,
        "delivery_rows": stats["delivery_rows"],
        "pickup_rows": stats["pickup_rows"],
        "build_side": stats["build_side"],
        "strategy": stats["strategy"],
        "build_passes": stats["build_passes"],
        "peak_build_rows": stats["peak_build_rows"],
        "probe_row_reads": stats["probe_row_reads"],
        "candidate_pairs": stats["candidate_pairs"],
    })


def grace_join(db: Engine, run_id: str, claim: str, count: int, budget: int) -> list[dict]:
    """逐分区核对；已完成的分区沿用结果，未完成的分区在新租约下整区重算。"""
    with db.connect() as sizing:
        delivery_sizes = partition_sizes(sizing, run_id, "delivery")
        pickup_sizes = partition_sizes(sizing, run_id, "pickup")

    results = []
    for partition in range(count):
        with db.connect() as lookup:
            cached = done_partition(lookup, run_id, partition)
        if cached is not None:
            results.append(cached)
            continue
        try:
            with db.begin() as connection:
                stats = _process_partition(
                    connection, run_id, claim, partition,
                    delivery_sizes.get(partition, 0), pickup_sizes.get(partition, 0), budget,
                )
        except LeaseExpiredError:
            # 租约被新进程接管：立即停手，让新领取从持久化进度继续。
            raise
        results.append(stats)
    return results
