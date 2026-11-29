from sqlalchemy import Connection, text

from .workspace import MATCHES, TABLES


def verify_join(connection: Connection, run_id: str, emitted: int) -> dict:
    deliveries, pickups = TABLES["delivery"], TABLES["pickup"]
    scope = {"run_id": run_id}
    native = connection.scalar(text(
        f"SELECT COUNT(*) FROM {deliveries} d JOIN {pickups} p "
        "ON d.run_id = :run_id AND p.run_id = :run_id AND d.hire_tag = p.hire_tag"
    ), scope)
    missing = connection.scalar(text(
        f"SELECT COUNT(*) FROM {deliveries} d JOIN {pickups} p "
        "ON d.run_id = :run_id AND p.run_id = :run_id AND d.hire_tag = p.hire_tag "
        f"LEFT JOIN {MATCHES} c ON c.run_id = d.run_id "
        "AND c.delivery_id = d.slip_id AND c.pickup_id = p.slip_id "
        "WHERE c.delivery_id IS NULL"
    ), scope)
    actual = connection.scalar(text(
        f"SELECT COUNT(*) FROM {MATCHES} WHERE run_id = :run_id"
    ), scope)
    # 候选表的复合主键排除重复身份；参考连接无缺失且基数一致即排除全部多余配对。
    if missing or actual != native or actual != emitted:
        raise RuntimeError("候选对与原生等值连接存在差异")
    return {"native_pairs": native, "emitted_pairs": actual, "missing_pairs": missing, "exact": True}


def candidate_preview(connection: Connection, run_id: str, limit: int) -> list[dict]:
    rows = connection.execute(text(
        f"SELECT delivery_id, pickup_id FROM {MATCHES} WHERE run_id = :run_id "
        "ORDER BY delivery_id, pickup_id LIMIT :limit"
    ), {"run_id": run_id, "limit": limit})
    return [dict(row) for row in rows.mappings()]


def match_counts(connection: Connection, run_id: str, column: str) -> dict[str, int]:
    if column not in ("delivery_id", "pickup_id"):
        raise ValueError("unexpected candidate column")
    return dict(connection.execute(text(
        f"SELECT {column}, COUNT(*) FROM {MATCHES} "
        "WHERE run_id = :run_id GROUP BY " + column
    ), {"run_id": run_id}).tuples().all())


def uniquely_paired_pickups(connection: Connection, run_id: str) -> dict[str, str]:
    return dict(connection.execute(text(
        f"SELECT delivery_id, MIN(pickup_id) FROM {MATCHES} "
        "WHERE run_id = :run_id GROUP BY delivery_id HAVING COUNT(*) = 1"
    ), {"run_id": run_id}).tuples().all())
