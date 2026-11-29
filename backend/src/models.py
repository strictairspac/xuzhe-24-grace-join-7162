from sqlalchemy import (
    JSON, BigInteger, Boolean, Column, ForeignKey, Index, Integer, MetaData, String, Table, Text,
)


metadata = MetaData()
users = Table(
    "users", metadata,
    Column("email", String(160), primary_key=True),
    Column("role", String(16), nullable=False),
    Column("password_hash", String(256), nullable=False),
)
inputs = Table(
    "input_batches", metadata,
    Column("id", String(36), primary_key=True),
    Column("label", String(100), nullable=False),
    Column("owner", String(160), ForeignKey("users.email"), nullable=False),
    Column("checksum", String(64), nullable=False),
    Column("payload", JSON, nullable=False),
    Column("is_demo", Boolean, nullable=False),
    Column("created_at_ms", BigInteger, nullable=False),
)
runs = Table(
    "runs", metadata,
    Column("id", String(36), primary_key=True),
    Column("input_id", String(36), ForeignKey("input_batches.id"), nullable=False),
    Column("actor", String(160), ForeignKey("users.email"), nullable=False),
    Column("status", String(16), nullable=False),
    Column("created_at_ms", BigInteger, nullable=False),
    Column("finished_at_ms", BigInteger),
    Column("attempts", Integer, nullable=False),
    Column("claim", String(36)),
    Column("lease_at_ms", BigInteger),
    Column("error", Text),
    Index("runs_claim_order", "status", "created_at_ms"),
)
results = Table(
    "run_evidence", metadata,
    Column("run_id", String(36), ForeignKey("runs.id"), primary_key=True),
    Column("checksum", String(64), nullable=False),
    Column("evidence", JSON, nullable=False),
)
# 持久化的核对工作区：临时表无法跨租约/跨进程续跑，这里按 run 维度落库。
work_deliveries = Table(
    "work_delivery", metadata,
    Column("run_id", String(36), ForeignKey("runs.id"), primary_key=True),
    Column("slip_id", String(32, collation="ascii_bin"), primary_key=True),
    Column("hire_tag", String(32, collation="ascii_bin")),
    Column("partition_id", Integer),
    Column("staged_claim", String(36), nullable=False),
    Index("work_delivery_partition", "run_id", "partition_id", "slip_id"),
    Index("work_delivery_tag", "run_id", "hire_tag"),
)
work_pickups = Table(
    "work_pickup", metadata,
    Column("run_id", String(36), ForeignKey("runs.id"), primary_key=True),
    Column("slip_id", String(32, collation="ascii_bin"), primary_key=True),
    Column("hire_tag", String(32, collation="ascii_bin")),
    Column("partition_id", Integer),
    Column("staged_claim", String(36), nullable=False),
    Index("work_pickup_partition", "run_id", "partition_id", "slip_id"),
    Index("work_pickup_tag", "run_id", "hire_tag"),
)
partition_progress = Table(
    "partition_progress", metadata,
    Column("run_id", String(36), ForeignKey("runs.id"), primary_key=True),
    Column("partition_id", Integer, primary_key=True),
    Column("status", String(16), nullable=False),
    Column("claim_id", String(36), nullable=False),
    Column("delivery_rows", Integer, nullable=False, default=0),
    Column("pickup_rows", Integer, nullable=False, default=0),
    Column("build_side", String(16)),
    Column("strategy", String(24), nullable=False),
    Column("build_passes", Integer, nullable=False, default=0),
    Column("peak_build_rows", Integer, nullable=False, default=0),
    Column("probe_row_reads", Integer, nullable=False, default=0),
    Column("candidate_pairs", Integer, nullable=False, default=0),
    Index("partition_progress_status", "run_id", "status"),
)
work_candidates = Table(
    "work_candidate", metadata,
    Column("run_id", String(36), ForeignKey("runs.id"), primary_key=True),
    Column("delivery_id", String(32, collation="ascii_bin"), primary_key=True),
    Column("pickup_id", String(32, collation="ascii_bin"), primary_key=True),
    Column("claim_id", String(36), nullable=False),
    Index("work_candidate_pickup", "run_id", "pickup_id"),
)
audits = Table(
    "audit_events", metadata,
    Column("id", String(36), primary_key=True),
    Column("actor", String(160), ForeignKey("users.email"), nullable=False),
    Column("action", String(24), nullable=False),
    Column("subject", String(36), nullable=False),
    Column("created_at_ms", BigInteger, nullable=False),
    Index("audit_created", "created_at_ms"),
)
