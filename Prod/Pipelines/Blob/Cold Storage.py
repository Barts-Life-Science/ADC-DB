# Databricks notebook source
# MAGIC %md
# MAGIC # Cold Storage v3 - weekly archive of old blob rows (COLD_LEDGER_20261124)
# MAGIC
# MAGIC Moves rows older than 30 days from `4_prod.raw.mill_ce_blob` into the cold archive
# MAGIC `c_cold.raw.mill_ce_blob`, proves they arrived, and only then deletes them from raw.
# MAGIC
# MAGIC **Why v3.** The archive sits on cold-tier storage, where *reading* is what costs money. v2 read the whole
# MAGIC archive twice every week (once to find rows already archived, once to check the new rows had arrived).
# MAGIC v3 keeps a **ledger** on normal storage - one small row per archived row holding its key and two hashes -
# MAGIC and asks the ledger instead. The only cold data v3 reads is the rows it has just written.
# MAGIC
# MAGIC **The steps, in run order**
# MAGIC 1. *Bring the ledger up to date*: read any rows added to the archive since the ledger was last updated
# MAGIC    (normally none) and record their keys and hashes.
# MAGIC 2. *Freeze*: list the raw rows older than 30 days as one batch (or pick up an unfinished batch).
# MAGIC 3. *Archive*: append the batch rows that the ledger does not already hold to the archive.
# MAGIC 4. *Read back*: bring the ledger up to date again. This reads the rows just written back from cold storage
# MAGIC    and hashes what is actually stored there.
# MAGIC 5. *Reconcile*: every batch row must now be in the ledger exactly once. If not, stop - raw is kept.
# MAGIC 6. *Delete* the batch rows from raw, only where they are still unchanged.
# MAGIC
# MAGIC The ledger is only ever filled by reading the archive itself, so "it is in the ledger" always means
# MAGIC "these bytes were read back from cold storage". A run that fails part-way can simply be run again.
# MAGIC
# MAGIC This notebook is intentionally parameter-free. Deploy it only as the production `Cold_Store` task.
# MAGIC The ledger is created and first filled by `CC/ColdLedger_20261124/ColdLedger_Deploy`.

# COMMAND ----------

import json
import uuid
from datetime import datetime, timezone
from pyspark.sql import functions as F

RAW = "4_prod.raw.mill_ce_blob"
COLD = "c_cold.raw.mill_ce_blob"
BATCH = "4_prod.tmp.cold_archive_batch"
LEDGER = "4_prod.tmp.cold_archive_ledger"
DAYS = 30

# A row is identified by its key columns plus two hashes: one of the blob bytes, one of the other columns.
KEY = ["EVENT_ID", "BLOB_SEQ_NUM", "VALID_FROM_DT_TM", "UPDT_DT_TM", "UPDT_CNT"]
META = [
    "VALID_UNTIL_DT_TM", "UPDT_ID", "UPDT_TASK", "UPDT_APPLCTX", "LAST_UTC_TS",
    "COMPRESSION_CD", "BLOB_LENGTH", "ENCNTR_ID", "ORGANIZATION_ID", "Trust", "ADC_UPDT",
]
IDENTITY = KEY + ["payload_sha", "row_sha"]


def row_sha(prefix=""):
    """SQL for the hash of a row's non-key, non-blob columns. Must stay identical to what the ledger holds."""
    fields = ", ".join(
        f"coalesce(cast({prefix}{column} AS string), '<NULL>')" for column in META
    )
    return f"sha2(concat_ws('\\u001e', {fields}), 256)"


def payload_sha(prefix=""):
    """SQL for the hash of the blob bytes themselves."""
    return f"sha2({prefix}BLOB_CONTENTS, 256)"

# COMMAND ----------

# MAGIC %md
# MAGIC ## Batch bookkeeping tables
# MAGIC `cold_archive_batch` has one row per weekly batch and its status; `cold_archive_batch_rows` lists the
# MAGIC rows frozen into each batch. Both are unchanged from v2.

# COMMAND ----------

spark.sql(f"""CREATE TABLE IF NOT EXISTS {BATCH} (
  batch_id STRING,
  status STRING,
  raw_version BIGINT,
  cold_version_after BIGINT,
  raw_version_after BIGINT,
  n_candidates BIGINT,
  n_archived_new BIGINT,
  n_reconciled BIGINT,
  n_mismatch BIGINT,
  n_deleted BIGINT,
  started_ts TIMESTAMP,
  ended_ts TIMESTAMP,
  error STRING
) USING DELTA""")
spark.sql(f"""CREATE TABLE IF NOT EXISTS {BATCH}_rows (
  batch_id STRING,
  EVENT_ID DOUBLE,
  BLOB_SEQ_NUM DOUBLE,
  VALID_FROM_DT_TM TIMESTAMP,
  UPDT_DT_TM TIMESTAMP,
  UPDT_CNT DOUBLE,
  ADC_UPDT TIMESTAMP,
  payload_sha STRING,
  row_sha STRING,
  source_multiplicity BIGINT
) USING DELTA""")


def sql_literal(value):
    """A Python value written as a SQL literal (used only for the status updates below)."""
    if value is None:
        return "NULL"
    if isinstance(value, bool):
        return "true" if value else "false"
    if isinstance(value, (int, float)):
        return str(value)
    value = str(value)
    if value in {"current_timestamp()"}:
        return value
    return "'" + value.replace("'", "''") + "'"


def set_status(batch_id, status, **columns):
    """Record how far a batch has got, with any counters that are now known."""
    assignments = [f"status={sql_literal(status)}"] + [
        f"{name}={sql_literal(value)}" for name, value in columns.items()
    ]
    escaped = batch_id.replace("'", "''")
    spark.sql(f"UPDATE {BATCH} SET {', '.join(assignments)} WHERE batch_id='{escaped}'")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Step 1 - Bring the ledger up to date
# MAGIC
# MAGIC The ledger remembers, for each row, which version of the archive table added it. Anything the archive
# MAGIC gained after the highest version in the ledger is read through the table's change feed, which reads only
# MAGIC the files those versions added. Normally there is nothing to read here; after step 3 the same function
# MAGIC reads back this batch's rows.
# MAGIC
# MAGIC Two guards protect the meaning of the ledger:
# MAGIC * the archive must be append-only and have its change feed on (set by `ColdLedger_Deploy`);
# MAGIC * if the change feed ever shows anything other than added rows, the ledger can no longer be trusted
# MAGIC   and the run stops before it archives or deletes anything.

# COMMAND ----------

def check_archive_is_append_only():
    """Stop unless the archive table refuses deletes/updates and records a change feed."""
    properties = {row["key"]: row["value"] for row in spark.sql(f"SHOW TBLPROPERTIES {COLD}").collect()}
    for name in ("delta.appendOnly", "delta.enableChangeDataFeed"):
        if properties.get(name) != "true":
            raise RuntimeError(
                f"COLD_LEDGER_NOT_READY: {COLD} must have {name}=true (run ColdLedger_Deploy); found {properties.get(name)!r}"
            )


def ledger_covered_version():
    """The highest archive-table version whose rows the ledger holds."""
    version = spark.table(LEDGER).agg(F.max("cold_version").alias("version")).first()["version"]
    if version is None:
        raise RuntimeError(f"COLD_LEDGER_NOT_READY: {LEDGER} is empty (run ColdLedger_Deploy)")
    return int(version)


def sync_ledger():
    """Add to the ledger every row the archive gained since the ledger was last updated.

    Returns the archive-table version the ledger covered before this call, so the caller can tell
    which ledger rows are new.
    """
    covered = ledger_covered_version()
    latest = int(spark.sql(f"DESCRIBE HISTORY {COLD} LIMIT 1").first()["version"])
    if latest == covered:
        return covered

    changes = (
        spark.read.option("readChangeFeed", "true")
        .option("startingVersion", covered + 1)
        .option("endingVersion", latest)
        .table(COLD)
    )
    # This count reads only the change-type column, not the blobs.
    n_not_added = changes.filter(F.col("_change_type") != "insert").count()
    if n_not_added:
        raise RuntimeError(
            f"COLD_LEDGER_UNTRUSTED: {n_not_added} rows of {COLD} were changed or removed after version {covered}; "
            "rebuild the ledger before archiving again"
        )
    added_rows = changes.filter(F.col("_change_type") == "insert").selectExpr(
        *KEY,
        f"{payload_sha()} AS payload_sha",
        f"{row_sha()} AS row_sha",
        "_commit_version AS cold_version",
    )
    added_rows.write.mode("append").saveAsTable(LEDGER)
    return covered


check_archive_is_append_only()
sync_ledger()

# COMMAND ----------

# MAGIC %md
# MAGIC ## Step 2 - Freeze this week's batch (or resume an unfinished one)
# MAGIC
# MAGIC At most one batch may be unfinished. A new batch pins the current version of raw and lists every row
# MAGIC older than 30 days with its hashes, so later steps work from a fixed list even if raw changes meanwhile.

# COMMAND ----------

open_batches = (
    spark.table(BATCH)
    .filter(~F.col("status").isin("archived_deleted", "nothing_to_do"))
    .orderBy(F.col("started_ts").asc_nulls_last(), F.col("batch_id"))
    .select("batch_id", "status")
    .collect()
)
if len(open_batches) > 1:
    raise RuntimeError(
        "multiple unacknowledged cold-storage batches require operator repair: "
        + json.dumps([row.asDict() for row in open_batches])
    )
RESUME = open_batches[0]["batch_id"] if open_batches else ""

if RESUME:
    selected = spark.table(BATCH).filter(F.col("batch_id") == RESUME).collect()
    if len(selected) != 1 or selected[0]["status"] in ("archived_deleted", "nothing_to_do", "dry_run"):
        raise RuntimeError(f"batch {RESUME!r} is not resumable")
    batch_id = RESUME
    raw_version = int(selected[0]["raw_version"])
    archived_by_earlier_attempts = int(selected[0]["n_archived_new"] or 0)
    batch_rows = spark.table(f"{BATCH}_rows").filter(F.col("batch_id") == batch_id)
    n_candidates = int(batch_rows.agg(F.sum("source_multiplicity").alias("n")).first()["n"] or 0)
else:
    batch_id = "cs_" + uuid.uuid4().hex[:10]
    archived_by_earlier_attempts = 0
    raw_version = int(spark.sql(f"DESCRIBE HISTORY {RAW} LIMIT 1").first()["version"])
    raw_snapshot = spark.read.option("versionAsOf", raw_version).table(RAW)
    candidates = (
        raw_snapshot
        .filter(F.col("ADC_UPDT").cast("timestamp") < F.current_timestamp() - F.expr(f"INTERVAL {DAYS} DAYS"))
        .selectExpr("*", f"{payload_sha()} AS payload_sha", f"{row_sha()} AS row_sha")
        .groupBy(*KEY, "ADC_UPDT", "payload_sha", "row_sha")
        .agg(F.count(F.lit(1)).cast("long").alias("source_multiplicity"))
        .withColumn("batch_id", F.lit(batch_id))
    )
    n_candidates = int(candidates.agg(F.sum("source_multiplicity").alias("n")).first()["n"] or 0)
    row = [(
        batch_id, "frozen", raw_version, None, None, n_candidates,
        None, None, None, None,
        datetime.now(timezone.utc).replace(tzinfo=None), None, None,
    )]
    spark.createDataFrame(row, schema=spark.table(BATCH).schema).write.mode("append").saveAsTable(BATCH)
    if n_candidates == 0:
        set_status(batch_id, "nothing_to_do", ended_ts="current_timestamp()")
        dbutils.notebook.exit(json.dumps({"batch_id": batch_id, "status": "nothing_to_do"}))
    (
        candidates.select("batch_id", *KEY, "ADC_UPDT", "payload_sha", "row_sha", "source_multiplicity")
        .write.mode("append").saveAsTable(f"{BATCH}_rows")
    )
    batch_rows = spark.table(f"{BATCH}_rows").filter(F.col("batch_id") == batch_id)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Step 3 - Archive the batch rows the ledger does not already hold
# MAGIC
# MAGIC The full rows are taken from the pinned version of raw, one per identity. Rows whose identity is already
# MAGIC in the ledger are already in the archive and are left out. The rest are appended; an append never reads
# MAGIC the archive. If an earlier attempt of this batch already appended them, step 1 has put them in the
# MAGIC ledger, so nothing is appended twice.

# COMMAND ----------

raw_snapshot = spark.read.option("versionAsOf", raw_version).table(RAW)
batch_source = (
    raw_snapshot.selectExpr("*", f"{payload_sha()} AS _payload_sha", f"{row_sha()} AS _row_sha")
    .join(
        batch_rows.select(
            *KEY,
            F.col("payload_sha").alias("_batch_payload_sha"),
            F.col("row_sha").alias("_batch_row_sha"),
        ),
        KEY,
        "inner",
    )
    .filter(
        (F.col("_payload_sha") == F.col("_batch_payload_sha"))
        & (F.col("_row_sha") == F.col("_batch_row_sha"))
    )
    .dropDuplicates(KEY + ["_payload_sha", "_row_sha"])
    .drop("_batch_payload_sha", "_batch_row_sha")
)

# Same matching rule as v2's MERGE: key columns match null-safely, the two hashes must be equal.
ledger_identity = spark.table(LEDGER).select(*IDENTITY)
already_archived = [F.col(f"s.{column}").eqNullSafe(F.col(f"l.{column}")) for column in KEY] + [
    F.col("s._payload_sha") == F.col("l.payload_sha"),
    F.col("s._row_sha") == F.col("l.row_sha"),
]
archive_columns = spark.table(COLD).columns
rows_to_archive = (
    batch_source.alias("s")
    .join(ledger_identity.alias("l"), already_archived, "left_anti")
    .select(*archive_columns)
)

covered_before_append = ledger_covered_version()
rows_to_archive.write.mode("append").saveAsTable(COLD)
# (cold append committed)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Step 4 - Read back what was written
# MAGIC
# MAGIC Bringing the ledger up to date now reads the just-appended rows back from cold storage and hashes the
# MAGIC bytes found there. Ledger rows newer than `covered_before_append` are the rows this run added.

# COMMAND ----------

sync_ledger()
archived_by_this_attempt = spark.table(LEDGER).filter(F.col("cold_version") > covered_before_append).count()
n_archived_new = archived_by_earlier_attempts + archived_by_this_attempt
set_status(
    batch_id, "archived",
    cold_version_after=ledger_covered_version(),
    n_archived_new=n_archived_new,
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Step 5 - Reconcile: every batch row must be in the archive exactly once
# MAGIC
# MAGIC Checked against the ledger. A missing row, or one present more than once, stops the run with raw untouched.

# COMMAND ----------

matched = (
    batch_rows.join(spark.table(LEDGER).select(*IDENTITY), IDENTITY, "inner")
    .groupBy(*IDENTITY, "source_multiplicity")
    .count()
)
n_reconciled = int(
    matched.filter(F.col("count") == 1)
    .agg(F.sum("source_multiplicity").alias("n")).first()["n"] or 0
)
n_mismatch = n_candidates - n_reconciled
set_status(
    batch_id,
    "reconciled" if n_mismatch == 0 else "reconcile_failed",
    n_reconciled=n_reconciled,
    n_mismatch=n_mismatch,
)
if n_mismatch:
    raise RuntimeError(
        f"COLD_ARCHIVE_RECONCILE_FAILED batch={batch_id} mismatch={n_mismatch}; raw retained"
    )

# COMMAND ----------

# MAGIC %md
# MAGIC ## Step 6 - Delete the archived rows from raw
# MAGIC
# MAGIC Only rows that still match their frozen key and hashes are deleted, so a row that changed in raw since
# MAGIC the freeze is kept. The number deleted must equal the number still unchanged.

# COMMAND ----------

escaped_batch = batch_id.replace("'", "''")
KEY_ON = " AND ".join(f"t.{column} <=> s.{column}" for column in KEY)
current_raw = spark.table(RAW).selectExpr(
    *KEY, f"{payload_sha()} AS payload_sha", f"{row_sha()} AS row_sha"
)
expected_deleted = int(
    current_raw.join(
        batch_rows.select(*KEY, "payload_sha", "row_sha"),
        KEY + ["payload_sha", "row_sha"],
        "inner",
    ).count()
)
spark.sql(f"""MERGE INTO {RAW} t
USING (SELECT * FROM {BATCH}_rows WHERE batch_id='{escaped_batch}') s
ON {KEY_ON}
 AND {payload_sha('t.')} = s.payload_sha
 AND {row_sha('t.')} = s.row_sha
WHEN MATCHED THEN DELETE""")
raw_history = spark.sql(f"DESCRIBE HISTORY {RAW} LIMIT 1").first()
n_deleted = int((raw_history["operationMetrics"] or {}).get("numTargetRowsDeleted", 0))
set_status(
    batch_id, "archived_deleted",
    raw_version_after=int(raw_history["version"]),
    n_deleted=n_deleted,
    ended_ts="current_timestamp()",
)
if n_deleted != expected_deleted or n_deleted > n_candidates:
    raise RuntimeError(
        f"delete accounting mismatch after reconciled archive: deleted={n_deleted}, "
        f"expected_unchanged={expected_deleted}, frozen_candidates={n_candidates}"
    )
dbutils.notebook.exit(json.dumps({
    "batch_id": batch_id,
    "status": "archived_deleted",
    "n_candidates": n_candidates,
    "n_archived_new": n_archived_new,
    "n_reconciled": n_reconciled,
    "n_deleted": n_deleted,
}))

