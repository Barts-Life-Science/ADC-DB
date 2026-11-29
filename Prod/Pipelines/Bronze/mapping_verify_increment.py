# Databricks notebook source
# MAGIC %md
# MAGIC # mapping_verify_increment (COREFIX_20261124 WS1)
# MAGIC Runs before r1_mapping_resolver. The resolver holds every similarity pick (embedding proposal, embedding
# MAGIC roll-up, TRUD/NICIP closest) in the procedure, exam, complaint, condition and stage_diagnosis lanes until
# MAGIC 3_lookup.omop.mapping_llm_verdict accepts it. This task verifies the held keys that are in use and above their
# MAGIC lane cutoff (at most 300 model calls a week), reusing an existing verdict for the same lookup row first. If the
# MAGIC model cannot be reached the keys stay held; the resolver runs regardless (run_if ALL_DONE).

# COMMAND ----------

# MAGIC %pip install databricks-sdk==0.76.0 anthropic

# COMMAND ----------

dbutils.library.restartPython()  # current SDK (jobs run_now only=, raw REST) and the Opus gate's anthropic SDK

# COMMAND ----------

# ==== Component: MAPFIX shared helpers ====
# --- MAPFIX_20261124 shared helpers -----------------------------------------------------------------------------------
# Needs `spark`. Settings, the pinned pipeline functions, the live Opus gate module, candidate search and the one
# test-map apply path used by both pathology components (PATH_EGFR_V1 and PATH_OPUS_REVERIFY_V1).
#
# Every prod table this notebook writes is named in MFX_CONFIG. The dry run writes only to MFX_CONFIG["work_schema"].

import base64 as _mfx_b64
import hashlib as _mfx_hashlib
import json
import re as _mfx_re

from pyspark.sql import functions as F

MFX_CONFIG = {
    # pathology maps (3_lookup.omop) and the bronze table they publish to
    "test_map": "3_lookup.omop.pathology_test_concept_map",
    "baseline": "3_lookup.omop.pathology_map_baseline_v2",
    "result_map": "3_lookup.omop.pathology_result_concept_map",
    "unit_map": "3_lookup.omop.pathology_unit_map",
    "embed_queue": "3_lookup.omop.pathology_embed_queue",
    "evidence": "3_lookup.omop.pathology_test_key_evidence",
    "concept_index": "3_lookup.omop.concept_index_test",
    "embeddings": "3_lookup.embeddings.terms",
    "map_target": "4_prod.bronze.map_pathology",
    # vocabularies
    "concept": "3_lookup.omop.concept",
    "concept_ancestor": "3_lookup.omop.concept_ancestor",
    "trud_icd": "3_lookup.trud.maps_icdsctmap",
    "trud_icd_terms": "3_lookup.trud.maps_icd",
    "trud_versions": "3_lookup.trud.maps_mapversions",
    # condition lookup read by silver
    "icd_lookup": "3_lookup.omop.icd10_snomed_map",
    # gate provenance store (Opus verdicts are copied here on apply)
    "verdict_table": "3_lookup.map_gate.llm_verdicts",
    # live code this notebook reads (never writes)
    "runner": "/Workspace/Shared/ADC-DB/Prod/Pipelines/Bronze/map_split/map_50_pathology_component_runner",
    "gate_module": "/Workspace/Shared/ADC-DB/Prod/Pipelines/Bronze/map_llm_gate.py",
    # dev work schema: ledgers, before-images, verdict cache, run log
    "work_schema": "8_dev.mapfix_20261124",
    # Opus budget for the whole dry run (cap, not estimate): ~6.8k calls at ~$0.02 measured, budgeted at $0.04
    "budget_usd": 320.0,
    "cost_per_call_usd": 0.04,
}
MFX_MODEL = "claude-opus-5-5"
# Normalised sha256 of the deployed gate module (Opus version, MAP_LLM_GATE_OPUS_V1), exported 2026-11-24.
MFX_GATE_PIN = "1994127a9cef7426f8246f6986bdaf50ff61beef74ae89354d1bd79b0b0025e1"
# sha256[:12] of the runner functions reused for the reconciliation baseline (unchanged since 2026-10-11).
MFX_RUNNER_PINS = {"_qn": "dade3b9fb778", "_sql_string": "e99e91258437", "_tier_sql": "5a96c22fed37",
                   "_current_mapping_snapshot": "7b0192f6f1f6"}
MFX_KEY = ["code_system", "code", "description"]
MFX_SIM_HIGH = 0.85   # map_50_pathology SIM_HIGH (test side): auto_high at or above, auto_low below


def mfx_tables(cfg=MFX_CONFIG):
    """Fully qualified names of the work tables."""
    ws = cfg["work_schema"]
    return {"cache": f"{ws}.opus_verdicts", "test_ledger": f"{ws}.test_ledger", "icd_ledger": f"{ws}.icd_ledger",
            "before_test_map": f"{ws}.before_test_map", "before_baseline": f"{ws}.before_baseline",
            "before_queue": f"{ws}.before_embed_queue", "before_icd": f"{ws}.before_icd_lookup",
            "run_log": f"{ws}.run_log"}


def mfx_log(step, detail, calls=0, input_tokens=0, output_tokens=0, cfg=MFX_CONFIG):
    """Append one row to the work schema's run log (component-level detail; main.py keeps the deploy log)."""
    spark.createDataFrame([(step, json.dumps(detail, default=str), int(calls), int(input_tokens), int(output_tokens))],
                          "step string, detail string, calls bigint, input_tokens bigint, output_tokens bigint") \
        .withColumn("run_at", F.current_timestamp()) \
        .write.mode("append").option("mergeSchema", "true").saveAsTable(mfx_tables(cfg)["run_log"])


# ---- Workspace export (read-only) ---------------------------------------------------------------------------------

def mfx_export(path):
    """A workspace object's source text, byte-exact."""
    from databricks.sdk import WorkspaceClient
    from databricks.sdk.service.workspace import ExportFormat
    raw = WorkspaceClient().workspace.export(path, format=ExportFormat.SOURCE).content
    return _mfx_b64.b64decode(raw).decode("utf-8")


def _mfx_norm_sha(src):
    """sha256 of a source text with trailing whitespace and surrounding blank lines ignored."""
    return _mfx_hashlib.sha256("\n".join(l.rstrip() for l in src.strip().splitlines()).encode()).hexdigest()


# ---- The pipeline's own snapshot function, for the reconciliation baseline ----------------------------------------

def mfx_runner_functions(cfg=MFX_CONFIG):
    """_current_mapping_snapshot (and the helpers it calls) from the live map runner, after checking each function's
    pin, bound to the prod maps. The baseline must be the snapshot the next map run would take, so the run sees no
    correction delta for the keys this notebook changed."""
    import ast as _mfx_ast
    from pyspark.sql import DataFrame as _MfxDataFrame
    src = "\n".join("" if _mfx_re.match(r"\s*%", l) else l for l in mfx_export(cfg["runner"]).splitlines())
    found = {n.name: _mfx_ast.get_source_segment(src, n) for n in _mfx_ast.parse(src).body
             if isinstance(n, _mfx_ast.FunctionDef) and n.name in MFX_RUNNER_PINS}
    for name, pin in MFX_RUNNER_PINS.items():
        sha = _mfx_hashlib.sha256(found.get(name, "").encode()).hexdigest()[:12]
        assert sha == pin, f"{name} changed in the live map runner ({sha} != {pin}); re-verify before running"
    ns = {"spark": spark, "F": F, "DataFrame": _MfxDataFrame, "TEST_MAP": cfg["test_map"],
          "RESULT_MAP": cfg["result_map"], "UNIT_MAP": cfg["unit_map"],
          "TEST_TIERS": ("curated", "auto_high", "auto_low"),
          "RESULT_TIERS": ("curated", "auto_high", "auto_low", "auto_anchor", "auto_value", "auto_genpos")}
    exec("\n\n".join(found[n] for n in MFX_RUNNER_PINS), ns)
    return ns


# ---- The Opus gate (the deployed module, private instance) ---------------------------------------------------------

MFX_EMBEDDING_HEADER = "Candidates (from the embedding search, best first):"


def mfx_gate(cfg=MFX_CONFIG, extra_rubrics=None, candidate_headers=None):
    """A private instance of the deployed gate module (Opus 5.5, prompt mlg-2026-10-13.1) whose verdict cache is the
    work schema, so a dry run never writes the prod verdict table. extra_rubrics adds rubrics for maps the module
    does not know (the ICD-10 refinement); the module's own rubrics are untouched. candidate_headers replaces the
    prompt's "from the embedding search" candidate header for the named maps, whose candidates come from elsewhere."""
    live = mfx_export(cfg["gate_module"])
    assert _mfx_norm_sha(live) == MFX_GATE_PIN, "the deployed gate module changed since 2026-11-24; re-verify"
    ns = {"__name__": "map_llm_gate_mapfix"}
    exec(live, ns)
    assert ns["MODEL"] == MFX_MODEL, ns["MODEL"]
    ns["VERDICT_TABLE"] = mfx_tables(cfg)["cache"]
    ns["MAX_CALLS_PER_RUN"] = int(cfg["budget_usd"] / cfg["cost_per_call_usd"])
    ns["MAX_WORKERS"] = 6
    ns["OUTAGE_TRIP"] = 8
    ns["_RUBRICS"].update(extra_rubrics or {})
    headers = dict(candidate_headers or {})
    if headers:
        module_render = ns["_render"]

        def render(map_name, item):
            """The module's prompt, with this map's own candidate header."""
            system, user = module_render(map_name, item)
            if map_name in headers:
                assert user.count(MFX_EMBEDDING_HEADER) == 1, "gate prompt header changed"
                user = user.replace(MFX_EMBEDDING_HEADER, headers[map_name])
            return system, user
        ns["_render"] = render
    ns["reset_run"]()
    return ns


def mfx_verify(gate, map_name, items, rounds=3):
    """Verdicts for every item. Cached verdicts are reused (a re-run asks nothing twice); calls the verifier could not
    complete are retried up to `rounds` times, 90 s apart. Returns (verdicts by item id, calls, tokens in, tokens out)."""
    import time as _mfx_time
    gate["ensure_tables"]()
    verdicts, calls, tin, tout = {}, 0, 0, 0
    for attempt in range(rounds):
        todo = [i for i in items if verdicts.get(i["id"], {}).get("decision", "held") == "held"]
        if not todo:
            break
        if attempt:
            _mfx_time.sleep(90)
        gate["reset_run"]()
        verdicts.update(gate["verify"](map_name, todo))
        s = gate["run_stats"]()
        calls, tin, tout = calls + s["calls"], tin + s["input_tokens"], tout + s["output_tokens"]
    return verdicts, calls, tin, tout


# ---- Candidate search for pathology test keys (same as the gate audit: raw top-k cosine over the concept index) ----

def mfx_topk_candidates(query_vectors, k=8, chunk=1500, per_batch=24, cfg=MFX_CONFIG):
    """Top-k concepts by cosine for each query term, computed on the executors (numpy per Arrow batch over the
    concept-index term vectors; query vectors shipped in chunks), keeping each concept's best term.
    Returns {term: [(concept_id, name, vocabulary, similarity), ...] best first}."""
    import numpy as np
    import pandas as pd
    from pyspark.sql import Window
    terms = (spark.table(cfg["concept_index"]).select("concept_id", F.lower("term").alias("term"))
             .join(spark.table(cfg["embeddings"]).select(F.lower("term").alias("term"), "embedding_vector"), "term")
             .where("embedding_vector IS NOT NULL").select("concept_id", "embedding_vector"))
    names = {r.concept_id: (r.concept_name, r.vocabulary_id) for r in
             spark.table(cfg["concept_index"]).select("concept_id", "concept_name", "vocabulary_id").distinct().collect()}
    out, items = {}, list(query_vectors.items())
    for start in range(0, len(items), chunk):
        part = items[start:start + chunk]
        qterms = [t for t, _ in part]
        Q = np.asarray([v for _, v in part], dtype=np.float32)

        def score(batches, Q=Q, qterms=qterms):
            """Per Arrow batch of concept vectors: the per_batch best concepts for every query term."""
            for pdf in batches:
                M = np.stack(pdf["embedding_vector"].to_numpy()).astype(np.float32)
                S = Q @ M.T
                kk = min(per_batch, M.shape[0])
                idx = np.argpartition(-S, kk - 1, axis=1)[:, :kk]
                qi = np.repeat(np.arange(len(qterms)), kk)
                yield pd.DataFrame({"qterm": np.asarray(qterms, dtype=object)[qi],
                                    "concept_id": pdf["concept_id"].to_numpy()[idx.ravel()].astype("int64"),
                                    "sim": S[qi, idx.ravel()].astype("float64")})
        best = (terms.mapInPandas(score, "qterm string, concept_id bigint, sim double")
                .groupBy("qterm", "concept_id").agg(F.max("sim").alias("sim")))
        w = Window.partitionBy("qterm").orderBy(F.desc("sim"), "concept_id")
        for r in best.withColumn("rn", F.row_number().over(w)).where(f"rn <= {k}").collect():
            nm = names.get(r.concept_id, (None, None))
            out.setdefault(r.qterm, []).append((int(r.concept_id), nm[0], nm[1], float(r.sim)))
    for t in out:
        out[t].sort(key=lambda c: -c[3])
    return out


# Per-key specimen and unit evidence (PATH_SPECIMEN_V1 table), in the shape the gate prompt expects.
MFX_EVIDENCE_SQL = (
    "SELECT code_system, code, description, desc_spec, n_rows, n_numeric, "
    "CASE greatest(n_blood, n_urine, n_csf, n_faeces, n_fluid, n_other) WHEN 0 THEN NULL WHEN n_blood THEN 'BLOOD' "
    "WHEN n_urine THEN 'URINE' WHEN n_csf THEN 'CSF' WHEN n_faeces THEN 'FAECES' WHEN n_fluid THEN 'FLUID' ELSE 'OTHER' END "
    "AS spec_mode, greatest(n_blood, n_urine, n_csf, n_faeces, n_fluid, n_other) / greatest(n_spec, 1) AS spec_share, "
    "CASE greatest(n_scnc, n_mcnc, n_ncnc, n_units, n_rate, n_pct, n_pres) WHEN 0 THEN NULL WHEN n_scnc THEN 'SCNC' "
    "WHEN n_mcnc THEN 'MCNC' WHEN n_ncnc THEN 'NCNC' WHEN n_units THEN 'UNITS' WHEN n_rate THEN 'RATE' WHEN n_pct THEN 'PCT' "
    "ELSE 'PRES' END AS unit_mode FROM {t} WHERE n_rows > 0")


def mfx_key_context(r, e):
    """The gate's context block for one pathology test key: code system, code, description and, when the key has
    evidence, specimen, unit class and numeric share (no patient data)."""
    ctx = {"code system": "Cerner order mnemonic + event description" if r.code_system == "CERNER_TESTCODE"
           else "LIMS (TFC) test code + description", "code": r.code, "description": r.description}
    if e is not None:
        ctx["specimen evidence"] = (f"{e.spec_mode} on {e.spec_share:.0%} of rows with a specimen"
                                    if e.spec_mode and e.spec_share is not None else e.spec_mode)
        ctx["specimen named in description"] = e.desc_spec
        ctx["dominant unit class"] = e.unit_mode
        ctx["numeric results"] = f"{(e.n_numeric or 0) / max(e.n_rows or 1, 1):.0%} of {e.n_rows or 0:,} rows"
    return ctx


# ---- One apply path for the pathology test map ---------------------------------------------------------------------
# The test ledger (work schema) holds one row per key with action set | unmap | keep and the target state of the
# map row. rule_id is the mapping_rule_id the row will carry and reject_rule_id the rule that changed it (a rule
# override names itself in both; a gate decision keeps the key's mapping_rule_id and names llm_gate_v1). Apply writes the set/unmap rows into the test map with their provenance, marks those keys done in the
# embed queue (so the embed loop never rewrites them), and aligns the reconciliation baseline with the result, so
# the next map_pathology run sees no correction delta and re-projects exactly those keys' rows through its change
# feed (MAP_CORRECTION_SCOPED_V1 covers rows a changed crosswalk or cross-arm donor moves).

MFX_TEST_LEDGER_SCHEMA = (
    "code_system string, code string, description string, origin string, rule_id string, reject_rule_id string, "
    "n_rows bigint, "
    "old_concept_id bigint, old_concept_name string, old_tier string, old_similarity double, action string, "
    "new_concept_id bigint, new_concept_name string, new_vocabulary_id string, new_similarity double, "
    "new_tier string, new_source string, reason string, llm_verdict string, llm_model string, "
    "llm_prompt_version string, llm_prompt_hash string, llm_verified_at timestamp, context_json string, "
    "candidates_json string")


def mfx_write_test_ledger(rows, origin, cfg=MFX_CONFIG):
    """Replace this origin's rows in the test ledger (the other component's rows stay)."""
    t = mfx_tables(cfg)["test_ledger"]
    assert all(r[3] == origin for r in rows), "every row must carry this origin"
    # The ledger is a few thousand rows: the other origin's rows are collected to the driver first, because the
    # overwrite below replaces the table they are read from (serverless has no checkpoint to break the lineage).
    kept = [tuple(r) for r in spark.table(t).where(F.col("origin") != origin).collect()] \
        if spark.catalog.tableExists(t) else []
    spark.createDataFrame(kept + list(rows), MFX_TEST_LEDGER_SCHEMA) \
        .write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(t)
    return {r["action"]: int(r["n"]) for r in spark.table(t).where(F.col("origin") == origin)
            .groupBy("action").agg(F.count(F.lit(1)).alias("n")).collect()}


def mfx_test_state(cfg=MFX_CONFIG, origins=None):
    """Per set/unmap ledger key: apply (the live row is still the ledger's old row) | applied | drift."""
    t = mfx_tables(cfg)
    led = spark.table(t["test_ledger"]).where("action IN ('set', 'unmap')")
    if origins:
        led = led.where(F.col("origin").isin(*origins))
    live = spark.table(cfg["test_map"]).select(
        *MFX_KEY, F.col("measurement_concept_id").alias("live_cid"), F.col("confidence_tier").alias("live_tier"),
        F.col("mapping_rule_id").alias("live_rule"), F.col("reject_rule_id").alias("live_reject"),
        F.col("llm_model").alias("live_llm_model"))
    applied = (F.col("live_cid").eqNullSafe(F.col("new_concept_id")) & F.col("live_tier").eqNullSafe(F.col("new_tier"))
               & F.col("live_rule").eqNullSafe(F.col("rule_id")) & F.col("live_reject").eqNullSafe(F.col("reject_rule_id")))
    untouched = F.col("live_cid").eqNullSafe(F.col("old_concept_id")) & F.col("live_tier").eqNullSafe(F.col("old_tier"))
    return led.join(live, MFX_KEY, "left").withColumn(
        "status", F.when(applied, "applied").when(untouched, "apply").otherwise("drift"))


def mfx_apply_test_map(cfg=MFX_CONFIG):
    """Ledger set/unmap rows -> test map, embed queue, baseline. Before-images are taken once, before any change.
    Idempotent: applied keys are skipped; drifted keys are left alone and fail the step. Returns {status: keys}."""
    t = mfx_tables(cfg)
    ns = mfx_runner_functions(cfg)
    keys = spark.table(t["test_ledger"]).where("action IN ('set', 'unmap')").select(*MFX_KEY)
    if not spark.catalog.tableExists(t["before_test_map"]):
        spark.table(cfg["test_map"]).join(keys, MFX_KEY, "left_semi").write.saveAsTable(t["before_test_map"])
    if not spark.catalog.tableExists(t["before_queue"]):
        spark.table(cfg["embed_queue"]).where("kind = 'test'").join(keys, MFX_KEY, "left_semi") \
            .write.saveAsTable(t["before_queue"])
    if not spark.catalog.tableExists(t["before_baseline"]):
        bkeys = ns["_current_mapping_snapshot"]().where("map_kind = 'test'").join(keys, MFX_KEY, "left_semi") \
            .select("key_id")
        spark.table(cfg["baseline"]).join(bkeys, "key_id", "left_semi").write.saveAsTable(t["before_baseline"])
    pre = {r["status"]: r["count"] for r in mfx_test_state(cfg).groupBy("status").count().collect()}
    assert pre.get("drift", 0) == 0, f"ledger drift before apply: {pre}; the live map moved since the dry run"

    mfx_test_state(cfg).where("status = 'apply'").createOrReplaceTempView("mfx_todo")
    spark.sql(f"""
        MERGE INTO {cfg['test_map']} t USING mfx_todo s
        ON t.code_system = s.code_system AND t.code <=> s.code AND t.description <=> s.description
        WHEN MATCHED THEN UPDATE SET
          rejected_candidate_concept_id = CASE WHEN t.measurement_concept_id <=> s.new_concept_id
                                               THEN t.rejected_candidate_concept_id ELSE t.measurement_concept_id END,
          rejected_candidate_similarity = CASE WHEN t.measurement_concept_id <=> s.new_concept_id
                                               THEN t.rejected_candidate_similarity ELSE t.similarity_score END,
          measurement_concept_id = s.new_concept_id,
          concept_name = s.new_concept_name,
          concept_vocabulary_id = s.new_vocabulary_id,
          test_mapping_source = s.new_source,
          similarity_score = s.new_similarity,
          confidence_tier = s.new_tier,
          mapping_rule_id = s.rule_id,
          reject_rule_id = s.reject_rule_id,
          mapping_version = t.mapping_version + 1,
          mapped_at = current_timestamp(),
          ADC_UPDT = current_timestamp(),
          llm_verdict = s.llm_verdict,
          llm_model = s.llm_model,
          llm_prompt_version = s.llm_prompt_version,
          llm_reason = CASE WHEN s.llm_verdict IS NULL THEN NULL ELSE s.reason END,
          llm_prompt_hash = s.llm_prompt_hash,
          llm_verified_at = s.llm_verified_at""")
    # The embed loop must not re-propose these keys.
    spark.sql(f"""MERGE INTO {cfg['embed_queue']} q USING (SELECT DISTINCT code_system, code, description FROM mfx_todo) s
                  ON q.kind = 'test' AND q.code_system = s.code_system AND q.code <=> s.code AND q.description <=> s.description
                  WHEN MATCHED AND q.status <> 'done' THEN UPDATE SET status = 'done'""")
    # Baseline = the snapshot the next map run would take: set keys take their new concept/payload, unmapped keys
    # leave the snapshot and therefore the baseline.
    done = mfx_test_state(cfg).where("status = 'applied'")
    snap = ns["_current_mapping_snapshot"]().where("map_kind = 'test'").join(done.select(*MFX_KEY), MFX_KEY, "left_semi")
    snap.createOrReplaceTempView("mfx_snapshot")
    spark.sql(f"""MERGE INTO {cfg['baseline']} b USING mfx_snapshot s ON b.key_id = s.key_id
                  WHEN MATCHED THEN UPDATE SET b.concept_id = s.concept_id, b.payload_hash = s.payload_hash
                  WHEN NOT MATCHED THEN INSERT *""")
    done.where("action = 'unmap'").select(*MFX_KEY).createOrReplaceTempView("mfx_unmapped")
    spark.sql(f"""MERGE INTO {cfg['baseline']} b USING mfx_unmapped u
                  ON b.map_kind = 'test' AND b.code_system = u.code_system AND b.code <=> u.code AND b.description <=> u.description
                  WHEN MATCHED THEN DELETE""")
    counts = {r["status"]: r["count"] for r in mfx_test_state(cfg).groupBy("status").count().collect()}
    mfx_log("apply_test_map", counts, cfg=cfg)
    assert set(counts) == {"applied"}, f"test map keys not applied: {counts}"
    return counts


def mfx_rollback_test_map(cfg=MFX_CONFIG):
    """Test map, embed queue and baseline rows back to their before-images. The next map_pathology run re-projects
    the rows (the rollback is itself a change-feed update of those keys)."""
    t = mfx_tables(cfg)
    b = spark.table(t["before_test_map"])
    b.createOrReplaceTempView("mfx_before")
    spark.sql(f"MERGE INTO {cfg['test_map']} t USING mfx_before s ON "
              + " AND ".join(f"t.{k} <=> s.{k}" for k in MFX_KEY)
              + " WHEN MATCHED THEN UPDATE SET " + ", ".join(f"t.{c} = s.{c}" for c in b.columns))
    spark.table(t["before_queue"]).createOrReplaceTempView("mfx_before_queue")
    spark.sql(f"""MERGE INTO {cfg['embed_queue']} q USING mfx_before_queue s
                  ON q.kind = s.kind AND q.code_system = s.code_system AND q.code <=> s.code AND q.description <=> s.description
                  WHEN MATCHED THEN UPDATE SET q.status = s.status""")
    spark.table(t["before_baseline"]).createOrReplaceTempView("mfx_before_baseline")
    spark.sql(f"""MERGE INTO {cfg['baseline']} b USING mfx_before_baseline s ON b.key_id = s.key_id
                  WHEN MATCHED THEN UPDATE SET * WHEN NOT MATCHED THEN INSERT *""")
    counts = {r["status"]: r["count"] for r in mfx_test_state(cfg).groupBy("status").count().collect()}
    mfx_log("rollback_test_map", counts, cfg=cfg)
    assert not counts.get("applied"), f"rollback incomplete: {counts}"
    return counts


def mfx_copy_verdicts(cfg=MFX_CONFIG):
    """Copy the dry run's Opus verdicts into the gate's prod verdict table (provenance store)."""
    t = mfx_tables(cfg)
    spark.sql(f"""MERGE INTO {cfg['verdict_table']} v USING {t['cache']} s ON v.cache_key = s.cache_key
                  WHEN NOT MATCHED THEN INSERT *""")
    return spark.table(t["cache"]).count()
# --- end MAPFIX_20261124 shared helpers -------------------------------------------------------------------------------


# COMMAND ----------

# ==== Component: WS1 verify pass ====
# --- COREFIX WS1: Opus verdicts on every published similarity pick (data side) ------------------------------------
# Needs the MAPFIX shared helpers (mfx_gate, mfx_verify, mfx_tables) and `spark`.
#
# Why (2026-11-24 researcher eval, causes 1 and 2). TRUD/NICIP "closest" picks are admitted as governed translations
# whatever their cosine (Y45.2 kept at 0.155), and the procedure_text / imaging_local_code / complaint_text lookups
# were admitted on a cosine cutoff alone (Y72.1 0.743, Y85.5 0.709); no model ever checked them.
#
# Scope (Ben, 2026-11-24): lookup rows behind keys that are in use (mapping_resolution_usage) AND that gold would
# admit (closest rows always; embedding rows at or above their lane cutoff in the current admission policy). A row
# below its cutoff is withheld by gold anyway; the bronze guard (mapping_lanes.verification_guard) holds it too.
#
# Unit = one lookup row (it fans out to every map key it resolves). Candidates = the row's own alternatives
# (candidate_codes / rollup_from_codes) plus their common SNOMED ancestor (at most 4 levels up). Outcomes:
#   accept  -> verdict rows (no lookup write: keys keep their target and pass the guard);
#   choose  -> the lookup row takes that candidate (old target kept as best_rejected_code) + verdict rows;
#   rollup  -> as choose, the candidate being the common ancestor;
#   reject  -> the lookup row loses its target (mapping_status judge_rejected, old target in best_rejected_code).
# Provenance on written rows: polarity_verdict llm_<decision>, scoring_model = the gate model, mapping_version gains
# |verify@corefix_20261124. Verdicts land in 3_lookup.omop.mapping_llm_verdict (lane, map_key, target) on apply.

CFV_VERDICT_TABLE = "3_lookup.omop.mapping_llm_verdict"
CFV_POLICY_TABLE = "3_lookup.omop.mapping_admission_policy"
CFV_POLICY_VERSION = "R1_POLICY_V1_W2_14_FINDING+COREFIX_20261124"
CFV_MAP_NAME = "r1_similarity_pick"
CFV_MAX_LEVELS = 4
CFV_SESSION = "corefix_20261124"
# One entry per lookup in scope: lookup table, lanes it feeds, and the rows in scope (SQL over the lookup).
CFV_LOOKUPS = {
    "opcs4": ("3_lookup.omop.opcs4_snomed_map", ("procedure",), "mapping_rule_id = 'trud:opcs4:closest'"),
    "icd10": ("3_lookup.omop.icd10_snomed_map", ("condition", "stage_diagnosis"), "mapping_rule_id = 'trud:icd10:closest'"),
    "nicip_name": ("3_lookup.omop.imaging_exam_name_nicip_map", ("exam",), "mapping_rule_id = 'nicip:preferred_term:closest'"),
    "procedure_text": ("3_lookup.omop.procedure_text_snomed_map", ("procedure",),
                       "mapping_method IN ('embedding_proposed', 'ancestor_rollup')"),
    "imaging_local": ("3_lookup.omop.imaging_local_code_map", ("exam",),
                      "mapping_method IN ('embedding_proposed', 'ancestor_rollup')"),
    "complaint_text": ("3_lookup.omop.complaint_text_snomed_map", ("complaint",),
                       "mapping_method IN ('embedding_proposed', 'ancestor_rollup')"),
}
CFV_RUBRIC = {CFV_MAP_NAME: (
    "You verify the SNOMED CT concept a hospital source term was mapped to by text similarity, before it is "
    "published in a research data set. The source term is a code with its title (ICD-10, OPCS-4) or free text "
    "(a procedure description, a local imaging exam name, a presenting complaint). Candidate 1 (PROPOSED) is the "
    "current mapping; the others are the alternatives the mapping considered and, where one exists, their nearest "
    "common SNOMED ancestor. Pick the candidate whose meaning matches the source term: the same procedure, exam, "
    "finding or disorder, at the same level of detail. Checks: (1) never more specific than the source: a "
    "qualifier, approach, laterality, 'other specified', 'unspecified' or NEC term must not map to a concept that "
    "adds a site, side, method, device, cause or subtype the source does not state; a broader candidate that is "
    "still correct (often the common ancestor) is right then. (2) same thing: a different procedure, exam or "
    "condition is wrong even if the words overlap (an imaging exam code mapped to a laboratory count is wrong). "
    "(3) context: 'history of', 'family history of', 'screening', 'suspected', 'follow-up' must keep that meaning. "
    "(4) a bare number, an internal code or a term too vague to identify anything matches nothing. Decision: "
    "accept when candidate 1 passes every check; choose another candidate only when candidate 1 fails and that "
    "candidate passes; reject when no candidate passes (the term is then published unmapped).")}
CFV_CANDIDATE_HEADER = ("Candidates (1 = current mapping; then the alternatives it was chosen from; the last may be "
                        "their nearest common ancestor):")


def _cfv_cutoffs():
    """{(map_method, lane token): cutoff} of the current admission policy's banded embedding rules."""
    out = {}
    for r in spark.table(CFV_POLICY_TABLE).where("is_current").collect():
        for p in r["banded"] or []:
            out[(r["map_method"], p["lane"])] = float(p["cutoff"])
    return out


def cfv_admitted_keys():
    """Resolution keys in scope: in use, a similarity pick (needs_verification), and admitted by gold today."""
    cut = _cfv_cutoffs()
    lanes = sorted({lane for _, lanes, _ in CFV_LOOKUPS.values() for lane in lanes})
    r = (spark.table("3_lookup.omop.mapping_resolution")
         .where(F.col("lane_id").isin(*lanes) & F.col("target_code").isNotNull())
         .where("map_method = 'embedding_proposed' OR (map_method = 'ancestor_rollup' AND map_rule_id LIKE 'rollup:%') "
                "OR map_rule_id LIKE '%:closest%'"))
    used = (spark.table("3_lookup.omop.mapping_resolution_usage").groupBy("lane_id", "map_key")
            .agg(F.sum("row_count").alias("rows")).where("rows > 0"))
    cutoff = F.lit(None).cast("double")
    for (method, lane_token), value in cut.items():
        cutoff = F.when((F.col("map_method") == method) & F.col("map_rule_id").contains(f":{lane_token}:"),
                        F.lit(value)).otherwise(cutoff)
    return (r.join(used, ["lane_id", "map_key"]).withColumn("_cutoff", cutoff)
            .where(F.col("map_rule_id").contains(":closest") | (F.col("map_cosine") >= F.col("_cutoff")))
            .select("lane_id", "map_key", "map_rule_id", "map_method", "target_code", "map_candidate_set_id",
                    "source_display", "rows"))


def cfv_units():
    """One row per lookup row in scope with its fan-out keys: lookup, lookup_row_key, source_code/display, target,
    alternatives, rule, keys (array of (lane_id, map_key)), rows. NICIP closest rows link by display, others by
    candidate_set_id + rule + target."""
    keys = cfv_admitted_keys()
    frames = []
    for name, (table, lanes, where) in CFV_LOOKUPS.items():
        lk = (spark.table(table).where(f"status = 'PROPOSED' AND target_code IS NOT NULL AND ({where})")
              .select(F.lit(name).alias("lookup"), "lookup_row_key", "source_code", "source_display",
                      "target_code", "target_display", "mapping_rule_id", "mapping_method", "mapping_cosine",
                      "candidate_codes", "rollup_from_codes", "candidate_set_id"))
        k = keys.where(F.col("lane_id").isin(*lanes))
        if name == "nicip_name":
            on = ((F.lower(F.trim(k.source_display)) == F.lower(F.trim(lk.source_display)))
                  & (k.map_rule_id == lk.mapping_rule_id) & (k.target_code == lk.target_code))
        else:
            on = ((k.map_candidate_set_id == lk.candidate_set_id) & (k.map_rule_id == lk.mapping_rule_id)
                  & (k.target_code == lk.target_code))
        frames.append(lk.join(k, on).groupBy(*[lk[c] for c in lk.columns]).agg(
            F.collect_set(F.struct(k.lane_id.alias("lane_id"), k.map_key.alias("map_key"))).alias("keys"),
            F.sum(k.rows).alias("rows")))
    units = frames[0]
    for f in frames[1:]:
        units = units.unionByName(f)
    return units


def _cfv_candidates(units):
    """{lookup_row_key: [(code, name, domain, class), ...]} proposal first, then the alternatives, then their nearest
    common ancestor (min over the members of the max separation, at most CFV_MAX_LEVELS) when not already listed."""
    members = (units.select("lookup_row_key", "target_code",
                            F.array_distinct(F.concat(F.array("target_code"),
                                                      F.split(F.coalesce("candidate_codes", F.lit("")), ","),
                                                      F.split(F.coalesce("rollup_from_codes", F.lit("")), ","))).alias("m"))
               .select("lookup_row_key", "target_code", F.posexplode("m").alias("pos", "code"))
               .where("code <> ''"))
    concept = spark.table("3_lookup.omop.concept").where("vocabulary_id = 'SNOMED' AND invalid_reason IS NULL") \
        .select(F.col("concept_code").alias("code"), "concept_id", "concept_name", "domain_id", "concept_class_id")
    m = members.join(concept, "code")
    n = m.groupBy("lookup_row_key").agg(F.countDistinct("concept_id").alias("n"))
    anc = (m.join(spark.table("3_lookup.omop.concept_ancestor"), m.concept_id == F.col("descendant_concept_id"))
           .groupBy("lookup_row_key", "ancestor_concept_id")
           .agg(F.countDistinct("descendant_concept_id").alias("k"), F.max("max_levels_of_separation").alias("lv"))
           .join(n, "lookup_row_key").where(f"k = n AND n > 1 AND lv BETWEEN 1 AND {CFV_MAX_LEVELS}"))
    from pyspark.sql import Window
    best = (anc.withColumn("rn", F.row_number().over(Window.partitionBy("lookup_row_key").orderBy("lv", "ancestor_concept_id")))
            .where("rn = 1").join(spark.table("3_lookup.omop.concept").where("standard_concept = 'S'")
                                  .select(F.col("concept_id").alias("ancestor_concept_id"), F.col("concept_code").alias("code"),
                                          "concept_name", "domain_id", "concept_class_id"), "ancestor_concept_id")
            .select("lookup_row_key", "code", "concept_name", "domain_id", "concept_class_id"))
    out = {}
    for r in m.orderBy("lookup_row_key", "pos").collect():
        out.setdefault(r.lookup_row_key, []).append((r.code, r.concept_name, r.domain_id, r.concept_class_id, False))
    for r in best.collect():
        lst = out.setdefault(r.lookup_row_key, [])
        if r.code not in [c[0] for c in lst]:
            lst.append((r.code, r.concept_name, r.domain_id, r.concept_class_id, True))
    return out


def cfv_count():
    """Key, unit and row counts per lookup (printed by the dry run before any model call)."""
    return {r["lookup"]: {"units": int(r["units"]), "keys": int(r["keys"] or 0), "rows": int(r["rows"] or 0)}
            for r in cfv_units().groupBy("lookup").agg(F.count(F.lit(1)).alias("units"),
                                                       F.sum(F.size("keys")).alias("keys"),
                                                       F.sum("rows").alias("rows")).collect()}


# The WS1 pass's own Opus cap (a cap, not an estimate). Measured in the dev smoke 2026-11-24: 6 calls, 33,890 input
# + 970 output tokens = ~$0.026 a call at $4/$20 per MTok, so the 24,748-unit admitted scope is ~$640.
CFV_CONFIG = dict(MFX_CONFIG, budget_usd=700.0, cost_per_call_usd=0.028)


def cfv_build_ledger(cfg=CFV_CONFIG):
    """Ask Opus about every unit and write ledger rows (one per unit) to the work schema. Cached verdicts are reused.
    Fails while any unit is still held."""
    t = mfx_tables(cfg)
    gate = mfx_gate(cfg, extra_rubrics=CFV_RUBRIC, candidate_headers={CFV_MAP_NAME: CFV_CANDIDATE_HEADER})
    units = {r.lookup_row_key: r for r in cfv_units().collect()}
    cands = _cfv_candidates(spark.createDataFrame(
        [(k, u.target_code, u.candidate_codes, u.rollup_from_codes) for k, u in units.items()],
        "lookup_row_key string, target_code string, candidate_codes string, rollup_from_codes string"))
    items = []
    for k, u in units.items():
        cl = cands.get(k) or [(u.target_code, u.target_display, None, None, False)]
        if cl[0][0] != u.target_code:
            cl = [(u.target_code, u.target_display, None, None, False)] + [c for c in cl if c[0] != u.target_code]
        key = {"lookup": u.lookup, "lookup_row_key": k}
        items.append({"id": json.dumps(key), "key": key, "proposed": 0,
                      "context": {"source vocabulary": u.lookup.replace("_", " "), "source code": u.source_code
                                  if u.lookup in ("opcs4", "icd10") else None, "source term": u.source_display,
                                  "mapping": f"{u.mapping_method}, cosine {u.mapping_cosine:.3f}"
                                  if u.mapping_cosine is not None else u.mapping_method},
                      "candidates": [{"id": c[0], "name": c[1] or c[0], "vocabulary": "SNOMED", "domain": c[2],
                                      "concept_class": c[3], "similarity": None, "ancestor": c[4]} for c in cl]})
    verdicts, calls, tin, tout = mfx_verify(gate, CFV_MAP_NAME, items)
    rows = []
    for i in items:
        u, v = units[i["key"]["lookup_row_key"]], verdicts[i["id"]]
        pick = i["candidates"][v["rank"] - 1] if v["decision"] in ("accept", "choose") else None
        decision = v["decision"]
        if decision == "choose" and pick and pick.get("ancestor"):
            decision = "rollup"
        rows.append((u.lookup, u.lookup_row_key, u.source_code, u.source_display, u.mapping_rule_id, u.mapping_method,
                     u.target_code, u.target_display, decision, None if pick is None else pick["id"],
                     None if pick is None else pick["name"], json.dumps([[k.lane_id, k.map_key] for k in u.keys]),
                     int(u.rows or 0), v["reason"], v.get("model"), v.get("prompt_version"), v.get("prompt_hash"),
                     v.get("verified_at"), json.dumps([[c["id"], c["name"]] for c in i["candidates"]])))
    schema = ("lookup string, lookup_row_key string, source_code string, source_display string, rule_id string, "
              "map_method string, old_target_code string, old_target_display string, decision string, "
              "new_target_code string, new_target_display string, keys_json string, rows bigint, reason string, "
              "model string, prompt_version string, prompt_hash string, verified_at timestamp, candidates_json string")
    ledger = f"{cfg['work_schema'].replace('mapfix', 'corefix')}.verify_ledger"
    spark.sql(f"CREATE SCHEMA IF NOT EXISTS {ledger.rsplit('.', 1)[0]}")
    spark.createDataFrame(rows, schema).write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(ledger)
    counts = {r["decision"]: (int(r["n"]), int(r["rows"] or 0)) for r in spark.table(ledger)
              .groupBy("decision").agg(F.count(F.lit(1)).alias("n"), F.sum("rows").alias("rows")).collect()}
    mfx_log("corefix_verify_ledger", counts, calls, tin, tout, cfg=cfg)
    assert "held" not in counts, f"{counts['held'][0]} units still held; re-run (verdicts so far are cached)"
    return {"decisions": counts, "calls": calls, "input_tokens": tin, "output_tokens": tout}
# ---- Apply (human-gated prod writes, called from COREFIX_Deploy) ----------------------------------------------------

def cfv_ledger_table(cfg=MFX_CONFIG):
    """The verify ledger written by cfv_build_ledger."""
    return f"{cfg['work_schema'].replace('mapfix', 'corefix')}.verify_ledger"


def cfv_create_verdict_table():
    """3_lookup.omop.mapping_llm_verdict: one row per (lane, map_key, target) a model verified (row tracking, CDF and
    deletion vectors, so the R1 resolver can read it as an input map)."""
    spark.sql(f"""CREATE TABLE IF NOT EXISTS {CFV_VERDICT_TABLE} (
        lane_id STRING, map_key STRING, target_code STRING, decision STRING, unit_id STRING, lookup_table STRING,
        rule_id STRING, model STRING, prompt_version STRING, prompt_hash STRING, reason STRING,
        verified_at TIMESTAMP, source STRING, written_at TIMESTAMP)
        COMMENT 'COREFIX_20261124 WS1: model verdicts on similarity-chosen mappings, per (lane, map key, target). The R1 resolver keeps a similarity pick in the procedure, exam, complaint, condition and stage_diagnosis lanes only when this table accepts it (decision accept, choose or rollup); otherwise the key is held as unverified_held.'
        TBLPROPERTIES ('delta.enableRowTracking' = 'true', 'delta.enableChangeDataFeed' = 'true',
                       'delta.enableDeletionVectors' = 'true')""")
    return CFV_VERDICT_TABLE


def _cfv_verdict_rows(cfg):
    """Verdict rows from the verify ledger: accept -> the current target; choose/rollup -> the new target."""
    led = spark.table(cfv_ledger_table(cfg)).where(F.col("decision").isin("accept", "choose", "rollup"))
    keys = F.from_json("keys_json", "array<array<string>>")
    return (led.select("*", F.explode(keys).alias("_k"))
            .select(F.col("_k")[0].alias("lane_id"), F.col("_k")[1].alias("map_key"),
                    F.when(F.col("decision") == "accept", F.col("old_target_code")).otherwise(F.col("new_target_code"))
                     .alias("target_code"),
                    "decision", F.col("lookup_row_key").alias("unit_id"), F.col("lookup").alias("lookup_table"),
                    "rule_id", "model", "prompt_version", "prompt_hash", "reason", "verified_at",
                    F.lit("corefix_verify_pass").alias("source"), F.current_timestamp().alias("written_at")))


def _cfv_mapfix_icd_verdict_rows():
    """MAPFIX ICD_TRUD_DESCENDANT_V1 rows (Opus chose a TRUD target, rule trud:icd10:closest:omop_descendant_llm_v1)
    are 'closest' picks to the guard: one choose verdict per condition / stage_diagnosis key of each refined code."""
    led = spark.table("8_dev.mapfix_20261124.icd_ledger").where("action = 'set'")
    res = (spark.table("3_lookup.omop.mapping_resolution")
           .where(F.col("lane_id").isin("condition", "stage_diagnosis") & (F.col("component_index") == 1)
                  & (F.col("source_system") == "http://hl7.org/fhir/sid/icd-10"))
           .select("lane_id", "map_key", F.regexp_replace(F.upper("source_code"), "[^A-Z0-9]", "").alias("source_code")))
    return (res.join(led, "source_code")
            .select("lane_id", "map_key", F.col("new_target_code").alias("target_code"), F.lit("choose").alias("decision"),
                    F.col("source_code").alias("unit_id"), F.lit("icd10").alias("lookup_table"),
                    F.lit("trud:icd10:closest:omop_descendant_llm_v1").alias("rule_id"), F.col("llm_model").alias("model"),
                    F.col("llm_prompt_version").alias("prompt_version"), F.col("llm_prompt_hash").alias("prompt_hash"),
                    "reason", F.col("llm_verified_at").alias("verified_at"), F.lit("mapfix_icd_refine").alias("source"),
                    F.current_timestamp().alias("written_at")).dropDuplicates(["lane_id", "map_key", "target_code"]))


def cfv_apply_verdicts(cfg=MFX_CONFIG):
    """Verdict rows (verify pass + MAPFIX ICD) -> mapping_llm_verdict. Idempotent MERGE on (lane, key, target)."""
    cfv_create_verdict_table()
    rows = _cfv_verdict_rows(cfg).unionByName(_cfv_mapfix_icd_verdict_rows())
    rows.dropDuplicates(["lane_id", "map_key", "target_code"]).createOrReplaceTempView("cfv_verdict_rows")
    spark.sql(f"""MERGE INTO {CFV_VERDICT_TABLE} t USING cfv_verdict_rows s
                  ON t.lane_id = s.lane_id AND t.map_key = s.map_key AND t.target_code = s.target_code
                  WHEN NOT MATCHED THEN INSERT *""")
    return {r["source"]: int(r["n"]) for r in spark.table(CFV_VERDICT_TABLE).groupBy("source")
            .agg(F.count(F.lit(1)).alias("n")).collect()}


def cfv_apply_lookups(cfg=MFX_CONFIG):
    """choose / rollup / reject decisions -> their lookup rows (before-images first, once). Idempotent: a row already
    carrying the decision's polarity_verdict is skipped."""
    ws = cfg["work_schema"].replace("mapfix", "corefix")
    led = spark.table(cfv_ledger_table(cfg)).where(F.col("decision").isin("choose", "rollup", "reject"))
    concept = (spark.table("3_lookup.omop.concept").where("vocabulary_id = 'SNOMED' AND standard_concept = 'S'")
               .select(F.col("concept_code").alias("new_target_code"), F.col("concept_id").alias("new_omop_id"),
                       F.col("domain_id").alias("new_domain")))
    done = {}
    for name, (table, _, _) in CFV_LOOKUPS.items():
        rows = led.where(F.col("lookup") == name).join(concept, "new_target_code", "left")
        if rows.limit(1).count() == 0:
            continue
        before = f"{ws}.before_lookup_{name}"
        if not spark.catalog.tableExists(before):
            spark.table(table).join(rows.select("lookup_row_key"), "lookup_row_key", "left_semi").write.saveAsTable(before)
        rows.createOrReplaceTempView("cfv_lookup_rows")
        spark.sql(f"""MERGE INTO {table} t USING cfv_lookup_rows s ON t.lookup_row_key = s.lookup_row_key
            WHEN MATCHED AND t.polarity_verdict IS DISTINCT FROM concat('llm_', s.decision) THEN UPDATE SET
              best_rejected_code = t.target_code,
              target_code = CASE WHEN s.decision = 'reject' THEN NULL ELSE s.new_target_code END,
              target_display = CASE WHEN s.decision = 'reject' THEN NULL ELSE s.new_target_display END,
              target_domain = CASE WHEN s.decision = 'reject' THEN t.target_domain ELSE s.new_domain END,
              omop_concept_id = CASE WHEN s.decision = 'reject' THEN NULL ELSE s.new_omop_id END,
              omop_standard = CASE WHEN s.decision = 'reject' THEN NULL ELSE 'S' END,
              mapping_status = CASE WHEN s.decision = 'reject' THEN 'judge_rejected' ELSE t.mapping_status END,
              polarity_verdict = concat('llm_', s.decision),
              mapping_version = concat(t.mapping_version, '|verify@{CFV_SESSION}:', s.model, ':', s.prompt_version)""")
        done[name] = spark.table(table).where(F.col("polarity_verdict").startswith("llm_")).count()
    return done


def cfv_apply_policy_version():
    """A new current admission policy version with the same content (admission now also rests on the bronze guard;
    gold re-plans once). Idempotent."""
    if spark.table(CFV_POLICY_TABLE).where(f"policy_version = '{CFV_POLICY_VERSION}'").limit(1).count():
        return "already current"
    cur = spark.table(CFV_POLICY_TABLE).where("is_current")
    old = cur.select("policy_version").distinct().collect()
    assert len(old) == 1, f"several current policy versions: {old}"
    cur.withColumn("policy_version", F.lit(CFV_POLICY_VERSION)).withColumn("created_at", F.current_timestamp()) \
        .withColumn("source", F.lit("COREFIX_20261124: same rules; similarity picks now also need a mapping_llm_verdict accept (bronze guard)")) \
        .createOrReplaceTempView("cfv_policy_new")
    rows = spark.table("cfv_policy_new").collect()
    spark.sql(f"UPDATE {CFV_POLICY_TABLE} SET is_current = false WHERE policy_version = '{old[0][0]}'")
    spark.createDataFrame(rows, spark.table(CFV_POLICY_TABLE).schema).write.mode("append").saveAsTable(CFV_POLICY_TABLE)
    return f"{old[0][0]} -> {CFV_POLICY_VERSION}"


def cfv_rollback(cfg=MFX_CONFIG):
    """Lookups back to their before-images, verdict table emptied of this release's rows, previous policy current."""
    ws = cfg["work_schema"].replace("mapfix", "corefix")
    for name, (table, _, _) in CFV_LOOKUPS.items():
        before = f"{ws}.before_lookup_{name}"
        if spark.catalog.tableExists(before):
            spark.table(before).createOrReplaceTempView("cfv_before")
            spark.sql(f"MERGE INTO {table} t USING cfv_before s ON t.lookup_row_key = s.lookup_row_key "
                      "WHEN MATCHED THEN UPDATE SET *")
    if spark.catalog.tableExists(CFV_VERDICT_TABLE):
        spark.sql(f"DELETE FROM {CFV_VERDICT_TABLE} WHERE source IN ('corefix_verify_pass', 'mapfix_icd_refine')")
    if spark.table(CFV_POLICY_TABLE).where(f"policy_version = '{CFV_POLICY_VERSION}'").limit(1).count():
        spark.sql(f"DELETE FROM {CFV_POLICY_TABLE} WHERE policy_version = '{CFV_POLICY_VERSION}'")
        spark.sql(f"UPDATE {CFV_POLICY_TABLE} SET is_current = true WHERE policy_version = 'R1_POLICY_V1_W2_14_FINDING'")
    return "rolled back"

# ---- Weekly increment (task mapping_verify_increment, before r1_mapping_resolver) -------------------------------------
# The guard holds every new similarity pick until it has a verdict. Each week this verifies the held keys that are in
# use and that gold would admit (above their lane cutoff), capped per run. A held key whose lookup row already has an
# accepting verdict (another key of the same row) reuses it without a model call. The verdicts and lookup writes are
# the same as the one-off pass; the resolver then re-resolves the changed lanes (the verdict table is an input map).

CFV_INCREMENT_MAX_CALLS = 300          # about $6 a week at the measured Opus cost; overflow waits for next week


def cfv_held_keys():
    """Held keys in use and above their lane cutoff: lane_id, map_key, proposed target, rule, candidate set."""
    cut = _cfv_cutoffs()
    held = (spark.table("3_lookup.omop.mapping_resolution")
            .where((F.col("map_status") == "unverified_held") & (F.col("component_index") == 1))
            .withColumn("proposed", F.regexp_extract("map_status_reason", "^unverified_held:(.+)$", 1)))
    used = (spark.table("3_lookup.omop.mapping_resolution_usage").groupBy("lane_id", "map_key")
            .agg(F.sum("row_count").alias("rows")).where("rows > 0"))
    cutoff = F.lit(None).cast("double")
    for (method, lane_token), value in cut.items():
        cutoff = F.when((F.col("map_method") == method) & F.col("map_rule_id").contains(f":{lane_token}:"),
                        F.lit(value)).otherwise(cutoff)
    return (held.join(used, ["lane_id", "map_key"]).withColumn("_cutoff", cutoff)
            .where(F.col("map_rule_id").contains(":closest") | (F.col("map_cosine") >= F.col("_cutoff")))
            .select("lane_id", "map_key", "proposed", "map_rule_id", "map_candidate_set_id", "source_display", "rows"))


def cfv_increment(cfg, max_calls=CFV_INCREMENT_MAX_CALLS):
    """Verify this week's held keys (see above). cfg is MFX_CONFIG with verdict cache = the prod gate verdict table
    and work schema = a prod-scoped scratch schema. Returns counts; never raises on an unreachable model (keys stay
    held)."""
    held = cfv_held_keys().orderBy(F.desc("rows")).limit(max_calls * 4)
    if held.limit(1).count() == 0:
        return {"held_in_scope": 0}
    # 1. Reuse: an accepting verdict on the key's own lookup row (unit) and the same target covers the key.
    rows_of = None
    for name, (table, _, where) in CFV_LOOKUPS.items():
        lk = spark.table(table).where(f"status = 'PROPOSED' AND ({where})").select(
            "lookup_row_key", "candidate_set_id", "mapping_rule_id", "target_code")
        rows_of = lk if rows_of is None else rows_of.unionByName(lk)
    held = (held.join(rows_of, (held.map_candidate_set_id == rows_of.candidate_set_id)
                      & (held.map_rule_id == rows_of.mapping_rule_id) & (held.proposed == rows_of.target_code), "left")
            .select(*[held[c] for c in held.columns], rows_of.lookup_row_key))
    reuse = (held.alias("h").join(spark.table(CFV_VERDICT_TABLE).alias("v"),
             (F.col("v.decision").isin("accept", "choose", "rollup")) & (F.col("v.target_code") == F.col("h.proposed"))
             & (F.col("v.unit_id") == F.col("h.lookup_row_key")), "inner")
             .select("h.lane_id", "h.map_key", F.col("h.proposed").alias("target_code"), "v.decision", "v.unit_id",
                     "v.lookup_table", "v.rule_id", "v.model", "v.prompt_version", "v.prompt_hash", "v.reason",
                     "v.verified_at", F.lit("increment_reuse").alias("source"), F.current_timestamp().alias("written_at"))
             .dropDuplicates(["lane_id", "map_key", "target_code"]))
    reuse.createOrReplaceTempView("cfv_reuse")
    spark.sql(f"""MERGE INTO {CFV_VERDICT_TABLE} t USING cfv_reuse s
                  ON t.lane_id = s.lane_id AND t.map_key = s.map_key AND t.target_code = s.target_code
                  WHEN NOT MATCHED THEN INSERT *""")
    reused = reuse.count()
    # 2. The rest go to the model as one-off units (their lookup rows), capped.
    todo = held.join(reuse.select("lane_id", "map_key"), ["lane_id", "map_key"], "left_anti").drop("lookup_row_key") \
        .limit(max_calls)
    if todo.limit(1).count() == 0:
        return {"reused": reused, "asked": 0}
    global cfv_admitted_keys
    _all_keys = cfv_admitted_keys
    cfv_admitted_keys = lambda: todo.select("lane_id", "map_key", "map_rule_id",
                                            F.lit(None).cast("string").alias("map_method"),
                                            F.col("proposed").alias("target_code"), "map_candidate_set_id",
                                            "source_display", "rows")
    try:
        built = cfv_build_ledger(cfg)
    except AssertionError as e:            # model unreachable: what was decided is cached, the rest stays held
        built = {"held": str(e)}
    finally:
        cfv_admitted_keys = _all_keys
    if spark.catalog.tableExists(cfv_ledger_table(cfg)):
        _cfv_verdict_rows(cfg).withColumn("source", F.lit("increment_model")).dropDuplicates(
            ["lane_id", "map_key", "target_code"]).createOrReplaceTempView("cfv_inc_rows")
        spark.sql(f"""MERGE INTO {CFV_VERDICT_TABLE} t USING cfv_inc_rows s
                      ON t.lane_id = s.lane_id AND t.map_key = s.map_key AND t.target_code = s.target_code
                      WHEN NOT MATCHED THEN INSERT *""")
        cfv_apply_lookups(cfg)
    return {"reused": reused, "asked": todo.count(), "ledger": built}


# --- end COREFIX WS1 data side ----------------------------------------------------------------------------------------


# COMMAND ----------

# ---- Weekly run ----------------------------------------------------------------------------------------------------
dbutils.widgets.text("env", "prod")
INCREMENT_CFG = dict(MFX_CONFIG, work_schema="3_lookup.map_gate",
                     budget_usd=CFV_INCREMENT_MAX_CALLS * MFX_CONFIG["cost_per_call_usd"])
if dbutils.widgets.get("env") != "prod":
    INCREMENT_CFG["work_schema"] = "8_dev.mapping_verify_increment"
spark.sql(f"CREATE SCHEMA IF NOT EXISTS {INCREMENT_CFG['work_schema']}")
result = cfv_increment(INCREMENT_CFG)
print(json.dumps(result, indent=1, default=str))
dbutils.notebook.exit(json.dumps(result, default=str))

