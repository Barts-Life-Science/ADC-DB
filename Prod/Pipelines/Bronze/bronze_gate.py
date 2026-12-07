# Databricks notebook source
# MAGIC %md
# MAGIC # Bronze_Gate — should research extraction run after this week's bronze job?
# MAGIC
# MAGIC Runs in `RDE_Job` straight after `Bronze_Pipeline`, whatever that task's outcome (`Run if: All done`).
# MAGIC `Run_Research_Data_Extract` (and so OMOP / PACS) depends on this task instead of on `Bronze_Pipeline`.
# MAGIC
# MAGIC **Why it exists.** One failed bronze task fails the whole bronze job run, which used to skip every
# MAGIC downstream task for the week. On 2026-11-22 a 404 from airqualityengland.co.uk did exactly that.
# MAGIC
# MAGIC **What it decides.** It reads the task results of the bronze run that `Bronze_Pipeline` triggered:
# MAGIC - every task succeeded or was excluded → pass;
# MAGIC - only *isolated* tasks failed → pass, and list them as degraded feeds. Isolated tasks pull from
# MAGIC   third-party websites and publish nothing until all their gates pass, so a failure leaves their
# MAGIC   bronze table at last week's version. Today that is only `air_quality_pipeline`;
# MAGIC - anything else failed, was skipped because of a failure, or never finished → this task fails, and
# MAGIC   downstream is skipped exactly as before.
# MAGIC
# MAGIC Failures stay visible: `Bronze_Pipeline` and the bronze job run are still red.
# MAGIC
# MAGIC Release: BRONZE_RESILIENCE_20261123.

# COMMAND ----------

import json

from databricks.sdk import WorkspaceClient

# Parameters. The deployer wires parent_run_id = {{job.run_id}}; the others keep their defaults.
dbutils.widgets.text("parent_run_id", "")                 # this RDE_Job run
dbutils.widgets.text("bronze_job_id", "622989700577569")  # Bronze_Pipeline_Parallel
dbutils.widgets.text("bronze_task_key", "Bronze_Pipeline")
dbutils.widgets.text("isolated_tasks", "air_quality_pipeline")
dbutils.widgets.text("bronze_run_id", "")                 # testing only: judge this bronze run directly
dbutils.widgets.dropdown("raise_on_blocking", "true", ["true", "false"])  # false = report only (deploy dry run)

PARENT_RUN_ID = dbutils.widgets.get("parent_run_id").strip()
BRONZE_JOB_ID = int(dbutils.widgets.get("bronze_job_id"))
BRONZE_TASK_KEY = dbutils.widgets.get("bronze_task_key").strip()
ISOLATED_TASKS = {name.strip() for name in dbutils.widgets.get("isolated_tasks").split(",") if name.strip()}
BRONZE_RUN_OVERRIDE = dbutils.widgets.get("bronze_run_id").strip()
RAISE_ON_BLOCKING = dbutils.widgets.get("raise_on_blocking") == "true"

# REST, not SDK service classes: serverless job environments ship an old databricks-sdk.
api = WorkspaceClient().api_client

print(f"parent_run_id={PARENT_RUN_ID or '-'} bronze_job_id={BRONZE_JOB_ID} isolated={sorted(ISOLATED_TASKS)}")

# COMMAND ----------

# MAGIC %md ## Step 1 — Find the bronze run this RDE_Job run triggered

# COMMAND ----------

def get_run(run_id):
    """Full Jobs API record of one job run, with every page of tasks merged in.

    BRONZE_GATE_API22_V1 (2026-12-06): API 2.1 refuses runs with more than 100 tasks (the bronze job has 102
    since 2026-12-01); API 2.2 returns tasks in pages of 100 with a next_page_token.
    """
    run, page = None, None
    while True:
        query = {"run_id": int(run_id), **({"page_token": page} if page else {})}
        response = api.do("GET", "/api/2.2/jobs/runs/get", query=query)
        if run is None:
            run = response
        else:
            run.setdefault("tasks", []).extend(response.get("tasks", []))
        page = response.get("next_page_token")
        if not page:
            run.pop("next_page_token", None)
            return run


def latest_attempts(run):
    """One entry per task_key: the latest attempt (retries and repairs add attempts with the same key)."""
    latest = {}
    for task in run.get("tasks", []):
        key = task["task_key"]
        rank = (task.get("attempt_number", 0), task.get("start_time", 0))
        if key not in latest or rank >= (latest[key].get("attempt_number", 0), latest[key].get("start_time", 0)):
            latest[key] = task
    return latest


def bronze_trigger_task_run_ids(parent_run_id):
    """Task-run ids of every attempt of Bronze_Pipeline in the parent run. A Run Job task records
    its own task-run id as trigger_info.run_id on the child run it starts."""
    parent = get_run(parent_run_id)
    attempts = [t for t in parent.get("tasks", []) if t["task_key"] == BRONZE_TASK_KEY]
    if not attempts:
        raise RuntimeError(f"Parent run {parent_run_id} has no task {BRONZE_TASK_KEY}")
    return {int(t["run_id"]) for t in attempts}


def find_bronze_run(parent_run_id):
    """The newest bronze job run started by this parent run's Bronze_Pipeline task, or an error."""
    trigger_ids = bronze_trigger_task_run_ids(parent_run_id)
    listing = api.do("GET", "/api/2.1/jobs/runs/list",
                     query={"job_id": BRONZE_JOB_ID, "limit": 25})
    matches = [r for r in listing.get("runs", [])
               if int((r.get("trigger_info") or {}).get("run_id", 0)) in trigger_ids]
    if not matches:
        raise RuntimeError(
            f"No run of bronze job {BRONZE_JOB_ID} was triggered by {BRONZE_TASK_KEY} in parent run "
            f"{parent_run_id} — the bronze job never started, so nothing downstream should run")
    newest = max(matches, key=lambda r: r.get("start_time", 0))
    return get_run(newest["run_id"])


if BRONZE_RUN_OVERRIDE:
    bronze_run = get_run(BRONZE_RUN_OVERRIDE)
elif PARENT_RUN_ID:
    bronze_run = find_bronze_run(PARENT_RUN_ID)
else:
    raise ValueError("Set parent_run_id (normal use) or bronze_run_id (testing)")

print(f"Bronze run {bronze_run['run_id']}: {bronze_run['state'].get('life_cycle_state')} / "
      f"{bronze_run['state'].get('result_state')}")

# COMMAND ----------

# MAGIC %md ## Step 2 — Classify every bronze task

# COMMAND ----------

# Task results that mean the task did not produce its output this week.
FAILED_RESULTS = {"FAILED", "TIMEDOUT", "CANCELED", "INTERNAL_ERROR",
                  "UPSTREAM_FAILED", "UPSTREAM_CANCELED", "MAXIMUM_CONCURRENT_RUNS_REACHED"}
# Life-cycle states of a task that has finished one way or another.
FINISHED_STATES = {"TERMINATED", "SKIPPED", "INTERNAL_ERROR"}


def classify_tasks(tasks_by_key, isolated):
    """Split the bronze tasks into (blocking problems, degraded isolated feeds).

    A blocking problem is a task that failed, was skipped because something upstream failed, or has
    not finished. An isolated task's failure is only a degraded feed. EXCLUDED (a failure-handler branch
    that was not needed) and SUCCESS are fine.
    """
    blocking, degraded = [], []
    for key, task in sorted(tasks_by_key.items()):
        state = task.get("state", {})
        life_cycle = state.get("life_cycle_state")
        result = state.get("result_state")
        if life_cycle not in FINISHED_STATES:
            blocking.append(f"{key}: not finished ({life_cycle})")
        elif result in FAILED_RESULTS or (life_cycle == "INTERNAL_ERROR" and result is None):
            entry = f"{key}: {result or life_cycle} — {(state.get('state_message') or '')[:200]}"
            (degraded if key in isolated else blocking).append(entry)
    return blocking, degraded


tasks_by_key = latest_attempts(bronze_run)
blocking, degraded = classify_tasks(tasks_by_key, ISOLATED_TASKS)

if bronze_run["state"].get("life_cycle_state") not in FINISHED_STATES:
    blocking.append(f"bronze run {bronze_run['run_id']} has not finished")

print(f"{len(tasks_by_key)} tasks checked")
for entry in degraded:
    print(f"DEGRADED (isolated, last good version kept): {entry}")
for entry in blocking:
    print(f"BLOCKING: {entry}")

# COMMAND ----------

# MAGIC %md ## Step 3 — Decide

# COMMAND ----------

summary = {"bronze_run_id": bronze_run["run_id"], "tasks": len(tasks_by_key),
           "degraded_feeds": degraded, "blocking": blocking}
def publish_degraded_feeds(names):
    """Expose the degraded feed names as a task value for later RDE_Job tasks. Only a job task can set task
    values; when the gate runs as a child notebook (the deploy's rehearsal) there is nothing to publish to."""
    try:
        dbutils.jobs.taskValues.set(key="degraded_feeds", value=names)
    except Exception as exc:
        if "not a task run" not in str(exc):
            raise
        print("Not running as a job task; degraded_feeds task value not set")


publish_degraded_feeds([entry.split(":")[0] for entry in degraded])

if blocking and RAISE_ON_BLOCKING:
    raise RuntimeError("Bronze run has blocking failures; research extraction will not run:\n- "
                       + "\n- ".join(blocking))

dbutils.notebook.exit(json.dumps(summary))
