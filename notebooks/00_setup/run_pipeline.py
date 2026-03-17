# Databricks notebook source

# COMMAND ----------

# MAGIC %md
# MAGIC # Pipeline Orchestrator
# MAGIC Runs all Phase 1–4 notebooks in sequence with **smart retry logic**:
# MAGIC - **Retries** on transient cluster/infra errors (resource exhaustion, timeouts, connection drops)
# MAGIC - **Fails fast** on code/logic errors (wrong column, schema mismatch, assertion failures)
# MAGIC
# MAGIC ### Phases
# MAGIC | Phase | What | How it runs |
# MAGIC |-------|------|-------------|
# MAGIC | 1 | Setup + Bronze + Silver + Gold | `dbutils.notebook.run()` |
# MAGIC | 2 | Streaming (Delta CDF) | `dbutils.notebook.run()` |
# MAGIC | 3 | Delta Live Tables | REST API → triggers DLT pipeline + polls until done |
# MAGIC | 4 | ML (churn prediction) | `dbutils.notebook.run()` |
# MAGIC
# MAGIC ### Usage
# MAGIC Set the `phases` widget to choose which phases to run:
# MAGIC - `all` — Phases 1 through 4
# MAGIC - `1` — Setup + Bronze + Silver + Gold only
# MAGIC - `1,2` — Phases 1 and 2
# MAGIC - `3` — DLT only
# MAGIC - `4` — ML only
# MAGIC - etc.
# MAGIC
# MAGIC ### DLT Setup
# MAGIC To run Phase 3 (DLT), you need to provide the **Pipeline ID** in the `dlt_pipeline_id` widget.
# MAGIC Find it in Databricks UI → Delta Live Tables → your pipeline → Settings → Pipeline ID.

# COMMAND ----------

import time
import json
from datetime import datetime

# COMMAND ----------

# MAGIC %md
# MAGIC ## Configuration

# COMMAND ----------

# -- Widgets -------------------------------------------------------------------
dbutils.widgets.text("phases",          "all",  "Phases to run (all / 1 / 2 / 3 / 4 / 1,2 / ...)")
dbutils.widgets.text("max_retries",     "3",    "Max retries for transient errors")
dbutils.widgets.text("base_wait_secs",  "30",   "Base wait between retries (doubles each retry)")
dbutils.widgets.text("dlt_pipeline_id", "",     "DLT Pipeline ID (required for Phase 3)")

PHASES_INPUT    = dbutils.widgets.get("phases").strip().lower()
MAX_RETRIES     = int(dbutils.widgets.get("max_retries"))
BASE_WAIT_SECS  = int(dbutils.widgets.get("base_wait_secs"))
DLT_PIPELINE_ID = dbutils.widgets.get("dlt_pipeline_id").strip()

# COMMAND ----------

# -- Auto-detect workspace path ------------------------------------------------
# Gets the absolute path of THIS notebook, then derives the root notebooks folder.
_this_notebook = dbutils.notebook.entry_point.getDbutils().notebook().getContext().notebookPath().getOrElse(None)
# _this_notebook = "/Users/<email>/.../notebooks/00_setup/run_pipeline"
# We need the parent of 00_setup/ → the notebooks/ folder
NOTEBOOK_ROOT = "/".join(_this_notebook.split("/")[:-2])  # strip "00_setup/run_pipeline"
print(f"Notebook root: {NOTEBOOK_ROOT}")

PHASE_1_NOTEBOOKS = [
    # Setup
    ("00_setup/00_setup_databases",     "Create databases"),
    ("00_setup/01_generate_data",       "Generate synthetic data"),
    # Bronze
    ("01_bronze/01_bronze_customers",   "Bronze — customers"),
    ("01_bronze/02_bronze_products",    "Bronze — products"),
    ("01_bronze/03_bronze_stores",      "Bronze — stores"),
    ("01_bronze/04_bronze_orders",      "Bronze — orders"),
    ("01_bronze/05_bronze_order_items", "Bronze — order_items"),
    ("01_bronze/06_bronze_inventory",   "Bronze — inventory"),
    ("01_bronze/07_bronze_suppliers",   "Bronze — suppliers"),
    # Silver
    ("02_silver/01_silver_customers",   "Silver — customers"),
    ("02_silver/02_silver_products",    "Silver — products"),
    ("02_silver/03_silver_orders",      "Silver — orders"),
    ("02_silver/04_silver_order_items", "Silver — order_items"),
    ("02_silver/05_silver_inventory",   "Silver — inventory"),
    ("02_silver/06_silver_stores",      "Silver — stores"),
    # Gold
    ("03_gold/01_gold_customer_360",        "Gold — customer 360"),
    ("03_gold/02_gold_daily_sales_mart",    "Gold — daily sales mart"),
    ("03_gold/03_gold_inventory_kpi",       "Gold — inventory KPIs"),
    ("03_gold/04_gold_product_performance", "Gold — product performance"),
]

PHASE_2_NOTEBOOKS = [
    ("04_streaming/01_enable_cdf",              "Enable Delta CDF"),
    ("04_streaming/02_simulate_events",          "Simulate new events"),
    ("04_streaming/03_stream_bronze_to_silver",  "Stream bronze → silver"),
    ("04_streaming/04_stream_realtime_agg",      "Realtime aggregation"),
]

# Phase 3 (DLT) — handled via REST API, not dbutils.notebook.run()

PHASE_4_NOTEBOOKS = [
    ("06_ml/01_ml_churn_features",   "ML — churn features"),
    ("06_ml/02_ml_train_models",     "ML — train models"),
    ("06_ml/03_ml_score_customers",  "ML — score customers"),
]

# COMMAND ----------

# MAGIC %md
# MAGIC ## Error Classification

# COMMAND ----------

# Patterns that indicate a TRANSIENT / CLUSTER issue — safe to retry
RETRYABLE_PATTERNS = [
    "RESOURCE_EXHAUSTED",
    "TEMPORARILY_UNAVAILABLE",
    "UNAVAILABLE",
    "CONNECTION_RESET",
    "Py4JNetworkError",
    "Py4JError: py4j.Py4JException: Method",
    "SparkConnectGrpcException",
    "CONNECT_TIMEOUT",
    "ClusterNotReadyException",
    "connection reset by peer",
    "upstream connect error",
    "stream removed",
    "StatusCode.UNAVAILABLE",
    "StatusCode.DEADLINE_EXCEEDED",
    "ServerNotAvailable",
    "Cluster is not in a running state",
    "timed out",
    "ECONNREFUSED",
    "socket hang up",
    "ResourceExhausted",
]

def is_retryable(error_message: str) -> bool:
    """Return True if the error looks like a transient cluster/infra issue."""
    msg_upper = error_message.upper()
    for pattern in RETRYABLE_PATTERNS:
        if pattern.upper() in msg_upper:
            return True
    return False

# COMMAND ----------

# MAGIC %md
# MAGIC ## Notebook Run Engine (Phases 1, 2, 4)

# COMMAND ----------

def run_notebook(notebook_path: str, label: str, timeout_seconds: int = 1800):
    """
    Run a single notebook with retry logic.
    - Retries on transient cluster errors with exponential backoff.
    - Fails immediately on code/logic errors.

    Returns dict: notebook, label, status, duration_secs, attempts, error
    """
    full_path = f"{NOTEBOOK_ROOT}/{notebook_path}"
    result = {
        "notebook": notebook_path,
        "label": label,
        "status": "UNKNOWN",
        "duration_secs": 0,
        "attempts": 0,
        "error": "",
    }

    for attempt in range(1, MAX_RETRIES + 1):
        result["attempts"] = attempt
        start = time.time()
        try:
            print(f"  [{attempt}/{MAX_RETRIES}] Running: {label} ({notebook_path})")
            dbutils.notebook.run(full_path, timeout_seconds)
            elapsed = round(time.time() - start, 1)
            result["status"] = "SUCCESS"
            result["duration_secs"] = elapsed
            print(f"  ✓ {label} — {elapsed}s")
            return result

        except Exception as e:
            elapsed = round(time.time() - start, 1)
            result["duration_secs"] = elapsed
            error_msg = str(e)

            if is_retryable(error_msg):
                result["status"] = "RETRYING"
                wait_time = BASE_WAIT_SECS * (2 ** (attempt - 1))
                print(f"  ⚠ Transient error on attempt {attempt}: {error_msg[:200]}")
                if attempt < MAX_RETRIES:
                    print(f"    Waiting {wait_time}s before retry...")
                    time.sleep(wait_time)
                else:
                    result["status"] = "FAILED_AFTER_RETRIES"
                    result["error"] = error_msg[:500]
                    print(f"  ✗ {label} — failed after {MAX_RETRIES} retries")
                    return result
            else:
                result["status"] = "FAILED"
                result["error"] = error_msg[:500]
                print(f"  ✗ {label} — non-retryable error: {error_msg[:200]}")
                return result

    return result

# COMMAND ----------

# MAGIC %md
# MAGIC ## DLT Pipeline Run Engine (Phase 3)
# MAGIC
# MAGIC Triggers the DLT pipeline via Databricks REST API and polls until completion.
# MAGIC Uses the notebook's own auth context — no tokens needed.

# COMMAND ----------

def _get_databricks_api_context():
    """Get the Databricks host and token from the current notebook context."""
    ctx = dbutils.notebook.entry_point.getDbutils().notebook().getContext()
    host  = ctx.apiUrl().getOrElse(None)
    token = ctx.apiToken().getOrElse(None)
    if not host or not token:
        raise RuntimeError("Could not retrieve Databricks API host/token from notebook context.")
    return host, token

def _api_request(method: str, endpoint: str, body: dict = None):
    """Make an authenticated request to the Databricks REST API."""
    import urllib.request
    import urllib.error

    host, token = _get_databricks_api_context()
    url = f"{host}{endpoint}"

    data = json.dumps(body).encode("utf-8") if body else None
    req = urllib.request.Request(url, data=data, method=method)
    req.add_header("Authorization", f"Bearer {token}")
    req.add_header("Content-Type", "application/json")

    try:
        with urllib.request.urlopen(req) as resp:
            return json.loads(resp.read().decode("utf-8"))
    except urllib.error.HTTPError as e:
        error_body = e.read().decode("utf-8") if e.fp else ""
        raise RuntimeError(f"API {method} {endpoint} returned {e.code}: {error_body}")

def run_dlt_pipeline(pipeline_id: str, poll_interval_secs: int = 30, timeout_secs: int = 1800):
    """
    Trigger a DLT pipeline update and poll until it completes.
    Uses the same retry logic: retries on infra errors, fails fast on pipeline errors.

    Returns dict: notebook, label, status, duration_secs, attempts, error
    """
    result = {
        "notebook": f"DLT Pipeline ({pipeline_id[:12]}...)",
        "label": "DLT — full pipeline",
        "status": "UNKNOWN",
        "duration_secs": 0,
        "attempts": 0,
        "error": "",
    }

    for attempt in range(1, MAX_RETRIES + 1):
        result["attempts"] = attempt
        start = time.time()
        try:
            
            print(f"  [{attempt}/{MAX_RETRIES}] Triggering DLT pipeline: {pipeline_id}")
            trigger_resp = _api_request("POST", f"/api/2.0/pipelines/{pipeline_id}/updates", {"full_refresh": False})
            update_id = trigger_resp.get("update_id")
            if not update_id:
                raise RuntimeError(f"No update_id in response: {trigger_resp}")
            print(f"    Update started: {update_id}")

            
            deadline = time.time() + timeout_secs
            while time.time() < deadline:
                time.sleep(poll_interval_secs)
                status_resp = _api_request("GET", f"/api/2.0/pipelines/{pipeline_id}/updates/{update_id}")
                update_info = status_resp.get("update", {})
                state = update_info.get("state", "UNKNOWN")
                print(f"    DLT state: {state}")

                if state == "COMPLETED":
                    elapsed = round(time.time() - start, 1)
                    result["status"] = "SUCCESS"
                    result["duration_secs"] = elapsed
                    print(f"  ✓ DLT pipeline completed — {elapsed}s")
                    return result

                elif state in ("FAILED", "CANCELED"):
                    # Check if it's a transient error or a real failure
                    error_detail = json.dumps(update_info.get("cause", ""))
                    elapsed = round(time.time() - start, 1)
                    result["duration_secs"] = elapsed

                    if is_retryable(error_detail):
                        raise RuntimeError(f"RETRYABLE: {error_detail[:300]}")
                    else:
                        result["status"] = "FAILED"
                        result["error"] = f"DLT pipeline {state}: {error_detail[:500]}"
                        print(f"  ✗ DLT pipeline failed — non-retryable: {error_detail[:200]}")
                        return result

                # Still running (WAITING_FOR_RESOURCES, INITIALIZING, SETTING_UP_TABLES, RUNNING, etc.)

            # Timeout waiting for DLT pipeline
            elapsed = round(time.time() - start, 1)
            result["duration_secs"] = elapsed
            raise RuntimeError(f"RETRYABLE: DLT pipeline timed out after {timeout_secs}s")

        except RuntimeError as e:
            error_msg = str(e)
            if is_retryable(error_msg) or error_msg.startswith("RETRYABLE:"):
                wait_time = BASE_WAIT_SECS * (2 ** (attempt - 1))
                print(f"  ⚠ Transient DLT error on attempt {attempt}: {error_msg[:200]}")
                if attempt < MAX_RETRIES:
                    print(f"    Waiting {wait_time}s before retry...")
                    time.sleep(wait_time)
                else:
                    result["status"] = "FAILED_AFTER_RETRIES"
                    result["error"] = error_msg[:500]
                    print(f"  ✗ DLT pipeline — failed after {MAX_RETRIES} retries")
                    return result
            else:
                elapsed = round(time.time() - start, 1)
                result["status"] = "FAILED"
                result["duration_secs"] = elapsed
                result["error"] = error_msg[:500]
                print(f"  ✗ DLT pipeline — non-retryable error: {error_msg[:200]}")
                return result

        except Exception as e:
            elapsed = round(time.time() - start, 1)
            result["status"] = "FAILED"
            result["duration_secs"] = elapsed
            result["error"] = str(e)[:500]
            print(f"  ✗ DLT pipeline — unexpected error: {str(e)[:200]}")
            return result

    return result

# COMMAND ----------

# MAGIC %md
# MAGIC ## Phase Selection & Execution

# COMMAND ----------

def run_phase_notebooks(notebooks, results):
    """Run a list of notebooks sequentially. Stops on failure. Returns True if all passed."""
    for i, (nb_path, label) in enumerate(notebooks):
        step_num = len(results) + 1
        total_label = f"[Step {step_num}]"
        print(f"\n{total_label} ─────────────────────────────────────────────")
        res = run_notebook(nb_path, label)
        results.append(res)
        if res["status"] in ("FAILED", "FAILED_AFTER_RETRIES"):
            return False
    return True

def run_phase_dlt(results):
    """Run the DLT pipeline via REST API. Returns True if passed."""
    if not DLT_PIPELINE_ID:
        print("\n  ⚠ Phase 3 (DLT) selected but no pipeline ID provided.")
        print("    Set the 'dlt_pipeline_id' widget and re-run.")
        results.append({
            "notebook": "DLT Pipeline",
            "label": "DLT — full pipeline",
            "status": "SKIPPED",
            "duration_secs": 0,
            "attempts": 0,
            "error": "No pipeline ID provided",
        })
        return False
    step_num = len(results) + 1
    print(f"\n[Step {step_num}] ─────────────────────────────────────────────")
    res = run_dlt_pipeline(DLT_PIPELINE_ID)
    results.append(res)
    return res["status"] == "SUCCESS"

# COMMAND ----------

# MAGIC %md
# MAGIC ## Dependency Map
# MAGIC ```
# MAGIC Phase 1 (Setup → Bronze → Silver → Gold)
# MAGIC    ↓                        ↓
# MAGIC Phase 2 (Streaming)      Phase 3 (DLT) ← reads from Phase 1 source tables
# MAGIC    ↓                        (independent — own bronze/silver/gold)
# MAGIC Phase 4 (ML) ← reads from Phase 1 Gold tables
# MAGIC ```
# MAGIC
# MAGIC - Phase 3 (DLT) depends on Phase 1 source tables but creates its OWN tables.
# MAGIC - Phase 4 (ML) depends on Phase 1 Gold tables, NOT on DLT output.
# MAGIC - Running `all` runs: 1 → 2 → 3 → 4

# COMMAND ----------

def get_phase_order():
    """Build the ordered list of phases to run based on the widget."""
    if PHASES_INPUT == "all":
        return ["1", "2", "3", "4"]
    return [p.strip() for p in PHASES_INPUT.split(",") if p.strip()]

# COMMAND ----------

def run_pipeline():
    """Main entry point — runs selected phases and prints a summary."""
    phases = get_phase_order()
    if not phases:
        print("No phases to run. Check your 'phases' widget value.")
        return

    print(f"╔══════════════════════════════════════════════════════════════╗")
    print(f"║  Pipeline Orchestrator")
    print(f"║  Phases: {', '.join(phases)}  |  Max retries: {MAX_RETRIES}  |  Backoff: {BASE_WAIT_SECS}s")
    if "3" in phases:
        pid = DLT_PIPELINE_ID or "(not set!)"
        print(f"║  DLT Pipeline ID: {pid}")
    print(f"║  Started: {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}")
    print(f"╚══════════════════════════════════════════════════════════════╝\n")

    results = []
    pipeline_start = time.time()
    stopped = False

    phase_runners = {
        "1": ("Phase 1 — Setup + Bronze + Silver + Gold", PHASE_1_NOTEBOOKS),
        "2": ("Phase 2 — Streaming (Delta CDF)",          PHASE_2_NOTEBOOKS),
        "4": ("Phase 4 — ML (Churn Prediction)",           PHASE_4_NOTEBOOKS),
    }

    for phase in phases:
        if stopped:
            break

        if phase == "3":
            print(f"\n{'━'*65}")
            print(f"  Phase 3 — Delta Live Tables (REST API)")
            print(f"{'━'*65}")
            ok = run_phase_dlt(results)
            if not ok:
                stopped = True
                print(f"\n🛑 Pipeline stopped at Phase 3 (DLT)")
        elif phase in phase_runners:
            title, notebooks = phase_runners[phase]
            print(f"\n{'━'*65}")
            print(f"  {title}")
            print(f"{'━'*65}")
            ok = run_phase_notebooks(notebooks, results)
            if not ok:
                stopped = True
                failed = results[-1]
                print(f"\n🛑 Pipeline stopped at: {failed['label']}")
                print(f"   Reason: {failed['error'][:300]}")
        else:
            print(f"\n⚠ Unknown phase '{phase}' — skipping")

    pipeline_elapsed = round(time.time() - pipeline_start, 1)

    # -- Summary ---------------------------------------------------------------
    print(f"\n{'='*65}")
    print(f"  PIPELINE SUMMARY  —  {pipeline_elapsed}s total")
    print(f"{'='*65}")

    from pyspark.sql import Row
    summary_rows = [
        Row(
            step=i+1,
            notebook=r["notebook"],
            label=r["label"],
            status=r["status"],
            attempts=r["attempts"],
            duration_secs=r["duration_secs"],
            error=r["error"][:200] if r["error"] else "",
        )
        for i, r in enumerate(results)
    ]
    df_summary = spark.createDataFrame(summary_rows)
    df_summary.display()

    # Final counts
    succeeded = [r for r in results if r["status"] == "SUCCESS"]
    failed    = [r for r in results if r["status"].startswith("FAILED")]
    skipped   = [r for r in results if r["status"] == "SKIPPED"]

    print(f"\n  ✓ Succeeded: {len(succeeded)}")
    print(f"  ✗ Failed:    {len(failed)}")
    if skipped:
        print(f"  ⊘ Skipped:   {len(skipped)}")
    print(f"  Total time:  {pipeline_elapsed}s")

    if failed:
        print(f"\n  ⚠ First failure: {failed[0]['label']}")
        print(f"    Error: {failed[0]['error'][:300]}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Run

# COMMAND ----------

run_pipeline()
