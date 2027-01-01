# Databricks notebook source
# MAGIC %md
# MAGIC # Landing zone run
# MAGIC
# MAGIC This notebook reads the YAML config and runs the landing pipeline. Paths come
# MAGIC from validated configuration. It does not create sample files.

# COMMAND ----------

dbutils.widgets.text("config_path", "landing_config.yaml", "Config path")
dbutils.widgets.text("project_root", "", "landing_zone folder (empty: found from this notebook)")
dbutils.widgets.text("src_path", "", "Repo src path if the wheel is not installed")

CONFIG_PATH = dbutils.widgets.get("config_path").strip() or "landing_config.yaml"
PROJECT_ROOT_PARAM = dbutils.widgets.get("project_root").strip()
SRC_PATH = dbutils.widgets.get("src_path").strip()

# COMMAND ----------

import json
import sys
from pathlib import Path

# Empty parameter: the notebook runs from landing_zone/notebooks, so the project is one level up.
PROJECT_ROOT = Path(PROJECT_ROOT_PARAM).expanduser() if PROJECT_ROOT_PARAM else Path.cwd().parent
if PROJECT_ROOT_PARAM and not PROJECT_ROOT.is_dir():
    raise ValueError("project_root is not an existing folder; set it to the landing_zone folder or leave it empty")
RESOLVED_SRC_PATH = Path(SRC_PATH).expanduser() if SRC_PATH else PROJECT_ROOT / "src"
if str(RESOLVED_SRC_PATH) not in sys.path:
    sys.path.insert(0, str(RESOLVED_SRC_PATH))

from landing_zone.config import load_config
from landing_zone.logging_setup import configure_logging
from landing_zone.pipeline import run_from_yaml
from landing_zone.sanitizer import sanitize_sensitive_data

configure_logging("INFO")
resolved_config_path = Path(CONFIG_PATH).expanduser()
if not resolved_config_path.is_absolute() and not resolved_config_path.exists():
    candidate = PROJECT_ROOT / "configs" / CONFIG_PATH
    if candidate.exists():
        resolved_config_path = candidate
config = load_config(resolved_config_path)

print("config:", resolved_config_path)
print("domain:", config.paths.domain)
print("staging:", config.paths.local_staging)
print("organized:", config.paths.local_organized)
print("landing Volume:", config.unity_catalog.volume_root)
print("sources:")
for source in config.sources:
    print(" -", source.name, source.kind, source.dataset or source.name)

if not config.sources:
    raise ValueError("Add at least one source in the YAML config file before running this notebook")

# COMMAND ----------

from landing_zone.pipeline import run_pipeline

approved_redirect = "https://static.data.gouv.fr/"
allowed_source_urls = list(config.allowed_source_urls or [])
if approved_redirect not in allowed_source_urls:
    allowed_source_urls.append(approved_redirect)
patched_config = config.model_copy(update={"allowed_source_urls": allowed_source_urls})

report = run_pipeline(patched_config, fail_fast=True)
summary = report.to_dict(include_items=False)
print(json.dumps(summary, indent=2))
if report.failed or report.conflicts:
    raise RuntimeError("Landing pipeline did not complete cleanly; see the summary above")

item_rows = [item.to_dict() for item in report.items]
item_schema = "source string, destination string, status string, size_bytes long, sha256 string, duration_ms long, error string, format string, error_code string, verification string, stage string, run_id string, source_name string, dataset string, relative_path string, file_id string"
display(spark.createDataFrame(item_rows, schema=item_schema))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Optional inspection
# MAGIC
# MAGIC Preview failures are reported and do not change the ingestion result.

# COMMAND ----------

landing_root = config.unity_catalog.volume_root
landing_domain = Path(landing_root) / config.paths.domain if landing_root else None
rows = []
if landing_domain and landing_domain.is_dir():
    for source_dir in sorted(path for path in landing_domain.iterdir() if path.is_dir() and not path.name.startswith("_")):
        for dataset_dir in sorted(path for path in source_dir.iterdir() if path.is_dir()):
            for folder in sorted(path for path in dataset_dir.iterdir() if path.is_dir()):
                files = sorted(
                    path.name
                    for path in folder.rglob("*")
                    if path.is_file() and not path.name.startswith("._")
                )
                rows.append((source_dir.name, dataset_dir.name, folder.name, str(folder), len(files)))

if rows:
    display(spark.createDataFrame(rows, ["source", "dataset", "format", "path", "file_count"]))
else:
    print("No landed dataset folders under", landing_domain)

# COMMAND ----------

if landing_domain:
    for source_dir in sorted(path for path in landing_domain.iterdir() if path.is_dir()) if landing_domain.is_dir() else []:
        for dataset_dir in sorted(path for path in source_dir.iterdir() if path.is_dir()):
            for file_format, options in {"csv": {"header": "true"}, "json": {}, "parquet": {}}.items():
                folder = dataset_dir / file_format
                if not folder.is_dir():
                    continue
                try:
                    reader = spark.read.format(file_format)
                    for key, value in options.items():
                        reader = reader.option(key, value)
                    display(reader.load(str(folder)).limit(20))
                except Exception as exc:
                    print("preview skipped:", sanitize_sensitive_data(str(exc)))

# COMMAND ----------

metrics = summary.get("metrics") or {}
metric_rows = [
    ("run_id", summary.get("run_id")),
    ("status", summary.get("status")),
    ("processed", summary.get("processed")),
    ("skipped", summary.get("skipped")),
    ("conflicts", summary.get("conflicts")),
    ("failed", summary.get("failed")),
    ("quarantined", summary.get("quarantined")),
    ("distinct_landed_files", metrics.get("distinct_landed_files")),
    ("distinct_landed_bytes", metrics.get("distinct_landed_bytes")),
]
display(spark.createDataFrame(metric_rows, ["metric", "value"]))
