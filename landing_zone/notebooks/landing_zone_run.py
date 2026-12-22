# Databricks notebook source
# MAGIC %md
# MAGIC # Landing zone run
# MAGIC
# MAGIC This notebook reads the YAML config and runs the landing pipeline. Paths come
# MAGIC from validated configuration. It does not create sample files.

# COMMAND ----------

dbutils.widgets.text("config_path", "landing_config.yaml", "Config path")
dbutils.widgets.text("src_path", "", "Repo src path if the wheel is not installed")

CONFIG_PATH = dbutils.widgets.get("config_path").strip() or "landing_config.yaml"
SRC_PATH = dbutils.widgets.get("src_path").strip()

# COMMAND ----------

import json
import sys
from pathlib import Path

if SRC_PATH:
    sys.path.insert(0, SRC_PATH)

from landing_zone.config import load_config
from landing_zone.logging_setup import configure_logging
from landing_zone.pipeline import run_from_yaml
from landing_zone.sanitizer import sanitize_sensitive_data

configure_logging("INFO")
config = load_config(CONFIG_PATH)

print("config:", CONFIG_PATH)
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

report = run_from_yaml(CONFIG_PATH, fail_fast=True)
summary = report.to_dict(include_items=False)
print(json.dumps(summary, indent=2))
if report.failed or report.conflicts:
    raise RuntimeError("Landing pipeline did not complete cleanly; see the summary above")

display(spark.createDataFrame([item.to_dict() for item in report.items]))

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
