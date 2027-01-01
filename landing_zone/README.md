# Generic Databricks Bronze Ingestion Engine v2

A configuration-driven adapter around native Databricks readers that lands source data in
Unity Catalog managed Delta tables: Bronze only, append only, source faithful. It adds
technical lineage and row-level quality annotations, and never transforms, deduplicates,
merges or applies CDC.

The authoritative specification is `cursor_prompt.md`; the configuration contract is
`config/config.yaml` (contract v2).

## Status

| Phase | Scope | Status |
|---|---|---|
| 01 | Strict configuration contract, deployment policy, security controls | Approved |
| 02a | CSV Auto Loader | Approved on classic compute; see `docs/baselines/phase02a.md` |
| 02b.1 | JSON Auto Loader | Approved on classic compute; see `docs/phase02b/json_milestone.md` |
| 02b.2 | Parquet Auto Loader | Approved on classic compute; see `docs/phase02b/capability_matrix.md` |
| 02b.3 | ORC Auto Loader | Deferred: explicit schema loading is a future milestone |
| 02b.4a | Standard Delta streaming | Approved on classic compute; tag `phase-02b-delta-stream` |
| 02b.4b | Delta change data feed | Approved on classic compute; tag `phase-02b-delta-cdf` |
| 02b | Spark Batch, Excel | Deferred; see `docs/phase02b/capability_matrix.md` |
| 03 | Native technical quality | Approved on classic compute; tag `phase-03-native-quality` |

Serverless validation is still outstanding: serverless workflows are disabled in the DEV
workspace, and classic results do not establish serverless compatibility. The Bronze
reader set is frozen at tag `phase-03-native-quality`.

## Operational boundaries

These stay with the operator. The engine does not add a lock, a commit registry, or a
replay protocol.

- Run one active writer per flow. The bundle setting `max_concurrent_runs: 1` covers
  only that job.
- Keep the checkpoint, the identity marker and the target together. Restoring one
  without the other is unsafe. If the target and the checkpoint are both lost, a
  later run may reread the source. That reread can be incomplete when landing files
  or source history have expired. It is an operational limitation, not a recovery feature.
- Landing files, Delta history and CDF history expire outside this engine. A lost
  source history cannot always be rebuilt. `failOnDataLoss` stays true.
- Hive-style `key=value` directories are still subject to Auto Loader partition
  inference. Do not use that layout until it has been observed on DBR.
- Recovery from a crash between the Delta commit and the checkpoint commit is
  unverified.
- Do not deploy the serverless bundle until workspace workflows are available and a
  serverless run is approved.

## Capability matrix

Only enabled combinations pass configuration validation; everything else is rejected with
`capability_not_enabled` and a reason.

| Source | Format | Reader | Status | Schema policy |
|---|---|---|---|---|
| files | csv | auto_loader | Enabled (validated, classic) | infer; new columns rescue/fail; type mismatch rescue; malformed preserve/fail |
| files | json | auto_loader | Enabled (validated, classic) | infer; new columns rescue/fail; type mismatch rescue; malformed preserve/fail; strict JSON defaults |
| files | parquet | auto_loader | Enabled (validated, classic) | infer; new columns rescue/fail; type mismatch rescue; malformed fail |
| files | orc | auto_loader | Deferred: explicit schema loading is a future milestone | — |
| delta_table | delta | delta_stream | Enabled. Append-only by default; change data feed is opt-in and does not apply changes | source; new columns fail; type mismatch fail; no malformed action |
| files | any | spark_batch | Deferred: needs an approved idempotence contract | — |

A quarantine view is optional and diagnostic. DEV policy still allows only `none`.
DQX, physical quarantine and business transformations are not enabled.

## Repository layout

| Path | Contents |
|---|---|
| `src/bronze_engine/` | The engine package (built as a wheel) |
| `tests/` | Local unit tests; `test_spark_local.py` needs Java and runs on local Spark |
| `integration/` | Databricks integration suite, submission builder and `submit.sh` |
| `deploy/dev/` | DEV deployment policy and tables configuration |
| `databricks.yml` | Bundle definition (serverless job; validated, not deployed) |
| `config/` | Contract template and policy template (placeholders are rejected on purpose) |
| `docs/baselines/` | Approved baselines with versions and evidence index |
| `evidence/` | Integration reports from approved runs |
| `src/landing_zone/` | ADLS Gen2 landing-zone utility (download, organize, upload) |
| `landing_config.example.yaml` | Sample landing-zone configuration for `abfss://` and UC Volumes |
| `examples/` | Auto Loader example, Lakeflow Job snippet, and Databricks usage demo notebook |
| `docs/landing-zone-beginner-guide.md` | Beginner end-to-end landing-zone walkthrough and sales use case |
| `docs/landing-zone-documentation.md` | Landing-zone configuration, CLI, and operations reference |
| `legacy/` | The superseded v1 prototype and the original S3 scripts, kept for reference only |

Engine modules: `config.py` (contract, capabilities, resolution), `security.py` (YAML
loading, paths, options, policy), `readers.py` (Auto Loader options), `quality.py` (row
annotation and metrics), `writers.py` (target creation, verification, streaming write),
`state.py` (checkpoint identity guard), `bronze_factory.py` (entry point `bronze-ingest`).

## First ingestion

Use classic DBR 18.3. The checked-in shape is `deploy/dev/tables.yaml`: one CSV flow,
`available_now`, inferred schema, quarantine `none`, and a landing path under the
policy root `/Volumes/main_dev/landing/input`. Point `path` at the real landing
directory, keep the source path inside `deploy/dev/policy.yaml`, and run one
`bronze-ingest` invocation at a time. Build the wheel from tag `phase-03-native-quality`.
Do not deploy `databricks.yml` while serverless workflows are disabled.

## Running

Local tests (Python 3.12, uv):

```bash
uv sync --group dev --group spark
uv run pytest
uv run ruff check src tests integration
```

Ingestion entry point (normally a Lakeflow Jobs task):

```bash
bronze-ingest --config tables.yaml --policy policy.yaml --run-id <orchestrator run id>
```

Integration suite on classic compute (an ephemeral single-node cluster per submission):

```bash
export DATABRICKS_CONFIG_PROFILE=<profile> CLASSIC_NODE_TYPE=Standard_D4s_v3
integration/submit.sh classic <tag>m --suite main
integration/submit.sh classic <tag>f --suite expected_failures
integration/submit.sh classic <tag>js --suite json_main
integration/submit.sh classic <tag>jf --suite json_expected_failures
integration/submit.sh classic <tag>pm --suite parquet_main
integration/submit.sh classic <tag>pf --suite parquet_expected_failures
integration/submit.sh classic <tag>dm --suite delta_main
integration/submit.sh classic <tag>df --suite delta_expected_failures
integration/submit.sh classic <tag>cm --suite cdf_main
integration/submit.sh classic <tag>cf --suite cdf_expected_failures
```

Each submission uses its own tag; resources are cleaned up when its suite passes and kept
for inspection when it fails. Reports are always kept under
`/Volumes/main_dev/ops/manifests/_integration/<tag>/`.

## Security

- Configuration and policy YAML are parsed strictly; secrets, placeholders and values never
  appear in errors or logs.
- Source paths, tables, state and artifact roots are authorized by the deployment policy.
- Reader options are allow-listed per environment; engine-managed, credential-like and
  notification options are refused. Auto Loader always uses directory listing.
- The engine grants nothing and changes no ownership.

## Landing zone (ADLS Gen2)

Start with [docs/landing-zone-beginner-guide.md](docs/landing-zone-beginner-guide.md).
The field reference is [docs/landing-zone-documentation.md](docs/landing-zone-documentation.md).

The `landing_zone` package replaces the legacy S3 scripts in `legacy/s3_scripts/`. It
fetches files from a filesystem, ADLS, or HTTP API, groups them by format, and lands them for Auto Loader:

```
<landing_root>/<domain>/<source>/<dataset>/<format>/<relative_file_path>
```

Supported formats: `csv`, `json`, `parquet`, `orc`, `xml`, `excel`, `sql`. Other
accepted files, including valid ZIP archives, go to `<format>/other/` unless they
fail validation. Rejected files go to quarantine.

### Setup

```bash
uv sync --group dev --extra landing
cp landing_config.example.yaml landing_config.yaml
# edit account, filesystem, Volume, and prefixes; never put secrets in the file
az login   # or use a managed identity / service principal environment variables
```

`DefaultAzureCredential` is used for Managed Identity, service principal OAuth
(`AZURE_CLIENT_ID`, `AZURE_TENANT_ID`, `AZURE_CLIENT_SECRET`), and Azure CLI. The job
identity needs Storage Blob Data Contributor on the landing filesystem.

### Notebook

1. Copy `landing_config.example.yaml` to `landing_config.yaml`.
2. Add your own filesystem path, ADLS prefix, or API URL under `sources`.
3. Import `notebooks/landing_zone_run.py` in Databricks and set the **Config path** widget.
4. Leave `project_root` empty when the notebook runs from this repo folder. Otherwise set it to the
   full path of the `landing_zone` folder. Pass it as a parameter; do not write it in the notebook.

The notebook reads the YAML and runs fetch, organize, and land. It does not create sample files.

Uploads use a hidden `._tmp_<filename>` object and rename it after the bytes and SHA-256
metadata are written, so Auto Loader does not ingest half-written files. Re-runs skip
identical size and hash matches. Conflict policy is `--on-conflict {skip,fail,overwrite,versioned}`.

### Databricks

Point Bronze Auto Loader at the format folder, for example
`/Volumes/main_dev/landing/input/sales/<source>/<dataset>/csv`. `deploy/dev/tables.yaml` currently reads
`/Volumes/main_dev/landing/input/sales/orders`; update that path when you switch a flow
onto the format-segregated layout. See `examples/autoloader_to_uc_volume.py` and
`notebooks/landing_zone_run.py`, and `examples/landing_zone_job.job.yml`. Choose a
Databricks CLI profile explicitly before any bundle validate or deploy. The landing job
snippet runs the notebook on serverless STANDARD compute.
