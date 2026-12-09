# NRP ClickHouse Accounting Pipeline

Production-grade Python ETL pipeline to pull Kubernetes usage metrics from Prometheus/Thanos and build daily accounting datasets in ClickHouse.

## High-Cardinality Design

The pipeline writes three usage tables:

1. `cluster_pod_usage_daily` (high cardinality)
2. `cluster_namespace_usage_daily` (low cardinality, accounting totals)
3. `llm_token_usage_daily` (daily LLM token detail)

`cluster_pod_usage_daily` stores `pod_uid`, `pod_name`, and `pod_hash` (`CityHash64`) so large pod-cardinality workloads remain query-efficient while retaining Kubernetes pod identity and a debug-friendly raw pod identifier.
The Kubernetes infrastructure usage tables include a `node` dimension so namespace-level summaries can be broken down by the node where jobs ran.
GPU usage rows also retain the source resource label in `raw_resource` and the resolved DCGM model in `gpu_model_name` so queries can filter, group, and audit GPU model attribution.
`llm_token_usage_daily` stores token-level daily totals from the Envoy AI gateway Prometheus metric and also feeds synthetic namespace-level `llm` rows into `cluster_namespace_usage_daily`.
The ETL also maintains a namespace dimension table populated from `portal.nrp.ai`.

## Table Architecture

### `cluster_pod_usage_daily` (high cardinality)

- Purpose: detailed per-pod accounting rows
- Engine: `MergeTree`
- Partition: `toYYYYMM(date)`
- Order key: `(date, namespace, node, resource, raw_resource, gpu_model_name, pod_hash, pod_uid)`

Columns:

- `date Date`
- `namespace LowCardinality(String)`
- `created_by LowCardinality(String)`
- `node LowCardinality(String)`
- `pod_hash UInt64`
- `pod_uid String`
- `pod_name String`
- `resource LowCardinality(String)`
- `raw_resource LowCardinality(String)`
- `gpu_model_name LowCardinality(String)`
- `usage Decimal64(6)`
- `unit LowCardinality(String)`

### `cluster_namespace_usage_daily` (low cardinality summary)

- Purpose: namespace-level accounting summary (rolled up from pod rows plus synthetic namespace-level LLM token totals)
- Engine: `SummingMergeTree`
- Partition: `toYYYYMM(date)`
- Order key: `(date, namespace, created_by, node, resource, raw_resource, gpu_model_name, unit)`

Columns:

- `date Date`
- `namespace LowCardinality(String)`
- `created_by LowCardinality(String)`
- `node LowCardinality(String)`
- `resource LowCardinality(String)`
- `raw_resource LowCardinality(String)`
- `gpu_model_name LowCardinality(String)`
- `usage Decimal64(6)`
- `unit LowCardinality(String)`

### `llm_token_usage_daily` (LLM token detail)

- Purpose: namespace/token/model/token-type daily LLM accounting rows from the AI gateway
- Engine: `MergeTree`
- Partition: `toYYYYMM(date)`
- Order key: `(date, namespace, token_alias, model, token_type)`

Columns:

- `date Date`
- `namespace LowCardinality(String)`
- `token_alias LowCardinality(String)`
- `model LowCardinality(String)`
- `token_type LowCardinality(String)`
- `tokens_used Decimal64(6)`

### `node_institution_mapping` (dimension table)

- Purpose: lookup table for joining node hostname to institution
- Engine: `MergeTree`
- Order key: `node`

Columns:

- `node String`
- `institution_name LowCardinality(String)`

### `namespace_metadata_mapping` (dimension table)

- Purpose: lookup table for joining namespace usage to current namespace metadata from `portal.nrp.ai`
- Engine: `MergeTree`
- Order key: `namespace`
- Free-form fields like `Description` are intentionally omitted

Columns:

- `namespace String`
- `pi LowCardinality(String)`
- `institution LowCardinality(String)`
- `admins String`
- `user_institutions String`
- `updated_at DateTime`
- `commercial Bool DEFAULT false`

## What Data Goes Where

- Source metric: `kube_pod_container_resource_requests`, restricted to pods in the `Running` phase (kube-state-metrics also exports requests for Pending/Succeeded/Failed pod objects, which must not be billed)
- Daily query method: `sum_over_time((kube_pod_container_resource_requests * on(namespace, pod) group_left() max by(namespace, pod) (kube_pod_status_phase{phase="Running"} == 1))[1d:5m]@end_ts)`
- User attribution source: `max_over_time(kube_pod_annotations[1d:5m]@end_ts)` joined locally by namespace, pod, and UID
- GPU model attribution source: `max_over_time(DCGM_FI_DEV_GPU_UTIL{modelName!=""}[1d:5m]@end_ts)` joined locally by namespace, pod, and container; if that direct match is absent, the ETL falls back to a single-model DCGM `Hostname == node`, then the node's `nvidia.com/gpu.product` label from `max_over_time((max by(node, label_nvidia_com_gpu_product) (kube_node_labels{label_nvidia_com_gpu_product!=""}))[1d:5m]@end_ts)` (rewritten to the DCGM spelling, e.g. `NVIDIA-RTX-A6000` -> `NVIDIA RTX A6000`; this is what names Kata GPU pods, which request the generic `nvidia.com/pgpu` on nodes without host DCGM), then typed `raw_resource`, then `unknown`
- LLM source metric: `gen_ai_client_token_usage_sum`
- LLM daily query method: `sum(increase(gen_ai_client_token_usage_sum[1d]@end_ts)) by (team_id, token_alias, gen_ai_original_model, gen_ai_token_type)`
- Resource normalization:
  - `amd_com_xilinx* -> fpga`
  - `cpu -> cpu`
  - `nvidia_com* -> gpu`
  - `*_memory` extended resources, such as `nvidia_com_gpu_memory`, are ignored
  - `llm -> llm`
  - `memory -> memory`
  - `ephemeral_storage -> storage`
  - everything else -> `other`
- Unit mapping:
  - `cpu -> cpu_core_hours`
  - `gpu -> gpu_hours`
  - `fpga -> fpga_hours`
  - `llm -> tokens`
  - `memory -> memory_gb_hours`
  - `storage -> storage_gb_hours`
  - `network -> network_gb`
  - `wall -> wall_hours`
  - `other -> other`
- `resource='wall'` is pod wall time in hours, sourced from `kube_pod_status_phase{phase="Running"}`. It is not a billable resource: it is the denominator that converts core-hours and gpu-hours back into the device counts a pod held, which the XDMod uploader needs. Because it shares the `usage` column with billable resources, always filter or group by `resource` when summing.

Row placement:

- `cluster_pod_usage_daily`: one row per `(date, namespace, created_by, node, pod_uid, pod_name, resource, raw_resource, gpu_model_name, unit)` with `pod_hash` derived from `pod_name`.
- `cluster_namespace_usage_daily`: sum of pod usage grouped by `(date, namespace, created_by, node, resource, raw_resource, gpu_model_name, unit)`.
- `llm_token_usage_daily`: one row per `(date, namespace, token_alias, model, token_type)` with `tokens_used` from the AI gateway Prometheus counter increase.
- `cluster_namespace_usage_daily` also receives one synthetic LLM row per `(date, namespace)` with `resource='llm'`, `raw_resource='llm'`, `gpu_model_name='not_applicable'`, `unit='tokens'`, `created_by='llm-gateway'`, and `node='llm-gateway'`.

Idempotency behavior:

- For each processing date, ETL deletes existing rows for that date from all usage tables, then inserts fresh aggregates.

## Install

```bash
python3 -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt
```

## Environment

```bash
export PROMETHEUS_URL="https://thanos.example.org"
export PORTAL_RPC_URL="https://portal.nrp.ai/rpc"
export CLICKHOUSE_HOST="clickhouse.example.org"   # or clickhouse.example.org:28394
export CLICKHOUSE_USER="default"
export CLICKHOUSE_PASSWORD="..."
export CLICKHOUSE_DATABASE="accounting"
export CLICKHOUSE_CLUSTER="aime"          # enables ON CLUSTER DDL + Replicated* engines; leave empty for single-node
export MAX_QUERY_WORKERS=8
export QUERY_STEP="1h"
export RETRY_LIMIT=4
export PORTAL_TIMEOUT_SECONDS=60
export INSTITUTION_CSV_URL="https://raw.githubusercontent.com/djw8605/nrp-ror-labeler/refs/heads/main/node-institution.csv"
export XDMOD_ENDPOINT="https://data.ccr.xdmod.org/resource-manager-logs"
export XDMOD_AUTH_HEADER="Authorization"
export XDMOD_AUTH_VALUE="Bearer ..."
```

`CLICKHOUSE_HOST` supports `host` or `host:port`. If a port is embedded in `CLICKHOUSE_HOST`, it takes precedence over `CLICKHOUSE_PORT`.

`CLICKHOUSE_CLUSTER` is the cluster name from `system.clusters` (`aime` in production). When set, `ensure_schema` issues `CREATE`/`ALTER`/`RENAME` as `ON CLUSTER` and creates tables with `Replicated*` engines so data is replicated across both replicas. Leave it empty for a single-node ClickHouse with no Keeper. For HA, point `CLICKHOUSE_HOST` at the operator's load-balanced cluster service (`clickhouse-access-accounting.clickhouse.svc.cluster.local`) rather than an individual replica pod.

## Kubernetes (Kustomize)

ClickHouse is intentionally not deployed here. These manifests deploy the ETL/backfill pipeline plus MCP and OpenAPI query services.

Apply production overlay:

```bash
kubectl apply -k k8s/overlays/prod
```

GitOps deployment overlay:

```bash
kubectl kustomize apps/nrp-clickhouse/overlays/dev
```

Argo CD application:

```bash
kubectl apply -f argocd/application-nrp-clickhouse-dev.yaml
```

The Argo application watches this repo at `apps/nrp-clickhouse/overlays/dev`. A push to `main` runs `.github/workflows/build-and-push.yml`, builds and publishes `ghcr.io/djw8605/nrp-clickhouse:sha-<commit>`, updates that immutable tag in the overlay with `kustomize edit set image`, and commits the kustomization change back to `main`. Argo then sees the Git change and reconciles the deployment.

Files to customize before apply:

- `k8s/base/secret.yaml`: set `CLICKHOUSE_HOST`, `CLICKHOUSE_USER`, `CLICKHOUSE_PASSWORD`, `XDMOD_ENDPOINT`, and optional XDMod auth values
- `k8s/overlays/prod/kustomization.yaml`: set your pipeline image name/tag
- `apps/nrp-clickhouse/overlays/dev/kustomization.yaml`: GitOps overlay watched by Argo CD; the image tag is updated by GitHub Actions
- `apps/nrp-clickhouse/overlays/dev/sealed-secret.yaml`: encrypted ClickHouse credentials for the `access-accounting` namespace (the `aime` writer user)
- `apps/nrp-clickhouse/overlays/dev/sealed-secret-ch-readonly-creds.yaml`: encrypted password for the read-only `accounting_ro` user (see [ClickHouse Users](#clickhouse-users))
- `k8s/base/configmap.yaml`: adjust Prometheus URL, portal URL, XDMod upload limits, and runtime tuning values

Deployed components:

- `CronJob/nrp-accounting-etl`: daily accounting ETL
- `CronJob/nrp-accounting-xdmod-upload`: daily XDMod upload, separate from ETL so XDMod failures do not affect ClickHouse ingestion
- `CronJob/nrp-accounting-backup`: daily ClickHouse backup at 10:00 UTC — dumps all tables in the `access_accounting` database to GCS via rclone using a Google service account; see [k8s/base/cronjob-backup.yaml](k8s/base/cronjob-backup.yaml)
- `Deployment/nrp-accounting-mcp`: read-only MCP server over streamable HTTP
- `Deployment/nrp-accounting-openapi`: OpenAPI bridge for Open WebUI and other OpenAPI clients
- `Service/nrp-accounting-mcp`: cluster-internal service on port `8000`
- `Service/nrp-accounting-openapi`: cluster-internal service on port `8000`
- `Ingress/nrp-accounting-mcp`: external HAProxy ingress for `https://nrp-accounting-mcp.nrp-nautilus.io/`
- `NetworkPolicy/nrp-accounting-*`: default-deny for this repo's pods, plus the flows each one needs (see below)

Network policies:

[k8s/base/networkpolicy.yaml](k8s/base/networkpolicy.yaml) selects only pods with `app.kubernetes.io/part-of: nrp-accounting`, so other workloads in the namespace are unaffected. Every pod from `k8s/base` gets that label through the kustomization's `labels` with `includeTemplates`; the standalone backfill Jobs set it themselves.

| Component | Ingress | Egress |
|---|---|---|
| `mcp`, `openapi` | HAProxy ingress pods, port 8000 | ClickHouse 8123 |
| `etl`, `xdmod-upload`, `backfill`, `pod-name-backfill` | none | ClickHouse 8123; HTTPS 443 to public addresses (Thanos and portal through the NRP ingress, GitHub raw, XDMoD) |
| `backup` | none | ClickHouse 9000; HTTPS 443 to public addresses (GCS) |

All of them can reach DNS. The query servers face the internet, so they cannot reach anything except ClickHouse. A new workload gets no traffic until it is added to `networkpolicy.yaml`. If it talks to ClickHouse, add it to the `clickhouse-server` ingress in [k8s/clickhouse-networkpolicies.yaml](k8s/clickhouse-networkpolicies.yaml) too. `tests/test_network_policies.py` fails when the two files disagree.

The provided ingress follows the NRP HAProxy pattern:

- `ingressClassName: haproxy`
- host `nrp-accounting-mcp.nrp-nautilus.io`
- TLS enabled for that host
- root path `/` routed to the native MCP service
- path `/openapi` routed to the OpenAPI bridge service
- FastMCP DNS rebinding protection configured to allow that public host

If you want a different public subdomain, update the `host` value in [ingress-mcp.yaml](/Users/derekweitzel/git/nrp-clickhouse/k8s/base/ingress-mcp.yaml) or patch it in an overlay before applying.

Image pull behavior:

- Base manifests use `:latest` as a local/default tag.
- The GitOps overlay pins an immutable `sha-<commit>` tag so Argo CD gets a concrete desired-state change on every `main` deployment.
- ETL, XDMod upload, MCP, and OpenAPI workloads use `imagePullPolicy: Always`.

MCP transport security:

- The Python MCP SDK validates `Host` and `Origin` headers when DNS rebinding protection is enabled.
- The Kubernetes config sets `MCP_ALLOWED_HOSTS` and `MCP_ALLOWED_ORIGINS` so the public NRP ingress hostname is accepted.
- If you change the ingress host, update those config values to match or the server will return `421 Invalid Host header`.

Run a one-time backfill job:

1. Edit the date range in `k8s/backfill/backfill-job.yaml`
2. Apply:

```bash
kubectl apply -k k8s/backfill
```

Run the pod-name reingestion backfill:

```bash
kubectl apply -k k8s/pod-name-backfill
```

This job runs `python backfill.py --force` for the date range in [k8s/pod-name-backfill/backfill-job.yaml](/Users/derekweitzel/git/nrp-clickhouse/k8s/pod-name-backfill/backfill-job.yaml). Forced backfills rewrite both pod-level and namespace-level daily rows for each date.

## Run Daily ETL

```bash
python etl.py --date 2026-03-13
```

Each ETL run also queries `portal.nrp.ai` and syncs `namespace_metadata_mapping`.
Namespaces observed in usage data but missing from the portal response are inserted with `Unknown` metadata so the mapping table still covers observed usage.

Options:

- `--skip-existing`: skip date if already ingested
- `--force`: reprocess date even if already ingested
- `--test`: run full aggregation pipeline from mock Prometheus JSON only
- `--mock-file /path/to/mock.json`: override default test payload file

## Upload Daily XDMod Usage

```bash
python xdmod_upload.py --date 2026-03-13
```

The XDMod uploader reads already-ingested `cluster_pod_usage_daily` rows from ClickHouse, joins `namespace_metadata_mapping` for the namespace institution, and uploads one JSON array of daily pod records to `XDMOD_ENDPOINT` as a multipart file named `nrp-usage-<date>.json` (the `file` field, as XDMod's resource-manager-logs endpoint expects). `XDMOD_AUTH_HEADER`/`XDMOD_AUTH_VALUE` carry the bearer token.

Each record separates device counts from device hours: `CPU` and `GPU` are the devices the pod held, computed as `CPUHours / WallHours` and `GPUHours / WallHours`, while `CPUHours` and `GPUHours` are the core-hours and gpu-hours stored in ClickHouse. `WallHours` comes from `resource='wall'`. `GPUType` is the pod's GPU model, or `mixed` when a pod spans several; `CPUType` is always empty because no CPU model data is collected. `FPGA` is the device count, divided out of the stored resource-hours the same way as `CPU` and `GPU`. `Mem` and `Storage` are the bytes allocated: the stored gb-hours divided by `WallHours` and converted back to bytes (1 GB = 10^9, matching the ETL's own conversion), rounded to a whole byte so XDMod can render whatever unit it prefers. A pod that requested nothing reports `0`. `NumberOfContainers` is always `1`. `Account` is the bare ACCESS allocation for ACCESS namespaces (`nrp-agr260006` → `agr260006`, matched as `nrp-` plus three letters and six digits) and `nrp-<namespace>` for everything else (`unl-weitzel` → `nrp-unl-weitzel`), so non-ACCESS accounts can never collide with an allocation name.

Dates ingested before 2026-07-28 have no `wall` rows. The uploader falls back to a 24-hour day for those and logs `xdmod_upload_wall_hours_missing` with the date and affected pod count, so `CPU` and `GPU` read as an average over the day rather than a true count until the date is re-run with `etl.py --force`. The whole day goes up as a single request, retried per `XDMOD_UPLOAD_RETRY_LIMIT` with exponential backoff.

The Kubernetes uploader is intentionally a separate CronJob from `nrp-accounting-etl`, scheduled later in the morning. Its success or failure does not change Prometheus-to-ClickHouse ingestion.

Options:

- `--dry-run`: print the XDMod payload without sending it
- `--require-data`: fail when no ClickHouse pod usage exists for the date

## Backfill

```bash
python backfill.py --start 2025-01-01 --end 2025-02-01
```

Backfill runs dates sequentially and is safe to restart.
If you are enabling LLM accounting on a ClickHouse database that already has historical namespace usage rows, rerun historical dates with `--force` so `llm_token_usage_daily` and namespace-level `llm` totals are populated for those days.
If you are enabling GPU model attribution on historical data, rerun historical dates with `--force` so pod and namespace rows are rewritten with `gpu_model_name` where DCGM/Thanos history has coverage.

## MCP Server

This repo also includes a read-only MCP server for querying accounting usage from ClickHouse, plus an OpenAPI-compatible bridge for Open WebUI-style tool servers.

Run over stdio:

```bash
python3 -m nrp_accounting_pipeline.mcp_server
```

Run over streamable HTTP:

```bash
python3 -m nrp_accounting_pipeline.mcp_server --transport streamable-http --host 0.0.0.0 --port 8000
```

Run as an OpenAPI-compatible server with `mcpo`:

```bash
mcpo --host 0.0.0.0 --port 8000 --root-path /openapi -- python3 -m nrp_accounting_pipeline.mcp_server
```

This exposes OpenAPI docs at `http://localhost:8000/openapi/docs`. The usage data is public, so the bridge runs without an API key, matching the unauthenticated MCP endpoint.

Available tools:

- `get_latest_data_date`: most recent ingested accounting date
- `list_active_namespaces`: namespaces with observed usage in a date window, defaulting to the last 30 days
- `list_filter_values`: discover distinct namespaces, institutions, nodes, resources, and other values observed in usage rows for the filtered date range
- `list_llm_filter_values`: discover distinct namespaces, token aliases, models, and token types observed in daily LLM rows
- `top_resource_consumers`: top namespaces, institutions, commercial flags, or nodes for one resource
- `get_usage_timeseries`: daily trend for one namespace, institution, commercial flag, node, or node-institution
- `get_namespace_summary`: latest or date-bounded namespace summary by resource
- `get_namespace_daily_trend`: namespace trend view, defaulting to the last 30 days
- `get_namespace_llm_summary`: latest or date-bounded namespace LLM summary by token alias, model, and token type
- `get_namespace_llm_daily_trend`: namespace LLM token trend, defaulting to the last 30 days
- `top_nodes_for_namespace`: top nodes for one namespace and one resource
- `get_namespace_details`: namespace metadata, latest summary, recent trend, and top nodes
- `query_resource_usage`: flexible escape hatch for custom aggregations
- `query_llm_token_usage`: flexible escape hatch for token/model/type LLM aggregations

Supported filters:

- `namespace`: one namespace or a list of namespaces
- `institution`: namespace institution from `namespace_metadata_mapping`
- `node`: one node name or a list of node names
- `node_regex`: ClickHouse regex matched against `node`
- `node_institution`: institution from `node_institution_mapping`
- `resource`: normalized resource name such as `cpu`, `gpu`, `memory`, `storage`, `fpga`, `network`, or `llm`
- `raw_resource`: original source resource label such as `nvidia_com_gpu`, `nvidia_com_a100`, `cpu`, or `memory`
- `gpu_model_name`: exact DCGM GPU model value, or one of `unknown`, `mixed`, or `not_applicable`
- `gpu_model_regex`: ClickHouse regex matched against `gpu_model_name`; normally pair this with `resource=gpu`
- Resource aliases like `gpu_hours`, `gpu-hours`, `GPU hours`, `cpu_core_hours`, `llm_tokens`, and `tokens` are accepted and normalized automatically
- For example, use `resource=gpu` for GPU-hours queries, `resource=cpu` for CPU core-hour queries, and `resource=llm` for namespace-level LLM token totals; units come back separately
- Units are returned separately in the `unit` field, for example `resource=gpu` yields `unit=gpu_hours`
- `granularity`: `namespace` or `pod`
- `group_by`: any of `date`, `namespace`, `institution`, `pi`, `commercial`, `node`, `node_institution`, `created_by`, `resource`, `raw_resource`, `gpu_model_name`, `unit`, and `pod_name` (pod granularity only)
- LLM-specific filters: `token_alias`, `model`, and `token_type`
- LLM-specific `group_by`: any of `date`, `namespace`, `token_alias`, `model`, and `token_type`

Date behavior:

- If `start_date` and `end_date` are both omitted, the tool queries the most recent ingested date.
- If only one of them is supplied, the query is treated as a single-day lookup.
- Trend-oriented tools default to the last 30 days when no dates are supplied.
- `list_active_namespaces` also defaults to the last 30 days when no dates are supplied.
- Unknown resource inputs now return a validation error instead of silently producing empty rows.

Discovery behavior:

- `list_filter_values` and `list_active_namespaces` return values observed in actual accounting usage rows, not a static catalog.
- `list_llm_filter_values` returns values observed in actual daily LLM usage rows, not a static catalog.
- Discovery responses include `total_count` and `is_truncated` so callers can tell when a result set was cut off by `limit`.

Example prompt/tool call intent:

- "Show GPU usage for namespace `foo` on the latest ingested day"
- "Sum memory usage for institution `Delta University` between `2026-04-01` and `2026-04-07`"
- "Find usage on nodes matching `^gpu-node-` grouped by namespace and resource"
- "What namespaces exist in the latest accounting data?"
- "Who are the top 10 GPU-consuming institutions this week?"
- "What namespaces were the largest users of NRP A100 GPUs?" maps to `top_resource_consumers(dimension="namespace", resource="gpu", gpu_model_regex="(?i)A100")`
- "Which GPU models are available?" maps to `list_filter_values(dimension="gpu_model_name", resource="gpu")`
- "Show a 30-day GPU trend for namespace `foo`"
- "Show namespace `foo` LLM token totals for the latest day"
- "Break down namespace `foo` LLM usage by token alias and model this week"
- "Show a 30-day LLM token trend for namespace `foo`"

When deployed with the included Kubernetes ingress:

- external MCP clients should connect to `https://nrp-accounting-mcp.nrp-nautilus.io/`
- external OpenAPI clients should connect to `https://nrp-accounting-mcp.nrp-nautilus.io/openapi`
- the generated OpenAPI docs are served at `https://nrp-accounting-mcp.nrp-nautilus.io/openapi/docs`

## ClickHouse Cluster and Database Setup

These are reference files for the infrastructure that the ETL pipeline depends on. They are not managed by the kustomize overlays in this repo — apply them separately before deploying the pipeline.

### ClickHouse Cluster

[k8s/clickhouse-installation.yaml](k8s/clickhouse-installation.yaml) defines both the `ClickHouseKeeperInstallation` and the `ClickHouseInstallation` CRDs (Altinity operator) for the `access-accounting` cluster in the `clickhouse` namespace. It provisions:

- 1 shard, 2 replicas (`aime` cluster) — full data redundancy; pod anti-affinity keeps the replicas on separate nodes
- A dedicated 3-node ClickHouse Keeper ensemble (`aime-keeper`) for replication coordination, reachable at `chk-aime-keeper-keeper-0-{0,1,2}.clickhouse.svc.cluster.local:2181`
- `linstor-ha` persistent volume, 50Gi per ClickHouse host (Keeper uses 5Gi on `rook-ceph-block`)
- Resource limits: 8 CPU / 32Gi memory; requests: 4 CPU / 16Gi memory
- Tolerates `nautilus.io/system` taint

All accounting tables use `Replicated*` engines, so the schema in `nrp_accounting_pipeline/schema.py` is created `ON CLUSTER aime` whenever `CLICKHOUSE_CLUSTER` is set (see [docs/schema/access_accounting.sql](docs/schema/access_accounting.sql)).

Apply with:

```bash
kubectl apply -f k8s/clickhouse-installation.yaml
```

### ClickHouse Network Policies

[k8s/clickhouse-networkpolicies.yaml](k8s/clickhouse-networkpolicies.yaml) locks down the ClickHouse and Keeper pods:

- **Egress**: DNS, Keeper (2181), and the other replica (9000, 9009) only. ClickHouse has a local disk and no external dictionaries or table engines, so it needs nothing else. Blocking everything else keeps `url()`, `remote()` and similar table functions from reaching other namespaces, the API server, or cloud metadata.
- **Ingress to ClickHouse**: this repo's pods in `access-accounting` (8123; the backup uses 9000), `monitoring/grafana` (9000, as `grafana_ro`), `monitoring/prometheus` (9363 metrics), the Altinity operator (8123), and the other replica.
- **Keeper**: client port 2181 from ClickHouse and the operator only, Raft port 9444 between keepers.

The operator pod is not selected, so its own traffic is unchanged. Apply with:

```bash
kubectl apply -n clickhouse -f k8s/clickhouse-networkpolicies.yaml
```

### ClickHouse Users

| User | Used by | Rights |
|---|---|---|
| `aime` | ETL, backfill, institution import, backup | read-write, DDL |
| `accounting_ro` | MCP server, OpenAPI bridge, XDMoD upload | `readonly=1`, `SELECT ON access_accounting.*`, 60 s query limit |
| `grafana_ro` | Grafana "NRP Clickhouse" data source | `readonly=1`, `SELECT` on `access_accounting.*` and `reporting.*` |

The read paths log in as `accounting_ro` because the MCP server is public and unauthenticated. A `readonly=1` user cannot write, run DDL, change settings or call table functions such as `url()`. The MCP, OpenAPI and XDMoD manifests set `CLICKHOUSE_USER` and read `CLICKHOUSE_PASSWORD` from the `clickhouse-readonly-credentials` secret; `env` overrides the writer credentials that come in through `envFrom`. In code these paths connect with `connect_clickhouse_readonly`, which skips the `CREATE DATABASE` bootstrap: ClickHouse rejects any DDL from a read-only user, even `IF NOT EXISTS`, and the ETL owns the schema.

Password hashes are set out-of-band, never committed. To rotate the `accounting_ro` password:

```bash
PW=$(openssl rand -base64 48 | tr -dc 'A-Za-z0-9' | head -c 40)
kubectl create secret generic clickhouse-readonly-credentials -n access-accounting \
  --from-literal=password="$PW" --dry-run=client -o yaml \
  | kubeseal --controller-namespace sealed-secrets-operator --controller-name sealed-secrets --format yaml \
  > apps/nrp-clickhouse/overlays/dev/sealed-secret-ch-readonly-creds.yaml
kubectl patch chi access-accounting -n clickhouse --type=merge \
  -p "{\"spec\":{\"configuration\":{\"users\":{\"accounting_ro/password_sha256_hex\":\"$(printf '%s' "$PW" | shasum -a 256 | cut -d' ' -f1)\"}}}}"
unset PW
```

Patch the hash before the new SealedSecret reaches the cluster. Otherwise the readers fail to log in until both sides match. Use `kubectl patch`, not `kubectl apply -f k8s/clickhouse-installation.yaml`: the file holds placeholder hashes and would overwrite the real ones.

### Database Schema

[docs/schema/access_accounting.sql](docs/schema/access_accounting.sql) contains the `CREATE TABLE` statements for all tables in the `access_accounting` ClickHouse database. Use this as a reference when setting up a new cluster or verifying schema drift.

## Institution Mapping CSV Import

You can import a CSV dimension table to map node hostnames to institutions.

Required CSV columns:

- `OSG Identifier` (node hostname)
- `Institution Name`

Run importer:

```bash
python institution_import.py --csv /path/to/institution_mapping.csv
```

Or set the `INSTITUTION_CSV_URL` environment variable to import from a raw GitHub URL:

```bash
export INSTITUTION_CSV_URL="https://raw.githubusercontent.com/djw8605/nrp-ror-labeler/refs/heads/main/node-institution.csv"
python institution_import.py
```

This loads data into:

- `node_institution_mapping(node, institution_name)`

The import is idempotent: it truncates and reloads the mapping table on each run.

Example: namespace usage by institution

```sql
SELECT
  u.date,
  m.institution_name,
  u.namespace,
  u.resource,
  u.unit,
  sum(u.usage) AS usage
FROM cluster_namespace_usage_daily AS u
LEFT JOIN node_institution_mapping AS m ON u.node = m.node
GROUP BY u.date, m.institution_name, u.namespace, u.resource, u.unit
ORDER BY u.date DESC, m.institution_name, u.namespace, u.resource;
```

Example: namespace usage by PI and institution

```sql
SELECT
  u.date,
  m.pi,
  m.institution,
  u.namespace,
  u.resource,
  u.unit,
  sum(u.usage) AS usage
FROM cluster_namespace_usage_daily AS u
LEFT JOIN namespace_metadata_mapping AS m ON u.namespace = m.namespace
GROUP BY u.date, m.pi, m.institution, u.namespace, u.resource, u.unit
ORDER BY u.date DESC, m.institution, m.pi, u.namespace;
```

Example: all usage for one institution

```sql
SELECT
  u.date,
  m.institution_name,
  u.namespace,
  u.node,
  u.resource,
  u.unit,
  sum(u.usage) AS usage
FROM cluster_pod_usage_daily AS u
INNER JOIN node_institution_mapping AS m ON u.node = m.node
WHERE m.institution_name = 'Your Institution Name'
GROUP BY u.date, m.institution_name, u.namespace, u.node, u.resource, u.unit
ORDER BY u.date DESC, u.namespace, u.node, u.resource;
```

## Reliability + Idempotency

- Daily usage query via `sum_over_time((kube_pod_container_resource_requests * on(namespace, pod) group_left() max by(namespace, pod) (kube_pod_status_phase{phase="Running"} == 1))[1d:5m]@end_ts)`, enriched with pod annotations for user attribution
- Retries with exponential backoff for Prometheus, `portal.nrp.ai`, and ClickHouse operations
- Idempotent daily writes by deleting existing date rows before insert
- Usage inserts set a per-run `insert_deduplication_token` so re-ingesting a date (nightly rerun or backfill) is never silently dropped by ReplicatedMergeTree block dedup, while retried batches stay idempotent
- Namespace metadata rows are inserted for new namespaces and updated when portal metadata changes
- Namespace metadata rows are never deleted automatically, even if a namespace later disappears from the portal
- Structured JSON logging for query duration, retries, row counts, and aggregation timing

## Test Mode

Default test data file:

`nrp_accounting_pipeline/testdata/mock_prometheus_results.json`

Run:

```bash
python etl.py --test
```
