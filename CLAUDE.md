# CLAUDE.md

This file provides guidance to Claude Code (claude.ai/code) when working with code in this repository.

## What this is

Nightly accounting pipeline for the NRP Kubernetes cluster: PromQL queries against Thanos pull per-pod resource requests and LLM token counters, Python aggregates them into daily usage rows, and the results are written to ClickHouse (`access_accounting` database). A read-only MCP server and OpenAPI bridge serve queries over that data. Billing unit is resource-requests-while-Running (core-hours, gpu-hours, gb-hours), not actual utilization.

## Commands

```bash
# Setup (uv also works: uv pip install -r requirements-test.txt)
python3 -m venv .venv && source .venv/bin/activate
pip install -r requirements-test.txt   # includes requirements.txt

# Tests
pytest tests/ -q                                  # full suite (~2 min, see note below)
pytest tests/ -q --deselect tests/test_etl_dryrun.py   # offline-only tests (<1 s)
pytest tests/test_pod_resource_ingestion.py::test_pod_resource_requests_query_bills_only_running_pods -q

# Run the pipeline
python etl.py --date 2026-03-13          # one day; --force to reprocess, --skip-existing to skip
python etl.py --test                     # full aggregation against mock JSON, no network/ClickHouse
python backfill.py --start 2025-01-01 --end 2025-02-01 [--force]
python xdmod_upload.py --date 2026-03-13 [--dry-run]

# MCP server (read-only ClickHouse queries)
python3 -m nrp_accounting_pipeline.mcp_server                          # stdio
python3 -m nrp_accounting_pipeline.mcp_server --transport streamable-http --port 8000
```

`tests/test_etl_dryrun.py` is a live integration suite: it runs the production PromQL against a real Prometheus endpoint (default `https://thanos.nrp-nautilus.io`). The full-cluster phase-joined query takes ~100s. Do not point it at `https://prometheus.nrp-nautilus.io` — that gateway 504s at ~60s.

Configuration is entirely environment variables (see `nrp_accounting_pipeline/config.py` and the README's Environment section). `source.sh` in the repo root holds working local credentials (ClickHouse via a local port-forward) and is untracked — never commit it.

## Architecture

Root-level `etl.py`, `backfill.py`, `xdmod_upload.py`, `institution_import.py` are thin shims; all real code lives in `nrp_accounting_pipeline/`.

**Write path** (`etl.py:run_for_date`, called per-date by `backfill.py`):
1. Five instant PromQL queries anchored with `@end_ts` subqueries over `[1d:5m]`: pod resource requests (joined against `kube_pod_status_phase{phase="Running"}` — see gotchas), pod annotations (user attribution), DCGM GPU utilization and `kube_node_labels` `nvidia.com/gpu.product` (GPU model names), and pod wall hours (`kube_pod_status_phase{phase="Running"}` summed rather than used as a filter, stored as `resource='wall'`). Plus one LLM token query (`gen_ai_client_token_usage_sum`).
2. Enrichment joins happen client-side in Python, not in PromQL: `attach_pod_annotations_to_resource_payload` and `attach_gpu_model_names_to_resource_payload` merge labels into the resource payload. `attach_node_labels_to_payload` copies `node` onto the wall payload, which needs it because `kube_pod_status_phase` has no `node` label — see gotchas.
3. `aggregation.py` converts each series' `sum_over_time` sample-sum into hourly units by dividing by `SAMPLES_PER_HOUR` (12 samples/hour at the 5m step — if you change the subquery step, change `SUBQUERY_STEP_MINUTES` too). `normalize_resource` maps raw resource labels (`nvidia_com_*` → gpu, etc.); `*_memory`/`*_mem` suffixed resources are ignored as byte counts. Implausible request values are dropped per `MAX_REASONABLE_REQUEST_BY_RESOURCE`.
4. Pod-level rows roll up into namespace rows; LLM rows are kept in their own table and also folded into namespace rows as `resource='llm'`.
5. Writes are idempotent per date: `delete_existing_partitions` (ALTER DELETE) then insert. Each ETL run also syncs `namespace_metadata_mapping` from portal.nrp.ai and re-imports the node→institution CSV.

**Tables** (schema mirrored in `docs/schema/access_accounting.sql`, created/migrated at runtime by `schema.py:ensure_schema`): `cluster_pod_usage_daily` (high cardinality, ReplicatedMergeTree), `cluster_namespace_usage_daily` (ReplicatedSummingMergeTree — duplicate key rows sum on merge), `llm_token_usage_daily`, plus `namespace_metadata_mapping` and `node_institution_mapping` dimension tables. Monthly partitions. `CLICKHOUSE_CLUSTER` set → `ON CLUSTER` DDL + Replicated engines; empty → single-node dev.

**Read path**: `accounting_queries.py` builds validated SQL (joins usage to the two dimension tables) and is the single query layer used by `mcp_server.py` (FastMCP tools + OpenAPI bridge). The MCP server, OpenAPI bridge and XDMoD upload log in as the `readonly=1` user `accounting_ro` and connect with `connect_clickhouse_readonly`. Never give a read path DDL, `create_tables_if_not_exist` or the writer `connect_clickhouse`: ClickHouse rejects every DDL statement from a read-only user, even `IF NOT EXISTS`. Writers (ETL, backfill, institution import, backup) use `aime`.

**Deployment**: GitHub Actions builds `ghcr.io/djw8605/nrp-clickhouse` on push to main and commits the new `sha-<commit>` tag into `apps/nrp-clickhouse/overlays/dev/kustomization.yaml`, which ArgoCD tracks. `k8s/` contains the deployable base (ETL CronJob, MCP/OpenAPI deployments, backup CronJob) and one-off backfill Job templates (`k8s/backfill*/`) where you edit start/end dates and image tag. ClickHouse itself is deployed separately (Altinity operator), not from this repo.

## Critical gotchas

- **The Running-phase join in `POD_RESOURCE_REQUESTS_QUERY_TEMPLATE` is load-bearing.** kube-state-metrics exports `kube_pod_container_resource_requests` for every pod *object* — Pending, Succeeded, and Failed included — until it is deleted. Without the join, completed/queued batch pods are billed 24h/day (this caused a historical ~2.2× cluster-wide GPU over-billing). Do not "simplify" the query back to the bare metric.
- **The daily subqueries are anchored one second before midnight** (`end_ts - 1` in `_query_allocated_resources`). Range selectors include both ends, so `[1d:5m]@<midnight>` returns 289 samples: full-day pods read 24.083 wall hours and the midnight sample is billed to both days.
- **Insert dedup**: the tables are Replicated engines with `insert_deduplicate=1`; the delete-then-reinsert pattern means a reprocessed date's identical blocks would be *silently dropped* (0 rows, while logs claim success). The `insert_deduplication_token` passed by every insert in `clickhouse_client.py` (unique per run, stable across retries of a batch) is what prevents this. Keep it when touching insert code.
- **Thanos data contains user typos verbatim**: Kubernetes accepts `cpu: 10G` (= 10 billion cores) and kube-state-metrics exports it. The per-resource caps in `aggregation.py` are the backstop; the phase join keeps such never-schedulable pods out entirely.
- **Historical data quality**: rows ingested by older code versions stay wrong until the date is re-run with `--force`. When changing billing semantics, expect to re-backfill affected months and verify daily totals against physical capacity (e.g., total GPU-hours/day ≤ allocatable GPUs × 24).
- Prometheus results with a missing `node` label fall back to the `instance` label in `_extract_node_label`, which for kube-state-metrics is the KSM pod IP — "nodes" like `10.244.x.x` in old data come from this. `kube_pod_status_phase` (the wall-hours source) is exactly such a metric, so `attach_node_labels_to_payload` sets `node` from the resource payload and pins unmatched pods to `unknown` rather than letting the fallback fire.
- **`resource='wall'` is not billable.** It is pod wall hours, the denominator that turns core-hours back into device counts (`CPU = cpu_hours / wall_hours`) for the XDMoD upload. Any new query that sums `usage` must filter or group by `resource` — `accounting_queries._validate_resource_safety` enforces this, so don't work around it.
- **The wall-hours query must keep its `max by(namespace, pod, uid)`.** `kube_pod_status_phase` carries a `container` label naming the KSM scrape container, so a pod can appear on several series and a bare `sum_over_time` would double-count its wall time.
- **This repo's pods are default-deny.** `k8s/base/networkpolicy.yaml` selects `app.kubernetes.io/part-of: nrp-accounting` and opens flows per `app.kubernetes.io/component`. A new workload, or a new outbound host or port, times out until it gets a rule there. ClickHouse access also needs the matching ingress rule in `k8s/clickhouse-networkpolicies.yaml`, which is applied by hand (not ArgoCD); `tests/test_network_policies.py` checks the two agree. ClickHouse itself has no egress outside its namespace on purpose: do not open it so `url()` can fetch something.
- **Kata GPU pods request the generic `nvidia.com/pgpu`, and Kata (vm-passthrough) nodes run no host DCGM.** Their model comes from the in-guest DCGM scrape (pods labelled from 2026-12-09) or, failing that, the node's `nvidia.com/gpu.product` label (set by the vfio NFD rules). The label is dash-separated (`NVIDIA-RTX-A6000`); `gpu_model_from_node_product_label` turns it back into the DCGM spelling, and a model whose DCGM name has its own dashes or parentheses must be listed in `KNOWN_GPU_MODEL_NAMES_WITH_PUNCTUATION` (unless DCGM reports it on some host that day) or it splits into two `gpu_model_name` rows. `gpu_model_name='pgpu'` means none of this resolved. kube-state-metrics only exports `label_nvidia_com_gpu_product` from 2026-12-07 ~21:00 UTC, so re-running earlier dates does not rename their `pgpu` rows.
- **XDMoD uploads for dates ingested before 2026-07-28 have no wall row.** `xdmod_upload` falls back to a 24-hour day and logs `xdmod_upload_wall_hours_missing`; those dates report device counts averaged over the day until re-run with `--force`.
