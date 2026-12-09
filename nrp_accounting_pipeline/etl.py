from __future__ import annotations

import argparse
import json
import logging
import time
from datetime import date, datetime, timedelta, timezone
from pathlib import Path
from typing import Any

from .aggregation import (
    GPU_MODEL_MIXED,
    GPU_MODEL_NOT_APPLICABLE,
    GPU_MODEL_UNKNOWN,
    UNKNOWN_LABEL_VALUE,
    aggregate_daily_metrics,
    aggregate_llm_namespace_usage,
    aggregate_llm_token_usage,
    aggregate_namespace_usage,
    gpu_model_from_node_product_label,
    gpu_model_from_raw_resource,
    gpu_product_label_aliases,
    normalize_resource,
    should_ignore_resource,
)
from .config import Settings, get_settings
from .institution_import import download_and_import_institutions
from .logging_config import configure_logging
from .namespace_metadata import fetch_namespace_metadata, merge_namespace_metadata_rows
from .prometheus_client import query_prometheus


logger = logging.getLogger(__name__)


POD_RESOURCE_METRIC_NAME = "kube_pod_container_resource_requests"
# kube-state-metrics exports resource requests for every pod object that still
# exists — Pending, Succeeded, and Failed included — so requests are only billed
# while the pod is actually Running (i.e. holds the resources on a node).
POD_RESOURCE_REQUESTS_QUERY_TEMPLATE = (
    "sum_over_time((kube_pod_container_resource_requests"
    " * on(namespace, pod) group_left()"
    ' max by(namespace, pod) (kube_pod_status_phase{{phase="Running"}} == 1)'
    ")[1d:5m]@{end_ts})"
)
# Pod wall time. kube_pod_status_phase carries a `container` label naming the
# kube-state-metrics scrape container, so the same pod can appear on more than one
# series; `max by` collapses them before summing to avoid double-counting.  The
# metric has no `node` label (its `instance` is the KSM pod IP), so node is joined
# client-side from the resource payload — see attach_node_labels_to_payload.
POD_WALL_HOURS_METRIC_NAME = "kube_pod_status_phase"
POD_WALL_HOURS_QUERY_TEMPLATE = (
    "sum_over_time((max by(namespace, pod, uid) "
    '(kube_pod_status_phase{{phase="Running"}} == 1)'
    ")[1d:5m]@{end_ts})"
)
POD_ANNOTATIONS_QUERY_TEMPLATE = (
    "max_over_time(kube_pod_annotations[1d:5m]@{end_ts})"
)
GPU_MODEL_QUERY_TEMPLATE = (
    'max_over_time(DCGM_FI_DEV_GPU_UTIL{{modelName!=""}}[1d:5m]@{end_ts})'
)
# Node GPU product, for GPU pods DCGM has no series for.  Kata (vm-passthrough)
# nodes run no host DCGM or GPU Feature Discovery, but the vfio NFD rules still
# set nvidia.com/gpu.product there.  `max by` drops the many other node labels
# kube_node_labels carries.
GPU_NODE_PRODUCT_LABEL = "label_nvidia_com_gpu_product"
GPU_NODE_PRODUCT_QUERY_TEMPLATE = (
    "max_over_time((max by(node, label_nvidia_com_gpu_product) "
    '(kube_node_labels{{label_nvidia_com_gpu_product!=""}})'
    ")[1d:5m]@{end_ts})"
)
LLM_TOKEN_USAGE_QUERY_TEMPLATE = (
    "sum(increase(gen_ai_client_token_usage_sum[1d]@{end_ts})) "
    "by (team_id, token_alias, gen_ai_original_model, gen_ai_token_type)"
)


def _parse_iso_date(value: str) -> date:
    return date.fromisoformat(value)


def _default_target_date() -> date:
    # Daily jobs typically process the previous full UTC day.
    return datetime.now(timezone.utc).date() - timedelta(days=1)


def _day_bounds_utc(target_date: date) -> tuple[datetime, datetime]:
    start = datetime(target_date.year, target_date.month, target_date.day, tzinfo=timezone.utc)
    end = start + timedelta(days=1)
    return start, end


def _build_pod_annotation_lookup(
    annotations_payload: dict[str, Any],
) -> tuple[dict[tuple[str, str, str], str], dict[tuple[str, str], str]]:
    by_uid: dict[tuple[str, str, str], str] = {}
    by_pod: dict[tuple[str, str], str] = {}

    for series in annotations_payload.get("data", {}).get("result", []):
        labels = series.get("metric", {}) or {}
        namespace = str(labels.get("namespace") or "")
        pod = str(labels.get("pod") or "")
        uid = str(labels.get("uid") or "")
        username = str(labels.get("annotation_nrp_ai_username") or "").strip()

        if not namespace or not pod or not username:
            continue

        if uid:
            by_uid.setdefault((namespace, pod, uid), username)
        by_pod.setdefault((namespace, pod), username)

    return by_uid, by_pod


def _build_pod_node_lookup(
    resource_payload: dict[str, Any],
) -> tuple[dict[tuple[str, str, str], str], dict[tuple[str, str], str]]:
    by_uid: dict[tuple[str, str, str], str] = {}
    by_pod: dict[tuple[str, str], str] = {}

    for series in resource_payload.get("data", {}).get("result", []):
        labels = series.get("metric", {}) or {}
        namespace = str(labels.get("namespace") or "")
        pod = str(labels.get("pod") or "")
        uid = str(labels.get("uid") or "")
        node = str(labels.get("node") or "").strip()

        if not namespace or not pod or not node:
            continue

        if uid:
            by_uid.setdefault((namespace, pod, uid), node)
        by_pod.setdefault((namespace, pod), node)

    return by_uid, by_pod


def attach_node_labels_to_payload(
    payload: dict[str, Any],
    resource_payload: dict[str, Any],
) -> dict[str, Any]:
    """Copy the `node` label from the resource payload onto another payload's series.

    kube_pod_status_phase carries no `node` label, and its `instance` label is the
    kube-state-metrics pod IP.  Leaving `node` unset would let
    `_extract_node_label` fall back to `instance` and record "10.244.x.x" as the
    node, so unmatched pods are pinned to "unknown" instead.
    """
    node_by_uid, node_by_pod = _build_pod_node_lookup(resource_payload)
    data = payload.get("data", {})
    enriched_result: list[dict[str, Any]] = []

    for series in data.get("result", []):
        enriched_series = dict(series)
        labels = dict(series.get("metric", {}) or {})
        namespace = str(labels.get("namespace") or "")
        pod = str(labels.get("pod") or "")
        uid = str(labels.get("uid") or "")

        node = labels.get("node")
        if not node:
            if uid:
                node = node_by_uid.get((namespace, pod, uid))
            if not node:
                node = node_by_pod.get((namespace, pod))

        labels["node"] = str(node) if node else UNKNOWN_LABEL_VALUE
        enriched_series["metric"] = labels
        enriched_result.append(enriched_series)

    enriched_payload = dict(payload)
    enriched_data = dict(data)
    enriched_data["result"] = enriched_result
    enriched_payload["data"] = enriched_data
    return enriched_payload


def attach_pod_annotations_to_resource_payload(
    resource_payload: dict[str, Any],
    annotations_payload: dict[str, Any],
) -> dict[str, Any]:
    annotation_by_uid, annotation_by_pod = _build_pod_annotation_lookup(annotations_payload)
    data = resource_payload.get("data", {})
    result = data.get("result", [])
    enriched_result: list[dict[str, Any]] = []

    for series in result:
        enriched_series = dict(series)
        labels = dict(series.get("metric", {}) or {})
        namespace = str(labels.get("namespace") or "")
        pod = str(labels.get("pod") or "")
        uid = str(labels.get("uid") or "")

        username = labels.get("annotation_nrp_ai_username")
        if not username and namespace and pod:
            username = annotation_by_uid.get((namespace, pod, uid)) if uid else None
            username = username or annotation_by_pod.get((namespace, pod))

        if username:
            labels["annotation_nrp_ai_username"] = str(username)

        enriched_series["metric"] = labels
        enriched_result.append(enriched_series)

    enriched_data = dict(data)
    enriched_data["result"] = enriched_result
    enriched_payload = dict(resource_payload)
    enriched_payload["data"] = enriched_data
    return enriched_payload


def _resolve_mixed_value(values: set[str]) -> str:
    if not values:
        return GPU_MODEL_UNKNOWN
    if len(values) == 1:
        return next(iter(values))
    return GPU_MODEL_MIXED


def _build_gpu_model_lookup(
    dcgm_payload: dict[str, Any],
) -> tuple[dict[tuple[str, str, str], str], dict[str, str]]:
    pod_container_models: dict[tuple[str, str, str], set[str]] = {}
    host_models: dict[str, set[str]] = {}

    for series in dcgm_payload.get("data", {}).get("result", []):
        labels = series.get("metric", {}) or {}
        model_name = str(labels.get("modelName") or "").strip()
        if not model_name:
            continue

        hostname = str(labels.get("Hostname") or labels.get("hostname") or "").strip()
        if hostname:
            host_models.setdefault(hostname, set()).add(model_name)

        namespace = str(labels.get("namespace") or "").strip()
        pod = str(labels.get("pod") or "").strip()
        container = str(labels.get("container") or "").strip()
        if not namespace or not pod or not container:
            continue
        if namespace == "gpu-operator" or container == "nvidia-dcgm-exporter":
            continue

        pod_container_models.setdefault((namespace, pod, container), set()).add(model_name)

    by_pod_container = {
        key: _resolve_mixed_value(models)
        for key, models in pod_container_models.items()
    }
    by_host = {
        hostname: next(iter(models))
        for hostname, models in host_models.items()
        if len(models) == 1
    }
    return by_pod_container, by_host


def _build_node_gpu_model_lookup(
    node_labels_payload: dict[str, Any],
    dcgm_payload: dict[str, Any],
) -> dict[str, str]:
    """Map node -> GPU model from the node's nvidia.com/gpu.product label.

    Label values are turned into DCGM `modelName` spellings, preferring the names
    DCGM reported that day so a model doesn't split into two rows.  A node is left
    out when it carried more than one product label during the day, or when DCGM
    saw several models on it: one node label can't say which GPU a pod got.
    """
    dcgm_model_names: set[str] = set()
    dcgm_models_by_host: dict[str, set[str]] = {}
    for series in dcgm_payload.get("data", {}).get("result", []):
        labels = series.get("metric", {}) or {}
        model_name = str(labels.get("modelName") or "").strip()
        if not model_name:
            continue
        dcgm_model_names.add(model_name)
        hostname = str(labels.get("Hostname") or labels.get("hostname") or "").strip()
        if hostname:
            dcgm_models_by_host.setdefault(hostname, set()).add(model_name)

    products_by_node: dict[str, set[str]] = {}
    for series in node_labels_payload.get("data", {}).get("result", []):
        labels = series.get("metric", {}) or {}
        node = str(labels.get("node") or "").strip()
        product = str(labels.get(GPU_NODE_PRODUCT_LABEL) or "").strip()
        if node and product:
            products_by_node.setdefault(node, set()).add(product)

    aliases = gpu_product_label_aliases(dcgm_model_names)
    by_node: dict[str, str] = {}
    for node, products in products_by_node.items():
        if len(products) != 1 or len(dcgm_models_by_host.get(node, ())) > 1:
            continue
        model_name = gpu_model_from_node_product_label(next(iter(products)), aliases)
        if model_name:
            by_node[node] = model_name
    return by_node


def _node_label(labels: dict[str, Any]) -> str:
    node = (
        labels.get("node")
        or labels.get("kubernetes_node")
        or labels.get("node_name")
        or labels.get("kubernetes_io_hostname")
    )
    if node:
        return str(node)

    instance = labels.get("instance")
    if instance:
        instance_str = str(instance)
        if ":" in instance_str:
            return instance_str.split(":", 1)[0]
        return instance_str

    return ""


def attach_gpu_model_names_to_resource_payload(
    resource_payload: dict[str, Any],
    dcgm_payload: dict[str, Any],
    node_labels_payload: dict[str, Any] | None = None,
) -> dict[str, Any]:
    """Set `gpu_model_name` on every series of the resource payload.

    GPU series resolve in order: DCGM series of the same (namespace, pod,
    container), the single DCGM model on the pod's node, the node's
    nvidia.com/gpu.product label, then the typed resource name (which gives
    Kata's generic `nvidia.com/pgpu` the model "pgpu").
    """
    model_by_pod_container, model_by_host = _build_gpu_model_lookup(dcgm_payload)
    model_by_node_label = _build_node_gpu_model_lookup(node_labels_payload or {}, dcgm_payload)
    data = resource_payload.get("data", {})
    result = data.get("result", [])
    enriched_result: list[dict[str, Any]] = []

    for series in result:
        enriched_series = dict(series)
        labels = dict(series.get("metric", {}) or {})
        raw_resource = str(labels.get("resource") or "")

        if should_ignore_resource(raw_resource) or normalize_resource(raw_resource) != "gpu":
            labels["gpu_model_name"] = GPU_MODEL_NOT_APPLICABLE
            enriched_series["metric"] = labels
            enriched_result.append(enriched_series)
            continue

        namespace = str(labels.get("namespace") or "").strip()
        pod = str(labels.get("pod") or "").strip()
        container = str(labels.get("container") or "").strip()
        node = _node_label(labels)

        gpu_model_name = (
            model_by_pod_container.get((namespace, pod, container))
            or model_by_host.get(node)
            or model_by_node_label.get(node)
            or gpu_model_from_raw_resource(raw_resource)
            or GPU_MODEL_UNKNOWN
        )
        labels["gpu_model_name"] = gpu_model_name
        enriched_series["metric"] = labels
        enriched_result.append(enriched_series)

    enriched_data = dict(data)
    enriched_data["result"] = enriched_result
    enriched_payload = dict(resource_payload)
    enriched_payload["data"] = enriched_data
    return enriched_payload


def daily_subquery_timestamp(end_ts: datetime) -> int:
    """`@` timestamp for the daily [1d:5m] subqueries that end at `end_ts` (midnight).

    Range selectors include both endpoints, so a [1d:5m] subquery anchored at
    midnight returns 289 samples: a full day reads 24.083 hours and the midnight
    sample is billed to both days.  One second earlier gives exactly 288.
    """
    return int(end_ts.timestamp()) - 1


def _query_allocated_resources(
    *,
    end_ts: datetime,
    settings: Settings,
) -> dict[str, dict[str, Any]]:
    end_timestamp = daily_subquery_timestamp(end_ts)
    resource_query = POD_RESOURCE_REQUESTS_QUERY_TEMPLATE.format(end_ts=end_timestamp)
    resource_payload = query_prometheus(
        resource_query,
        settings=settings,
        timeout_seconds=settings.PROMETHEUS_TIMEOUT_SECONDS,
        retry_limit=settings.RETRY_LIMIT,
    )

    annotations_query = POD_ANNOTATIONS_QUERY_TEMPLATE.format(end_ts=end_timestamp)
    annotations_payload = query_prometheus(
        annotations_query,
        settings=settings,
        timeout_seconds=settings.PROMETHEUS_TIMEOUT_SECONDS,
        retry_limit=settings.RETRY_LIMIT,
    )
    enriched_payload = attach_pod_annotations_to_resource_payload(
        resource_payload,
        annotations_payload,
    )
    gpu_model_query = GPU_MODEL_QUERY_TEMPLATE.format(end_ts=end_timestamp)
    try:
        dcgm_payload = query_prometheus(
            gpu_model_query,
            settings=settings,
            timeout_seconds=settings.PROMETHEUS_TIMEOUT_SECONDS,
            retry_limit=settings.RETRY_LIMIT,
        )
    except Exception as exc:  # noqa: BLE001
        logger.warning(
            "etl_gpu_model_query_failed",
            extra={"error": str(exc)},
        )
        dcgm_payload = {"data": {"result": []}}

    node_product_query = GPU_NODE_PRODUCT_QUERY_TEMPLATE.format(end_ts=end_timestamp)
    try:
        node_labels_payload = query_prometheus(
            node_product_query,
            settings=settings,
            timeout_seconds=settings.PROMETHEUS_TIMEOUT_SECONDS,
            retry_limit=settings.RETRY_LIMIT,
        )
    except Exception as exc:  # noqa: BLE001
        logger.warning(
            "etl_gpu_node_product_query_failed",
            extra={"error": str(exc)},
        )
        node_labels_payload = {"data": {"result": []}}

    enriched_payload = attach_gpu_model_names_to_resource_payload(
        enriched_payload,
        dcgm_payload,
        node_labels_payload,
    )

    # Wall hours. Unlike the GPU model queries above this failure is not tolerated:
    # without wall hours every CPU/GPU count for the date silently falls back to
    # the 24-hour approximation in xdmod_upload.
    wall_query = POD_WALL_HOURS_QUERY_TEMPLATE.format(end_ts=end_timestamp)
    wall_payload = query_prometheus(
        wall_query,
        settings=settings,
        timeout_seconds=settings.PROMETHEUS_TIMEOUT_SECONDS,
        retry_limit=settings.RETRY_LIMIT,
    )
    # Annotations first so wall hours are attributed to the same user as the
    # pod's resource rows, then node from the resource payload.
    wall_payload = attach_pod_annotations_to_resource_payload(
        wall_payload,
        annotations_payload,
    )
    wall_payload = attach_node_labels_to_payload(wall_payload, enriched_payload)

    return {
        POD_RESOURCE_METRIC_NAME: enriched_payload,
        POD_WALL_HOURS_METRIC_NAME: wall_payload,
    }


def _query_llm_token_usage(
    *,
    end_ts: datetime,
    settings: Settings,
) -> dict[str, dict[str, Any]]:
    query = LLM_TOKEN_USAGE_QUERY_TEMPLATE.format(end_ts=int(end_ts.timestamp()))
    payload = query_prometheus(
        query,
        settings=settings,
        timeout_seconds=settings.PROMETHEUS_TIMEOUT_SECONDS,
        retry_limit=settings.RETRY_LIMIT,
    )
    return {"gen_ai_client_token_usage_sum": payload}



def _default_mock_file() -> Path:
    return Path(__file__).resolve().parent / "testdata" / "mock_prometheus_results.json"


def _load_mock_prometheus_results(path: Path | None = None) -> dict[str, dict[str, Any]]:
    mock_path = path or _default_mock_file()
    data = json.loads(mock_path.read_text(encoding="utf-8"))
    if not isinstance(data, dict):
        raise ValueError(f"Mock data file must contain an object: {mock_path}")
    return data


def _pod_metric_payloads(results: dict[str, dict[str, Any]]) -> dict[str, dict[str, Any]]:
    return {
        metric_name: payload
        for metric_name, payload in results.items()
        if metric_name != "gen_ai_client_token_usage_sum"
    }


def run_for_date(
    target_date: date,
    *,
    settings: Settings | None = None,
    clickhouse_client=None,
    skip_if_exists: bool = False,
    force_reprocess: bool = False,
    namespace_metadata_seed_rows=None,
) -> dict[str, Any]:
    active_settings = settings or get_settings()

    from .clickhouse_client import (
        create_tables_if_not_exist,
        delete_existing_partitions,
        has_data_for_date,
        insert_llm_token_usage,
        sync_namespace_metadata,
        insert_namespace_usage,
        insert_pod_usage,
    )

    if clickhouse_client is None:
        from .clickhouse_client import connect_clickhouse

        clickhouse_client = connect_clickhouse(active_settings)
        managed_client = True
    else:
        managed_client = False

    try:
        create_tables_if_not_exist(clickhouse_client, active_settings)

        _, end_ts = _day_bounds_utc(target_date)

        query_started = time.monotonic()
        results: dict[str, dict[str, Any]] = {}
        results.update(
            _query_allocated_resources(
                end_ts=end_ts,
                settings=active_settings,
            )
        )
        results.update(
            _query_llm_token_usage(
                end_ts=end_ts,
                settings=active_settings,
            )
        )
        failed_queries: dict[str, str] = {}
        query_duration = round(time.monotonic() - query_started, 3)

        if failed_queries:
            logger.warning(
                "etl_partial_query_failures",
                extra={"failed_queries": failed_queries, "date": target_date.isoformat()},
            )

        aggregation_started = time.monotonic()
        pod_rows = aggregate_daily_metrics(_pod_metric_payloads(results), target_date=target_date)
        namespace_rows = aggregate_namespace_usage(pod_rows)
        llm_rows = aggregate_llm_token_usage(
            results.get("gen_ai_client_token_usage_sum", {}),
            target_date=target_date,
        )
        llm_namespace_rows = aggregate_llm_namespace_usage(llm_rows)
        namespace_rows = sorted(
            namespace_rows + llm_namespace_rows,
            key=lambda row: (row.date, row.namespace, row.node, row.resource, row.created_by),
        )
        aggregation_duration = round(time.monotonic() - aggregation_started, 3)

        # Keep metadata sync aligned with both rolled-up namespace usage rows and
        # the raw LLM token rows so namespaces with only LLM activity are always
        # considered observed.
        observed_namespaces = sorted(
            {row.namespace for row in namespace_rows} | {row.namespace for row in llm_rows}
        )
        portal_rows = namespace_metadata_seed_rows
        if portal_rows is None:
            portal_rows = fetch_namespace_metadata(settings=active_settings)
        namespace_metadata_rows = merge_namespace_metadata_rows(portal_rows, observed_namespaces)
        namespace_metadata_result = sync_namespace_metadata(
            clickhouse_client,
            namespace_metadata_rows,
            active_settings,
        )

        if skip_if_exists and not force_reprocess and has_data_for_date(
            clickhouse_client, target_date, active_settings
        ):
            institution_rows = download_and_import_institutions(settings=active_settings)
            logger.info(
                "etl_date_skipped_already_ingested",
                extra={
                    "date": target_date.isoformat(),
                    "namespace_metadata_inserted_rows": namespace_metadata_result["inserted"],
                    "namespace_metadata_updated_rows": namespace_metadata_result["updated"],
                    "institution_rows": institution_rows,
                },
            )
            return {
                "status": "skipped",
                "date": target_date.isoformat(),
                "inserted_pod_rows": 0,
                "inserted_namespace_rows": 0,
                "inserted_llm_rows": 0,
                "namespace_metadata_inserted_rows": namespace_metadata_result["inserted"],
                "namespace_metadata_updated_rows": namespace_metadata_result["updated"],
                "institution_rows": institution_rows,
                "failed_queries": {},
            }

        delete_existing_partitions(clickhouse_client, target_date, active_settings)
        inserted_pod_rows = insert_pod_usage(clickhouse_client, pod_rows, active_settings)
        inserted_namespace_rows = insert_namespace_usage(
            clickhouse_client, namespace_rows, active_settings
        )
        inserted_llm_rows = insert_llm_token_usage(clickhouse_client, llm_rows, active_settings)

        institution_rows = download_and_import_institutions(settings=active_settings)

        logger.info(
            "etl_run_complete",
            extra={
                "date": target_date.isoformat(),
                "inserted_pod_rows": inserted_pod_rows,
                "inserted_namespace_rows": inserted_namespace_rows,
                "inserted_llm_rows": inserted_llm_rows,
                "namespace_metadata_inserted_rows": namespace_metadata_result["inserted"],
                "namespace_metadata_updated_rows": namespace_metadata_result["updated"],
                "institution_rows": institution_rows,
                "query_duration_seconds": query_duration,
                "aggregation_duration_seconds": aggregation_duration,
                "failed_query_count": len(failed_queries),
            },
        )

        return {
            "status": "success",
            "date": target_date.isoformat(),
            "inserted_pod_rows": inserted_pod_rows,
            "inserted_namespace_rows": inserted_namespace_rows,
            "inserted_llm_rows": inserted_llm_rows,
            "namespace_metadata_inserted_rows": namespace_metadata_result["inserted"],
            "namespace_metadata_updated_rows": namespace_metadata_result["updated"],
            "institution_rows": institution_rows,
            "failed_queries": failed_queries,
        }
    finally:
        if managed_client:
            clickhouse_client.close()


def run_test_mode(mock_file: str | None = None) -> int:
    target_date = _default_target_date()
    started = time.monotonic()

    payloads = _load_mock_prometheus_results(Path(mock_file) if mock_file else None)
    pod_rows = aggregate_daily_metrics(_pod_metric_payloads(payloads), target_date=target_date)
    namespace_rows = aggregate_namespace_usage(pod_rows)
    llm_rows = aggregate_llm_token_usage(
        payloads.get("gen_ai_client_token_usage_sum", {}),
        target_date=target_date,
    )
    namespace_rows = sorted(
        namespace_rows + aggregate_llm_namespace_usage(llm_rows),
        key=lambda row: (row.date, row.namespace, row.node, row.resource, row.created_by),
    )

    result = {
        "llm_rows": [row.to_dict() for row in llm_rows],
        "pod_rows": [row.to_dict() for row in pod_rows],
        "namespace_rows": [row.to_dict() for row in namespace_rows],
    }
    print(json.dumps(result, indent=2, sort_keys=True))

    logger.info(
        "etl_test_mode_complete",
        extra={
            "date": target_date.isoformat(),
            "llm_row_count": len(llm_rows),
            "pod_row_count": len(pod_rows),
            "namespace_row_count": len(namespace_rows),
            "duration_seconds": round(time.monotonic() - started, 3),
        },
    )
    return 0


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Run daily Kubernetes accounting ETL")
    parser.add_argument(
        "--date",
        type=_parse_iso_date,
        default=None,
        help="Processing date in YYYY-MM-DD (defaults to previous UTC day)",
    )
    parser.add_argument(
        "--skip-existing",
        action="store_true",
        help="Skip the date when rows already exist in ClickHouse",
    )
    parser.add_argument(
        "--force",
        action="store_true",
        help="Reprocess even if the date already exists",
    )
    parser.add_argument(
        "--test",
        action="store_true",
        help="Run the full aggregation pipeline against mock Prometheus JSON",
    )
    parser.add_argument(
        "--mock-file",
        default=None,
        help="Optional path to mock Prometheus JSON used with --test",
    )
    return parser.parse_args(argv)


def main(argv: list[str] | None = None) -> int:
    configure_logging()
    args = parse_args(argv)

    if args.test:
        return run_test_mode(args.mock_file)

    target_date = args.date or _default_target_date()
    result = run_for_date(
        target_date,
        skip_if_exists=args.skip_existing,
        force_reprocess=args.force,
    )

    if result["status"] in {"success", "skipped"}:
        return 0
    return 1


if __name__ == "__main__":
    raise SystemExit(main())
