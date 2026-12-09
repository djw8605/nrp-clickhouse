from __future__ import annotations

from datetime import date, datetime, timezone
from decimal import Decimal
from types import SimpleNamespace

import pytest

from nrp_accounting_pipeline import etl
from nrp_accounting_pipeline.aggregation import (
    aggregate_daily_metrics,
    aggregate_namespace_usage,
    gpu_model_from_node_product_label,
    gpu_product_label_aliases,
)
from nrp_accounting_pipeline.etl import (
    GPU_MODEL_QUERY_TEMPLATE,
    GPU_NODE_PRODUCT_QUERY_TEMPLATE,
    POD_RESOURCE_METRIC_NAME,
    POD_RESOURCE_REQUESTS_QUERY_TEMPLATE,
    _query_allocated_resources,
    attach_gpu_model_names_to_resource_payload,
    attach_pod_annotations_to_resource_payload,
)


def test_attach_pod_annotations_to_resource_payload_matches_by_uid() -> None:
    resource_payload = {
        "status": "success",
        "data": {
            "result": [
                {
                    "metric": {
                        "namespace": "analytics",
                        "pod": "trainer-0",
                        "uid": "pod-uid-1",
                        "node": "gpu-node-a",
                        "resource": "cpu",
                    },
                    "value": [1700007200, "24"],
                }
            ]
        },
    }
    annotations_payload = {
        "status": "success",
        "data": {
            "result": [
                {
                    "metric": {
                        "namespace": "analytics",
                        "pod": "trainer-0",
                        "uid": "pod-uid-1",
                        "annotation_nrp_ai_username": "jane.doe",
                    },
                    "value": [1700007200, "1"],
                }
            ]
        },
    }

    enriched = attach_pod_annotations_to_resource_payload(
        resource_payload,
        annotations_payload,
    )

    metric = enriched["data"]["result"][0]["metric"]
    assert metric["pod"] == "trainer-0"
    assert metric["annotation_nrp_ai_username"] == "jane.doe"


def test_pod_resource_requests_query_bills_only_running_pods() -> None:
    query = POD_RESOURCE_REQUESTS_QUERY_TEMPLATE.format(end_ts=1769040000)

    assert query == (
        "sum_over_time((kube_pod_container_resource_requests"
        " * on(namespace, pod) group_left()"
        ' max by(namespace, pod) (kube_pod_status_phase{phase="Running"} == 1)'
        ")[1d:5m]@1769040000)"
    )


def test_gpu_model_query_template_preserves_prometheus_label_selector() -> None:
    query = GPU_MODEL_QUERY_TEMPLATE.format(end_ts=1769040000)

    assert query == 'max_over_time(DCGM_FI_DEV_GPU_UTIL{modelName!=""}[1d:5m]@1769040000)'


def test_aggregate_daily_metrics_uses_pod_level_resource_requests() -> None:
    payload = {
        "data": {
            "result": [
                {
                    "metric": {
                        "namespace": "analytics",
                        "pod": "trainer-0",
                        "uid": "pod-uid-1",
                        "node": "gpu-node-a",
                        "resource": "cpu",
                        "annotation_nrp_ai_username": "jane.doe",
                    },
                    "value": [1700007200, "24"],
                },
                {
                    "metric": {
                        "namespace": "analytics",
                        "pod": "trainer-0",
                        "uid": "pod-uid-1",
                        "node": "gpu-node-a",
                        "resource": "memory",
                        "annotation_nrp_ai_username": "jane.doe",
                    },
                    "value": [1700007200, "12000000000"],
                },
            ]
        }
    }

    rows = aggregate_daily_metrics(
        {"kube_pod_container_resource_requests": payload},
        target_date=date(2026, 4, 23),
    )

    by_resource = {row.resource: row for row in rows}
    assert by_resource["cpu"].pod_name == "trainer-0"
    assert by_resource["cpu"].pod_uid == "pod-uid-1"
    assert by_resource["cpu"].created_by == "jane.doe"
    assert by_resource["cpu"].usage == Decimal("2.000000")
    assert by_resource["cpu"].raw_resource == "cpu"
    assert by_resource["cpu"].gpu_model_name == "not_applicable"
    assert by_resource["memory"].usage == Decimal("1.000000")


def test_aggregate_daily_metrics_ignores_extended_gpu_memory_resources() -> None:
    payload = {
        "data": {
            "result": [
                {
                    "metric": {
                        "namespace": "lemn-lab",
                        "pod": "hongao-job-test-82jrc",
                        "uid": "pod-uid-1",
                        "node": "gpu-node-a",
                        "resource": "nvidia_com_gpu",
                    },
                    "value": [1765584000, "2"],
                },
                {
                    "metric": {
                        "namespace": "lemn-lab",
                        "pod": "hongao-job-test-82jrc",
                        "uid": "pod-uid-1",
                        "node": "gpu-node-a",
                        "resource": "nvidia_com_gpu_memory",
                    },
                    "value": [1765584000, "68719476736"],
                },
                {
                    "metric": {
                        "namespace": "lemn-lab",
                        "pod": "hongao-job-test-82jrc",
                        "uid": "pod-uid-1",
                        "node": "gpu-node-a",
                        "resource": "nvidia_com_gpu_mem",
                    },
                    "value": [1765584000, "80000000000"],
                },
            ]
        }
    }

    rows = aggregate_daily_metrics(
        {"kube_pod_container_resource_requests": payload},
        target_date=date(2025, 12, 12),
    )

    assert [(row.resource, row.usage) for row in rows] == [("gpu", Decimal("0.166667"))]
    assert rows[0].raw_resource == "nvidia_com_gpu"
    assert rows[0].gpu_model_name == "unknown"


def test_aggregate_daily_metrics_skips_non_finite_prometheus_samples() -> None:
    payload = {
        "data": {
            "result": [
                {
                    "metric": {
                        "namespace": "analytics",
                        "pod": "trainer-0",
                        "uid": "pod-uid-1",
                        "node": "gpu-node-a",
                        "resource": "cpu",
                        "annotation_nrp_ai_username": "jane.doe",
                    },
                    "value": [1700007200, "NaN"],
                },
                {
                    "metric": {
                        "namespace": "analytics",
                        "pod": "trainer-0",
                        "uid": "pod-uid-1",
                        "node": "gpu-node-a",
                        "resource": "memory",
                        "annotation_nrp_ai_username": "jane.doe",
                    },
                    "value": [1700007200, "Infinity"],
                },
            ]
        }
    }

    rows = aggregate_daily_metrics(
        {"kube_pod_container_resource_requests": payload},
        target_date=date(2026, 4, 23),
    )

    assert rows == []


def test_aggregate_daily_metrics_skips_out_of_range_usage_values() -> None:
    payload = {
        "data": {
            "result": [
                {
                    "metric": {
                        "namespace": "osg-opportunistic",
                        "pod": "osg-direct-694335ec-02f064-lpg45",
                        "uid": "3ca560b1-76d6-48aa-9c31-b5415132995c",
                        "node": "gpu-node-a",
                        "resource": "cpu",
                    },
                    "value": [1777602682.048, "270215977642229760"],
                }
            ]
        }
    }

    rows = aggregate_daily_metrics(
        {"kube_pod_container_resource_requests": payload},
        target_date=date(2026, 2, 21),
    )

    assert rows == []


def test_aggregate_daily_metrics_skips_implausible_cpu_request_samples() -> None:
    payload = {
        "data": {
            "result": [
                {
                    "metric": {
                        "namespace": "gp-engine-mizzou-matisziw",
                        "pod": "airflow-webserver-5d6d5cf75b-gdzdt",
                        "uid": "1350e235-1b4d-477b-ae03-8d89bb41a7d6",
                        "node": "10.244.52.130",
                        "resource": "cpu",
                    },
                    "value": [1746748800, "440234147840"],
                },
                {
                    "metric": {
                        "namespace": "gp-engine-mizzou-matisziw",
                        "pod": "airflow-redis-0",
                        "uid": "772fc955-d10e-4bc3-bb1b-080ffd8ba3f0",
                        "node": "hcc-nrp-shor-c6021.unl.edu",
                        "resource": "cpu",
                    },
                    "value": [1746748800, "1.2"],
                },
            ]
        }
    }

    rows = aggregate_daily_metrics(
        {"kube_pod_container_resource_requests": payload},
        target_date=date(2025, 5, 8),
    )

    assert [(row.pod_name, row.usage) for row in rows] == [
        ("airflow-redis-0", Decimal("0.100000"))
    ]


def test_aggregate_daily_metrics_skips_cpu_requests_above_lowered_cap() -> None:
    # A day-long request of ~3,500 cores passed the old 1M-core cap; no pod
    # legitimately requests more than the largest node (a few hundred cores).
    payload = {
        "data": {
            "result": [
                {
                    "metric": {
                        "namespace": "analytics",
                        "pod": "typo-cores",
                        "uid": "pod-uid-1",
                        "node": "cpu-node-a",
                        "resource": "cpu",
                    },
                    "value": [1746748800, "1000000"],
                }
            ]
        }
    }

    rows = aggregate_daily_metrics(
        {"kube_pod_container_resource_requests": payload},
        target_date=date(2026, 7, 10),
    )

    assert rows == []


def test_aggregate_daily_metrics_skips_implausible_gpu_request_samples() -> None:
    payload = {
        "data": {
            "result": [
                {
                    "metric": {
                        "namespace": "analytics",
                        "pod": "typo-gpus",
                        "uid": "pod-uid-1",
                        "node": "gpu-node-a",
                        "resource": "nvidia_com_gpu",
                    },
                    # 1,000 GPUs held for a full day of 5m samples.
                    "value": [1746748800, "288000"],
                },
                {
                    "metric": {
                        "namespace": "analytics",
                        "pod": "full-node",
                        "uid": "pod-uid-2",
                        "node": "gpu-node-a",
                        "resource": "nvidia_com_gpu",
                    },
                    # 8 GPUs held for a full day: plausible.
                    "value": [1746748800, "2304"],
                },
            ]
        }
    }

    rows = aggregate_daily_metrics(
        {"kube_pod_container_resource_requests": payload},
        target_date=date(2026, 7, 10),
    )

    assert [(row.pod_name, row.usage) for row in rows] == [
        ("full-node", Decimal("192.000000"))
    ]


def test_aggregate_daily_metrics_skips_implausible_memory_request_samples() -> None:
    payload = {
        "data": {
            "result": [
                {
                    "metric": {
                        "namespace": "analytics",
                        "pod": "typo-memory",
                        "uid": "pod-uid-1",
                        "node": "cpu-node-a",
                        "resource": "memory",
                    },
                    # ~1 PB requested for a full day of 5m samples.
                    "value": [1746748800, "288000000000000000"],
                },
                {
                    "metric": {
                        "namespace": "analytics",
                        "pod": "sane-memory",
                        "uid": "pod-uid-2",
                        "node": "cpu-node-a",
                        "resource": "memory",
                    },
                    "value": [1746748800, "12000000000"],
                },
            ]
        }
    }

    rows = aggregate_daily_metrics(
        {"kube_pod_container_resource_requests": payload},
        target_date=date(2026, 7, 10),
    )

    assert [(row.pod_name, row.usage) for row in rows] == [
        ("sane-memory", Decimal("1.000000"))
    ]


def test_aggregate_daily_metrics_skips_implausible_storage_request_samples() -> None:
    payload = {
        "data": {
            "result": [
                {
                    "metric": {
                        "namespace": "analytics",
                        "pod": "typo-storage",
                        "uid": "pod-uid-1",
                        "node": "cpu-node-a",
                        "resource": "ephemeral_storage",
                    },
                    "value": [1746748800, "288000000000000000"],
                }
            ]
        }
    }

    rows = aggregate_daily_metrics(
        {"kube_pod_container_resource_requests": payload},
        target_date=date(2026, 7, 10),
    )

    assert rows == []


def test_attach_gpu_model_names_to_resource_payload_matches_pod_container() -> None:
    resource_payload = {
        "data": {
            "result": [
                {
                    "metric": {
                        "namespace": "analytics",
                        "pod": "trainer-0",
                        "container": "train",
                        "node": "gpu-node-a",
                        "resource": "nvidia_com_gpu",
                    },
                    "value": [1700007200, "2"],
                }
            ]
        }
    }
    dcgm_payload = {
        "data": {
            "result": [
                {
                    "metric": {
                        "namespace": "analytics",
                        "pod": "trainer-0",
                        "container": "train",
                        "Hostname": "gpu-node-a",
                        "modelName": "NVIDIA A100-SXM4-40GB",
                    },
                    "value": [1700007200, "0"],
                }
            ]
        }
    }

    enriched = attach_gpu_model_names_to_resource_payload(resource_payload, dcgm_payload)

    assert enriched["data"]["result"][0]["metric"]["gpu_model_name"] == "NVIDIA A100-SXM4-40GB"


def test_attach_gpu_model_names_to_resource_payload_uses_single_model_node_fallback() -> None:
    resource_payload = {
        "data": {
            "result": [
                {
                    "metric": {
                        "namespace": "analytics",
                        "pod": "trainer-0",
                        "container": "train",
                        "node": "gpu-node-a",
                        "resource": "nvidia_com_gpu",
                    },
                    "value": [1700007200, "2"],
                }
            ]
        }
    }
    dcgm_payload = {
        "data": {
            "result": [
                {
                    "metric": {
                        "Hostname": "gpu-node-a",
                        "modelName": "NVIDIA H100 80GB HBM3",
                    },
                    "value": [1700007200, "0"],
                }
            ]
        }
    }

    enriched = attach_gpu_model_names_to_resource_payload(resource_payload, dcgm_payload)

    assert enriched["data"]["result"][0]["metric"]["gpu_model_name"] == "NVIDIA H100 80GB HBM3"


def test_attach_gpu_model_names_to_resource_payload_marks_mixed_models() -> None:
    resource_payload = {
        "data": {
            "result": [
                {
                    "metric": {
                        "namespace": "analytics",
                        "pod": "trainer-0",
                        "container": "train",
                        "node": "gpu-node-a",
                        "resource": "nvidia_com_gpu",
                    },
                    "value": [1700007200, "2"],
                }
            ]
        }
    }
    dcgm_payload = {
        "data": {
            "result": [
                {
                    "metric": {
                        "namespace": "analytics",
                        "pod": "trainer-0",
                        "container": "train",
                        "Hostname": "gpu-node-a",
                        "modelName": "NVIDIA A100-SXM4-40GB",
                    },
                    "value": [1700007200, "0"],
                },
                {
                    "metric": {
                        "namespace": "analytics",
                        "pod": "trainer-0",
                        "container": "train",
                        "Hostname": "gpu-node-a",
                        "modelName": "NVIDIA H100 80GB HBM3",
                    },
                    "value": [1700007200, "0"],
                },
            ]
        }
    }

    enriched = attach_gpu_model_names_to_resource_payload(resource_payload, dcgm_payload)

    assert enriched["data"]["result"][0]["metric"]["gpu_model_name"] == "mixed"


def test_attach_gpu_model_names_to_resource_payload_uses_raw_resource_fallback() -> None:
    resource_payload = {
        "data": {
            "result": [
                {
                    "metric": {
                        "namespace": "analytics",
                        "pod": "trainer-0",
                        "container": "train",
                        "node": "mixed-node-a",
                        "resource": "nvidia_com_a100",
                    },
                    "value": [1700007200, "1"],
                }
            ]
        }
    }
    dcgm_payload = {
        "data": {
            "result": [
                {
                    "metric": {
                        "Hostname": "mixed-node-a",
                        "modelName": "NVIDIA A100-SXM4-40GB",
                    },
                    "value": [1700007200, "0"],
                },
                {
                    "metric": {
                        "Hostname": "mixed-node-a",
                        "modelName": "NVIDIA H100 80GB HBM3",
                    },
                    "value": [1700007200, "0"],
                },
            ]
        }
    }

    enriched = attach_gpu_model_names_to_resource_payload(resource_payload, dcgm_payload)

    assert enriched["data"]["result"][0]["metric"]["gpu_model_name"] == "a100"


def test_aggregate_namespace_usage_preserves_gpu_model_splits() -> None:
    payload = {
        "data": {
            "result": [
                {
                    "metric": {
                        "namespace": "analytics",
                        "pod": "trainer-a",
                        "uid": "pod-uid-a",
                        "node": "gpu-node-a",
                        "resource": "nvidia_com_gpu",
                        "gpu_model_name": "NVIDIA A100-SXM4-40GB",
                    },
                    "value": [1700007200, "1"],
                },
                {
                    "metric": {
                        "namespace": "analytics",
                        "pod": "trainer-b",
                        "uid": "pod-uid-b",
                        "node": "gpu-node-a",
                        "resource": "nvidia_com_gpu",
                        "gpu_model_name": "NVIDIA H100 80GB HBM3",
                    },
                    "value": [1700007200, "1"],
                },
            ]
        }
    }

    pod_rows = aggregate_daily_metrics(
        {"kube_pod_container_resource_requests": payload},
        target_date=date(2026, 4, 23),
    )
    namespace_rows = aggregate_namespace_usage(pod_rows)

    assert [row.gpu_model_name for row in namespace_rows] == [
        "NVIDIA A100-SXM4-40GB",
        "NVIDIA H100 80GB HBM3",
    ]


# --- Node GPU product label fallback (Kata / vm-passthrough nodes) ----------

KATA_NODE = "hcc-prp-c5036.unl.edu"


def _gpu_resource_payload(
    node: str = KATA_NODE,
    resource: str = "nvidia_com_pgpu",
) -> dict:
    return {
        "data": {
            "result": [
                {
                    "metric": {
                        "namespace": "kata-ns",
                        "pod": "vm-0",
                        "container": "main",
                        "node": node,
                        "resource": resource,
                    },
                    "value": [1700007200, "12"],
                }
            ]
        }
    }


def _node_labels_payload(*node_products: tuple[str, str]) -> dict:
    return {
        "data": {
            "result": [
                {
                    "metric": {"node": node, "label_nvidia_com_gpu_product": product},
                    "value": [1700007200, "1"],
                }
                for node, product in node_products
            ]
        }
    }


def _dcgm_payload(*series_labels: dict) -> dict:
    return {
        "data": {
            "result": [
                {"metric": labels, "value": [1700007200, "0"]} for labels in series_labels
            ]
        }
    }


def _resolved_model(enriched: dict) -> str:
    return enriched["data"]["result"][0]["metric"]["gpu_model_name"]


def test_gpu_node_product_query_matches_the_other_daily_queries() -> None:
    query = GPU_NODE_PRODUCT_QUERY_TEMPLATE.format(end_ts=1769039999)

    assert query == (
        "max_over_time((max by(node, label_nvidia_com_gpu_product) "
        '(kube_node_labels{label_nvidia_com_gpu_product!=""})'
        ")[1d:5m]@1769039999)"
    )


def test_kata_pgpu_pod_takes_model_from_node_product_label() -> None:
    enriched = attach_gpu_model_names_to_resource_payload(
        _gpu_resource_payload(),
        _dcgm_payload(),
        _node_labels_payload((KATA_NODE, "NVIDIA-RTX-A6000")),
    )

    assert _resolved_model(enriched) == "NVIDIA RTX A6000"


def test_kata_pgpu_pod_on_unlabelled_node_keeps_raw_resource_fallback() -> None:
    enriched = attach_gpu_model_names_to_resource_payload(
        _gpu_resource_payload(),
        _dcgm_payload(),
        _node_labels_payload(("some-other-node", "NVIDIA-RTX-A6000")),
    )

    assert _resolved_model(enriched) == "pgpu"


def test_node_product_label_is_optional() -> None:
    enriched = attach_gpu_model_names_to_resource_payload(
        _gpu_resource_payload(),
        _dcgm_payload(),
    )

    assert _resolved_model(enriched) == "pgpu"


def test_dcgm_pod_join_wins_over_node_product_label() -> None:
    enriched = attach_gpu_model_names_to_resource_payload(
        _gpu_resource_payload(),
        _dcgm_payload(
            {
                "namespace": "kata-ns",
                "pod": "vm-0",
                "container": "main",
                "Hostname": KATA_NODE,
                "modelName": "NVIDIA RTX A6000",
            }
        ),
        _node_labels_payload((KATA_NODE, "NVIDIA-GeForce-RTX-3090")),
    )

    assert _resolved_model(enriched) == "NVIDIA RTX A6000"


def test_dcgm_host_wins_over_stale_node_product_label() -> None:
    enriched = attach_gpu_model_names_to_resource_payload(
        _gpu_resource_payload(),
        _dcgm_payload({"Hostname": KATA_NODE, "modelName": "NVIDIA L40S"}),
        _node_labels_payload((KATA_NODE, "NVIDIA-GeForce-RTX-3090")),
    )

    assert _resolved_model(enriched) == "NVIDIA L40S"


def test_node_product_label_wins_over_typed_raw_resource() -> None:
    enriched = attach_gpu_model_names_to_resource_payload(
        _gpu_resource_payload(resource="nvidia_com_GA102_GEFORCE_RTX_3090"),
        _dcgm_payload(),
        _node_labels_payload((KATA_NODE, "NVIDIA-GeForce-RTX-3090")),
    )

    assert _resolved_model(enriched) == "NVIDIA GeForce RTX 3090"


def test_node_product_label_is_ignored_where_dcgm_saw_several_models() -> None:
    # A node label names one product; DCGM proves this node has two, so the
    # label can't say which one the pod got.
    enriched = attach_gpu_model_names_to_resource_payload(
        _gpu_resource_payload(resource="nvidia_com_a100"),
        _dcgm_payload(
            {"Hostname": KATA_NODE, "modelName": "NVIDIA A100-SXM4-40GB"},
            {"Hostname": KATA_NODE, "modelName": "NVIDIA H100 80GB HBM3"},
        ),
        _node_labels_payload((KATA_NODE, "NVIDIA-H100-80GB-HBM3")),
    )

    assert _resolved_model(enriched) == "a100"


def test_node_with_two_product_labels_in_one_day_is_ambiguous() -> None:
    enriched = attach_gpu_model_names_to_resource_payload(
        _gpu_resource_payload(),
        _dcgm_payload(),
        _node_labels_payload(
            (KATA_NODE, "NVIDIA-RTX-A6000"),
            (KATA_NODE, "NVIDIA-GeForce-RTX-3090"),
        ),
    )

    assert _resolved_model(enriched) == "pgpu"


def test_non_gpu_resources_ignore_node_product_label() -> None:
    enriched = attach_gpu_model_names_to_resource_payload(
        _gpu_resource_payload(resource="cpu"),
        _dcgm_payload(),
        _node_labels_payload((KATA_NODE, "NVIDIA-RTX-A6000")),
    )

    assert _resolved_model(enriched) == "not_applicable"


@pytest.mark.parametrize(
    ("label", "expected"),
    [
        ("NVIDIA-RTX-A6000", "NVIDIA RTX A6000"),
        ("NVIDIA-A100-80GB-PCIe", "NVIDIA A100 80GB PCIe"),
        ("NVIDIA-A100-SXM4-40GB", "NVIDIA A100-SXM4-40GB"),
        ("NVIDIA-A100-SXM4-80GB", "NVIDIA A100-SXM4-80GB"),
        ("Tesla-V100-PCIE-32GB", "Tesla V100-PCIE-32GB"),
        ("NVIDIA-TITAN-X-Pascal", "NVIDIA TITAN X (Pascal)"),
        (
            "NVIDIA-RTX-PRO-6000-Blackwell-Max-Q-Workstation-Edition",
            "NVIDIA RTX PRO 6000 Blackwell Max-Q Workstation Edition",
        ),
        ("Tesla-T4", "Tesla T4"),
        ("NVIDIA-A100-80GB-PCIe-MIG-1g.10gb", "NVIDIA A100 80GB PCIe MIG 1g.10gb"),
        ("NVIDIA-GeForce-RTX-3090-SHARED", "NVIDIA GeForce RTX 3090"),
        ("", None),
    ],
)
def test_gpu_model_from_node_product_label_uses_dcgm_spelling(label, expected) -> None:
    aliases = gpu_product_label_aliases(())

    assert gpu_model_from_node_product_label(label, aliases) == expected


# DCGM modelName values already stored in ClickHouse gpu_model_name (2024-01-01
# to 2026-12-09).  The node label of each must resolve to the same string, or a
# model would split into two rows.
STORED_DCGM_MODEL_NAMES = [
    "NVIDIA A10",
    "NVIDIA A100 80GB PCIe",
    "NVIDIA A100-PCIE-40GB",
    "NVIDIA A100-SXM4-80GB",
    "NVIDIA A40",
    "NVIDIA GH200 480GB",
    "NVIDIA GeForce GTX 1070",
    "NVIDIA GeForce GTX 1080",
    "NVIDIA GeForce GTX 1080 Ti",
    "NVIDIA GeForce RTX 2080 Ti",
    "NVIDIA GeForce RTX 3090",
    "NVIDIA GeForce RTX 4090",
    "NVIDIA H100 80GB HBM3",
    "NVIDIA H100 NVL",
    "NVIDIA H200 NVL",
    "NVIDIA L4",
    "NVIDIA L40",
    "NVIDIA L40S",
    "NVIDIA RTX 4000 Ada Generation",
    "NVIDIA RTX 5000 Ada Generation",
    "NVIDIA RTX A4000",
    "NVIDIA RTX A5000",
    "NVIDIA RTX A6000",
    "NVIDIA RTX PRO 6000 Blackwell Max-Q Workstation Edition",
    "NVIDIA TITAN RTX",
    "NVIDIA TITAN X (Pascal)",
    "NVIDIA TITAN Xp",
    "Quadro M4000",
    "Quadro RTX 6000",
    "Quadro RTX 8000",
    "Tesla M10",
    "Tesla T4",
    "Tesla V100-PCIE-16GB",
    "Tesla V100-SXM2-16GB",
    "Tesla V100-SXM2-32GB",
]


@pytest.mark.parametrize("model_name", STORED_DCGM_MODEL_NAMES)
def test_node_product_label_resolves_to_the_stored_dcgm_spelling(model_name) -> None:
    # GPU Feature Discovery's label: spaces become dashes, parentheses dropped.
    label = "-".join(model_name.split()).replace("(", "").replace(")", "")
    aliases = gpu_product_label_aliases(())

    assert gpu_model_from_node_product_label(label, aliases) == model_name


def test_node_product_label_prefers_same_day_dcgm_spelling() -> None:
    enriched = attach_gpu_model_names_to_resource_payload(
        _gpu_resource_payload(),
        _dcgm_payload({"Hostname": "runc-node", "modelName": "NVIDIA Future-X1 96GB"}),
        _node_labels_payload((KATA_NODE, "NVIDIA-Future-X1-96GB")),
    )

    assert _resolved_model(enriched) == "NVIDIA Future-X1 96GB"


def _fake_prometheus(node_labels_payload=None, node_labels_error=None):
    queries: list[str] = []

    def fake_query_prometheus(query, **_kwargs):
        queries.append(query)
        if query.startswith("sum_over_time((kube_pod_container_resource_requests"):
            return _gpu_resource_payload()
        if "kube_node_labels" in query:
            if node_labels_error is not None:
                raise node_labels_error
            return node_labels_payload
        return {"data": {"result": []}}

    return fake_query_prometheus, queries


def test_query_allocated_resources_resolves_kata_model_from_node_labels(monkeypatch) -> None:
    fake, queries = _fake_prometheus(
        node_labels_payload=_node_labels_payload((KATA_NODE, "NVIDIA-RTX-A6000"))
    )
    monkeypatch.setattr(etl, "query_prometheus", fake)
    midnight = datetime(2026, 12, 9, tzinfo=timezone.utc)

    results = _query_allocated_resources(
        end_ts=midnight,
        settings=SimpleNamespace(PROMETHEUS_TIMEOUT_SECONDS=1, RETRY_LIMIT=1),
    )

    assert GPU_NODE_PRODUCT_QUERY_TEMPLATE.format(end_ts=int(midnight.timestamp()) - 1) in queries
    assert _resolved_model(results[POD_RESOURCE_METRIC_NAME]) == "NVIDIA RTX A6000"


def test_query_allocated_resources_tolerates_node_label_query_failure(monkeypatch) -> None:
    fake, _ = _fake_prometheus(node_labels_error=RuntimeError("thanos timeout"))
    monkeypatch.setattr(etl, "query_prometheus", fake)

    results = _query_allocated_resources(
        end_ts=datetime(2026, 12, 9, tzinfo=timezone.utc),
        settings=SimpleNamespace(PROMETHEUS_TIMEOUT_SECONDS=1, RETRY_LIMIT=1),
    )

    assert _resolved_model(results[POD_RESOURCE_METRIC_NAME]) == "pgpu"
