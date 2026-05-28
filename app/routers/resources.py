from fastapi import APIRouter, HTTPException
from kubernetes import client, config
from kubernetes.config.config_exception import ConfigException
from typing import List, Dict, Any, Optional
import re

router = APIRouter(
    prefix="/kube",
)

def _load_kube_config() -> None:
    """Load Kubernetes config, falling back to in-cluster config if needed."""
    try:
        config.load_kube_config()
    except ConfigException:
        # Fallback for workloads running inside a Kubernetes cluster.
        config.load_incluster_config()

def _format_selector(selector) -> str:
    if not selector:
        return "<none>"
    parts = []
    if getattr(selector, "match_labels", None):
        parts.extend(f"{k}={v}" for k, v in selector.match_labels.items())
    if getattr(selector, "match_expressions", None):
        for expr in selector.match_expressions:
            parts.append(f"{expr.key} {expr.operator} {expr.values}")
    return ",".join(parts) if parts else "<none>"


def _describe_deployment(d) -> Dict[str, Any]:
    """Build a dict resembling `kubectl describe deployment` output."""
    spec = d.spec
    status = d.status
    meta = d.metadata

    strategy: Dict[str, Any] = {"type": spec.strategy.type if spec.strategy else None}
    if spec.strategy and spec.strategy.rolling_update:
        ru = spec.strategy.rolling_update
        strategy["rolling_update"] = {
            "max_surge": ru.max_surge,
            "max_unavailable": ru.max_unavailable,
        }

    containers = []
    pod_spec = spec.template.spec if spec.template else None
    if pod_spec:
        for c in pod_spec.containers:
            containers.append({
                "name": c.name,
                "image": c.image,
                "ports": [
                    {"container_port": p.container_port, "protocol": p.protocol}
                    for p in (c.ports or [])
                ],
                "args": c.args,
                "command": c.command,
                "env": [
                    {"name": e.name, "value": e.value}
                    for e in (c.env or [])
                ],
                "resources": {
                    "limits": c.resources.limits if c.resources else None,
                    "requests": c.resources.requests if c.resources else None,
                } if c.resources else None,
                "volume_mounts": [
                    {"name": vm.name, "mount_path": vm.mount_path, "read_only": vm.read_only}
                    for vm in (c.volume_mounts or [])
                ],
            })

    conditions = []
    if status and status.conditions:
        for cond in status.conditions:
            conditions.append({
                "type": cond.type,
                "status": cond.status,
                "reason": cond.reason,
                "message": cond.message,
                "last_update_time": cond.last_update_time.isoformat() if cond.last_update_time else None,
                "last_transition_time": cond.last_transition_time.isoformat() if cond.last_transition_time else None,
            })

    return {
        "name": meta.name,
        "namespace": meta.namespace,
        "creation_timestamp": meta.creation_timestamp.isoformat() if meta.creation_timestamp else None,
        "labels": meta.labels or {},
        "annotations": meta.annotations or {},
        "selector": _format_selector(spec.selector),
        "replicas": {
            "desired": spec.replicas,
            "updated": status.updated_replicas if status else None,
            "ready": status.ready_replicas if status else None,
            "available": status.available_replicas if status else None,
            "unavailable": status.unavailable_replicas if status else None,
        },
        "strategy": strategy,
        "min_ready_seconds": spec.min_ready_seconds,
        "revision_history_limit": spec.revision_history_limit,
        "pod_template": {
            "labels": spec.template.metadata.labels if spec.template and spec.template.metadata else {},
            "service_account": pod_spec.service_account_name if pod_spec else None,
            "node_selector": pod_spec.node_selector if pod_spec else None,
            "containers": containers,
            "volumes": [v.name for v in (pod_spec.volumes or [])] if pod_spec else [],
        },
        "conditions": conditions,
        "observed_generation": status.observed_generation if status else None,
    }


@router.get("/list_pods", summary="List pods in all namespaces", response_model=List[str])
async def list_pods(namespace: Optional[str] = None) -> List[str]:
    """List pods in all namespaces."""
    _load_kube_config()

    v1 = client.CoreV1Api()
    if namespace:
        pods = v1.list_namespaced_pod(namespace=namespace, watch=False)
    else:
        pods = v1.list_pod_for_all_namespaces(watch=False)
    pod_names = [f"{pod.metadata.namespace}/{pod.metadata.name}" for pod in pods.items]
    return pod_names

@router.get("/list_deployments", summary="List deployments in all namespaces", response_model=List[str])
async def list_deployments(namespace: Optional[str] = None) -> List[str]:
    """List deployments in all namespaces"""
    _load_kube_config()

    apps_v1 = client.AppsV1Api()
    if namespace:
        deployments = apps_v1.list_namespaced_deployment(namespace=namespace, watch=False)
    else:
        deployments = apps_v1.list_deployment_for_all_namespaces(watch=False)

    deployment_names = [f"{d.metadata.namespace}/{d.metadata.name}" for d in deployments.items]
    return deployment_names


@router.get(
    "/pod_logs",
    summary="Fetch logs from a pod",
)
async def pod_logs(
    name: str,
    namespace: str,
    container: Optional[str] = None,
    tail_lines: Optional[int] = 100,
    previous: bool = False,
    since_seconds: Optional[int] = None,
    timestamps: bool = False,
) -> Dict[str, Any]:
    """Return logs for a pod, similar to `kubectl logs`.

    Query params:
    - name: pod name (required)
    - namespace: pod namespace (required)
    - container: container name (required if pod has multiple containers)
    - tail_lines: number of lines from the end of the logs to show (default 100, use 0 for all)
    - previous: return logs from the previous terminated container instance
    - since_seconds: only return logs newer than this many seconds
    - timestamps: include RFC3339 timestamps on each log line
    """
    _load_kube_config()
    v1 = client.CoreV1Api()

    kwargs: Dict[str, Any] = {
        "name": name,
        "namespace": namespace,
        "previous": previous,
        "timestamps": timestamps,
    }
    if container:
        kwargs["container"] = container
    if tail_lines and tail_lines > 0:
        kwargs["tail_lines"] = tail_lines
    if since_seconds:
        kwargs["since_seconds"] = since_seconds

    try:
        logs = v1.read_namespaced_pod_log(**kwargs)
    except client.ApiException as e:
        raise HTTPException(status_code=e.status or 500, detail=e.reason or str(e))

    return {
        "pod": f"{namespace}/{name}",
        "container": container,
        "lines": logs.splitlines(),
    }


@router.get(
    "/describe_deployments",
    summary="Describe all deployments in all namespaces",
    response_model=List[Dict[str, Any]],
)
async def describe_deployments(namespace: Optional[str] = None) -> List[Dict[str, Any]]:
    """Return details for all deployments, similar to `kubectl describe deployment`.

    Optionally filter by namespace via the `namespace` query parameter.
    """
    _load_kube_config()

    apps_v1 = client.AppsV1Api()
    if namespace:
        deployments = apps_v1.list_namespaced_deployment(namespace=namespace, watch=False)
    else:
        deployments = apps_v1.list_deployment_for_all_namespaces(watch=False)

    return [_describe_deployment(d) for d in deployments.items]


# ---------------------------------------------------------------------------
# kubectl top equivalents (requires metrics-server in the cluster)
# ---------------------------------------------------------------------------

_CPU_RE = re.compile(r"^(\d+(?:\.\d+)?)([a-zA-Z]*)$")
_MEM_UNITS = {
    "": 1, "k": 1_000, "M": 1_000_000, "G": 1_000_000_000,
    "T": 1_000_000_000_000, "P": 1_000_000_000_000_000,
    "Ki": 1024, "Mi": 1024 ** 2, "Gi": 1024 ** 3,
    "Ti": 1024 ** 4, "Pi": 1024 ** 5,
}


def _parse_cpu_to_millicores(value: Optional[str]) -> Optional[float]:
    """Convert a Kubernetes CPU quantity to millicores.

    Supports: '100m', '1', '1.5', '250000u' (micro), '500000000n' (nano).
    """
    if value is None:
        return None
    m = _CPU_RE.match(str(value).strip())
    if not m:
        return None
    num, unit = float(m.group(1)), m.group(2)
    if unit == "" :
        return num * 1000           # cores -> millicores
    if unit == "m":
        return num                  # already millicores
    if unit == "u":
        return num / 1000           # microcores -> millicores
    if unit == "n":
        return num / 1_000_000      # nanocores -> millicores
    return None


def _parse_memory_to_bytes(value: Optional[str]) -> Optional[int]:
    """Convert a Kubernetes memory quantity to bytes (e.g. '256Mi', '2Gi', '1000k')."""
    if value is None:
        return None
    s = str(value).strip()
    # Find split between number and unit
    for i, ch in enumerate(s):
        if ch.isalpha():
            num_part, unit = s[:i], s[i:]
            break
    else:
        num_part, unit = s, ""
    try:
        num = float(num_part)
    except ValueError:
        return None
    mult = _MEM_UNITS.get(unit)
    if mult is None:
        return None
    return int(num * mult)


def _sum_container_resources(containers, field: str) -> Dict[str, Optional[float]]:
    """Sum CPU and memory across a pod spec's containers for `requests` or `limits`."""
    cpu_milli = 0.0
    mem_bytes = 0
    any_cpu = any_mem = False
    for c in containers or []:
        res = getattr(c, "resources", None)
        if not res:
            continue
        qty = getattr(res, field, None) or {}
        cpu = _parse_cpu_to_millicores(qty.get("cpu"))
        mem = _parse_memory_to_bytes(qty.get("memory"))
        if cpu is not None:
            cpu_milli += cpu
            any_cpu = True
        if mem is not None:
            mem_bytes += mem
            any_mem = True
    return {
        "cpu_millicores": cpu_milli if any_cpu else None,
        "memory_bytes": mem_bytes if any_mem else None,
    }


def _pct(used: Optional[float], total: Optional[float]) -> Optional[float]:
    if used is None or not total:
        return None
    return round((used / total) * 100, 2)


def _metrics_api():
    """Return a CustomObjectsApi client for metrics.k8s.io (metrics-server)."""
    return client.CustomObjectsApi()


@router.get(
    "/top_nodes",
    summary="kubectl top nodes — CPU/memory usage per node",
)
async def top_nodes() -> Dict[str, Any]:
    """Return per-node CPU/memory usage and capacity, mirroring `kubectl top nodes`.

    Requires the `metrics-server` addon to be installed in the cluster.
    """
    _load_kube_config()
    core_v1 = client.CoreV1Api()

    # Allocatable capacity per node
    nodes = core_v1.list_node().items
    capacity: Dict[str, Dict[str, Optional[float]]] = {}
    for n in nodes:
        alloc = (n.status.allocatable or {}) if n.status else {}
        capacity[n.metadata.name] = {
            "cpu_millicores": _parse_cpu_to_millicores(alloc.get("cpu")),
            "memory_bytes": _parse_memory_to_bytes(alloc.get("memory")),
        }

    # Current usage from metrics-server
    try:
        metrics = _metrics_api().list_cluster_custom_object(
            group="metrics.k8s.io", version="v1beta1", plural="nodes"
        )
    except client.ApiException as e:
        raise HTTPException(
            status_code=e.status or 500,
            detail=f"metrics-server unavailable: {e.reason or str(e)}. "
                   "Install with `minikube addons enable metrics-server` "
                   "or `kubectl apply -f https://github.com/kubernetes-sigs/metrics-server/releases/latest/download/components.yaml`.",
        )

    rows: List[Dict[str, Any]] = []
    for item in metrics.get("items", []):
        name = item["metadata"]["name"]
        usage = item.get("usage", {})
        cpu_used = _parse_cpu_to_millicores(usage.get("cpu"))
        mem_used = _parse_memory_to_bytes(usage.get("memory"))
        cap = capacity.get(name, {})
        rows.append({
            "node": name,
            "cpu": {
                "used_millicores": cpu_used,
                "capacity_millicores": cap.get("cpu_millicores"),
                "percent": _pct(cpu_used, cap.get("cpu_millicores")),
            },
            "memory": {
                "used_bytes": mem_used,
                "used_mib": round(mem_used / (1024 ** 2), 1) if mem_used is not None else None,
                "capacity_bytes": cap.get("memory_bytes"),
                "capacity_mib": round(cap["memory_bytes"] / (1024 ** 2), 1)
                                if cap.get("memory_bytes") else None,
                "percent": _pct(mem_used, cap.get("memory_bytes")),
            },
        })

    rows.sort(key=lambda r: r["node"])
    return {"items": rows, "count": len(rows)}


@router.get(
    "/top_pods",
    summary="kubectl top pods — CPU/memory usage per pod (optionally per container)",
)
async def top_pods(
    namespace: Optional[str] = None,
    containers: bool = False,
) -> Dict[str, Any]:
    """Return per-pod (and optionally per-container) CPU/memory usage.

    Mirrors `kubectl top pods [-n NAMESPACE] [--containers]`.
    Also includes requests/limits and % of requests for quick health checks.
    Requires the `metrics-server` addon in the cluster.
    """
    _load_kube_config()
    core_v1 = client.CoreV1Api()

    # Build requests/limits lookup per pod from pod specs
    if namespace:
        pods = core_v1.list_namespaced_pod(namespace=namespace).items
    else:
        pods = core_v1.list_pod_for_all_namespaces().items

    spec_lookup: Dict[str, Dict[str, Any]] = {}
    for p in pods:
        key = f"{p.metadata.namespace}/{p.metadata.name}"
        cs = (p.spec.containers if p.spec else []) or []
        spec_lookup[key] = {
            "requests": _sum_container_resources(cs, "requests"),
            "limits": _sum_container_resources(cs, "limits"),
        }

    # Fetch live usage from metrics-server
    try:
        if namespace:
            metrics = _metrics_api().list_namespaced_custom_object(
                group="metrics.k8s.io", version="v1beta1",
                namespace=namespace, plural="pods",
            )
        else:
            metrics = _metrics_api().list_cluster_custom_object(
                group="metrics.k8s.io", version="v1beta1", plural="pods",
            )
    except client.ApiException as e:
        raise HTTPException(
            status_code=e.status or 500,
            detail=f"metrics-server unavailable: {e.reason or str(e)}. "
                   "Install with `minikube addons enable metrics-server`.",
        )

    rows: List[Dict[str, Any]] = []
    for item in metrics.get("items", []):
        ns = item["metadata"]["namespace"]
        name = item["metadata"]["name"]
        key = f"{ns}/{name}"
        spec = spec_lookup.get(key, {"requests": {}, "limits": {}})

        # Aggregate container usage
        pod_cpu = 0.0
        pod_mem = 0
        per_container = []
        for c in item.get("containers", []):
            cu = _parse_cpu_to_millicores(c.get("usage", {}).get("cpu")) or 0.0
            mu = _parse_memory_to_bytes(c.get("usage", {}).get("memory")) or 0
            pod_cpu += cu
            pod_mem += mu
            if containers:
                per_container.append({
                    "name": c.get("name"),
                    "cpu_millicores": cu,
                    "memory_bytes": mu,
                    "memory_mib": round(mu / (1024 ** 2), 1),
                })

        req = spec["requests"]
        lim = spec["limits"]
        row: Dict[str, Any] = {
            "namespace": ns,
            "pod": name,
            "cpu": {
                "used_millicores": round(pod_cpu, 2),
                "requests_millicores": req.get("cpu_millicores"),
                "limits_millicores": lim.get("cpu_millicores"),
                "percent_of_request": _pct(pod_cpu, req.get("cpu_millicores")),
                "percent_of_limit": _pct(pod_cpu, lim.get("cpu_millicores")),
            },
            "memory": {
                "used_bytes": pod_mem,
                "used_mib": round(pod_mem / (1024 ** 2), 1),
                "requests_bytes": req.get("memory_bytes"),
                "limits_bytes": lim.get("memory_bytes"),
                "percent_of_request": _pct(pod_mem, req.get("memory_bytes")),
                "percent_of_limit": _pct(pod_mem, lim.get("memory_bytes")),
            },
        }
        if containers:
            row["containers"] = per_container
        rows.append(row)

    rows.sort(key=lambda r: (r["namespace"], r["pod"]))
    return {"items": rows, "count": len(rows)}


@router.get(
    "/cluster_health",
    summary="Quick cluster health snapshot (nodes + pod phases + top usage)",
)
async def cluster_health() -> Dict[str, Any]:
    """One-shot cluster health summary: node Ready status, pod phase counts,
    and aggregate CPU/memory usage if metrics-server is available."""
    _load_kube_config()
    core_v1 = client.CoreV1Api()

    # Nodes
    nodes = core_v1.list_node().items
    node_summary = []
    ready_nodes = 0
    for n in nodes:
        ready = "Unknown"
        for cond in (n.status.conditions or []) if n.status else []:
            if cond.type == "Ready":
                ready = cond.status
                break
        if ready == "True":
            ready_nodes += 1
        node_summary.append({
            "name": n.metadata.name,
            "ready": ready,
            "kubelet_version": n.status.node_info.kubelet_version if n.status and n.status.node_info else None,
        })

    # Pod phases
    pods = core_v1.list_pod_for_all_namespaces().items
    phase_counts: Dict[str, int] = {}
    not_ready_pods: List[str] = []
    restarts_top: List[Dict[str, Any]] = []
    for p in pods:
        phase = p.status.phase if p.status else "Unknown"
        phase_counts[phase] = phase_counts.get(phase, 0) + 1
        # Ready condition
        ready = False
        for cond in (p.status.conditions or []) if p.status else []:
            if cond.type == "Ready" and cond.status == "True":
                ready = True
                break
        if not ready and phase not in ("Succeeded",):
            not_ready_pods.append(f"{p.metadata.namespace}/{p.metadata.name}")
        # Restart counts
        total_restarts = sum(
            (cs.restart_count or 0) for cs in (p.status.container_statuses or [])
        ) if p.status else 0
        if total_restarts > 0:
            restarts_top.append({
                "pod": f"{p.metadata.namespace}/{p.metadata.name}",
                "restarts": total_restarts,
            })

    restarts_top.sort(key=lambda r: r["restarts"], reverse=True)

    # Try to enrich with metrics
    cluster_cpu_used = cluster_mem_used = 0.0
    metrics_available = True
    try:
        node_metrics = _metrics_api().list_cluster_custom_object(
            group="metrics.k8s.io", version="v1beta1", plural="nodes"
        )
        for item in node_metrics.get("items", []):
            cluster_cpu_used += _parse_cpu_to_millicores(item.get("usage", {}).get("cpu")) or 0
            cluster_mem_used += _parse_memory_to_bytes(item.get("usage", {}).get("memory")) or 0
    except client.ApiException:
        metrics_available = False

    cluster_cpu_cap = sum(_parse_cpu_to_millicores((n.status.allocatable or {}).get("cpu")) or 0 for n in nodes)
    cluster_mem_cap = sum(_parse_memory_to_bytes((n.status.allocatable or {}).get("memory")) or 0 for n in nodes)

    return {
        "nodes": {
            "total": len(nodes),
            "ready": ready_nodes,
            "items": node_summary,
        },
        "pods": {
            "total": len(pods),
            "phases": phase_counts,
            "not_ready": not_ready_pods,
            "top_restarts": restarts_top[:5],
        },
        "usage": {
            "metrics_server_available": metrics_available,
            "cpu": {
                "used_millicores": round(cluster_cpu_used, 2) if metrics_available else None,
                "capacity_millicores": cluster_cpu_cap,
                "percent": _pct(cluster_cpu_used, cluster_cpu_cap) if metrics_available else None,
            },
            "memory": {
                "used_mib": round(cluster_mem_used / (1024 ** 2), 1) if metrics_available else None,
                "capacity_mib": round(cluster_mem_cap / (1024 ** 2), 1) if cluster_mem_cap else None,
                "percent": _pct(cluster_mem_used, cluster_mem_cap) if metrics_available else None,
            },
        },
    }


