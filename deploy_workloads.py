import time
import requests
from kubernetes import client, config
from kubernetes.client.rest import ApiException
from kubernetes.utils import parse_quantity

PROMETHEUS = "http://localhost:9090"
NAMESPACE = "workload-demo"

WEIGHTS = {"cpu": 0.40, "memory": 0.30, "disk": 0.15, "network": 0.15}

# Tune these to the actual node filesystem and network link. Network metrics are traffic rates, not true link utilization unless this capacity is accurate.
DISK_MOUNTPOINT = "/data"
DISK_FSTYPE = "ext4"
NETWORK_CAPACITY_BYTES_PER_SEC = 100 * 1024 * 1024  # assumed 100 MiB/s per worker
SOFT_LIMIT_PERCENT = 80.0
HARD_LIMIT_PERCENT = 95.0
OVERLOAD_PENALTY_WEIGHT = 0.20

# Original workloads plus CPU-, memory-, disk-, and network-heavy workloads.
# Disk-heavy Pods write temporary files; network-heavy Pods repeatedly download test data.
WORKLOADS = [
    {
        "name": "light-workload",
        "image": "busybox:1.36",
        "command": ["sh", "-c", "while true; do sleep 10; done"],
        "cpu": 100, "memory": 32, "disk_demand_mi": 1, "network_demand_mbps": 0.1,
        "cpu_limit": "200m", "memory_limit": "64Mi",
    },
    {
        "name": "cpu-workload",
        "image": "busybox:1.36",
        "command": ["sh", "-c", "while true; do :; done"],
        "cpu": 300, "memory": 64, "disk_demand_mi": 1, "network_demand_mbps": 0.1,
        "cpu_limit": "500m", "memory_limit": "128Mi",
    },
    {
        "name": "memory-workload",
        "image": "busybox:1.36",
        "command": ["sh", "-c", "dd if=/dev/zero of=/dev/shm/blob bs=1M count=32; sleep 3600"],
        "cpu": 100, "memory": 64, "disk_demand_mi": 1, "network_demand_mbps": 0.1,
        "cpu_limit": "200m", "memory_limit": "128Mi",
        "memory_size": "48Mi", "memory_fill_mi": 32,
    },
    {
        "name": "cpu-heavy-1",
        "image": "busybox:1.36",
        "command": ["sh", "-c", "while true; do :; done"],
        "cpu": 1500, "memory": 256,
        "disk_demand_mi": 1, "network_demand_mbps": 0.1,
        "cpu_limit": "2000m", "memory_limit": "512Mi",
    },
    {
        "name": "cpu-heavy-2",
        "image": "busybox:1.36",
        "command": ["sh", "-c", "while true; do :; done"],
        "cpu": 1500, "memory": 256,
        "disk_demand_mi": 1, "network_demand_mbps": 0.1,
        "cpu_limit": "2000m", "memory_limit": "512Mi",
    },
    {
        "name": "cpu-heavy-3",
        "image": "busybox:1.36",
        "command": ["sh", "-c", "while true; do :; done"],
        "cpu": 1500, "memory": 256,
        "disk_demand_mi": 1, "network_demand_mbps": 0.1,
        "cpu_limit": "2000m", "memory_limit": "512Mi",
    },
    {
        "name": "memory-heavy-1",
        "image": "busybox:1.36",
        "command": ["sh", "-c", "dd if=/dev/zero of=/dev/shm/blob bs=1M count=512; sleep 3600"],
        "cpu": 200, "memory": 768,
        "disk_demand_mi": 1, "network_demand_mbps": 0.1,
        "cpu_limit": "500m", "memory_limit": "900Mi",
        "memory_size": "600Mi", "memory_fill_mi": 512,
    },
    {
        "name": "memory-heavy-2",
        "image": "busybox:1.36",
        "command": ["sh", "-c", "dd if=/dev/zero of=/dev/shm/blob bs=1M count=512; sleep 3600"],
        "cpu": 200, "memory": 768,
        "disk_demand_mi": 1, "network_demand_mbps": 0.1,
        "cpu_limit": "500m", "memory_limit": "900Mi",
        "memory_size": "600Mi", "memory_fill_mi": 512,
    },
    {
        "name": "memory-heavy-3",
        "image": "busybox:1.36",
        "command": ["sh", "-c", "dd if=/dev/zero of=/dev/shm/blob bs=1M count=512; sleep 3600"],
        "cpu": 200, "memory": 768,
        "disk_demand_mi": 1, "network_demand_mbps": 0.1,
        "cpu_limit": "500m", "memory_limit": "900Mi",
        "memory_size": "600Mi", "memory_fill_mi": 512,
    },
    {
        "name": "disk-heavy-1",
        "image": "busybox:1.36",
        "command": ["sh", "-c", "dd if=/dev/zero of=/disk-data.bin bs=1M count=256; sync; sleep 3600"],
        "cpu": 200, "memory": 128,
        "disk_demand_mi": 256, "network_demand_mbps": 0.1,
        "cpu_limit": "500m", "memory_limit": "256Mi",
        "disk_size": "300Mi",
    },
    {
        "name": "disk-heavy-2",
        "image": "busybox:1.36",
        "command": ["sh", "-c", "dd if=/dev/zero of=/disk-data.bin bs=1M count=256; sync; sleep 3600"],
        "cpu": 200, "memory": 128,
        "disk_demand_mi": 256, "network_demand_mbps": 0.1,
        "cpu_limit": "500m", "memory_limit": "256Mi",
        "disk_size": "300Mi",
    },
    {
        "name": "disk-heavy-3",
        "image": "busybox:1.36",
        "command": ["sh", "-c", "dd if=/dev/zero of=/disk-data.bin bs=1M count=256; sync; sleep 3600"],
        "cpu": 200, "memory": 128,
        "disk_demand_mi": 256, "network_demand_mbps": 0.1,
        "cpu_limit": "500m", "memory_limit": "256Mi",
        "disk_size": "300Mi",
    },
    {
        "name": "network-heavy-1",
        "image": "busybox:1.36",
        "command": ["sh", "-c", "while true; do wget -q -O /dev/null http://speedtest.tele2.net/1MB.zip || sleep 2; done"],
        "cpu": 200, "memory": 128,
        "disk_demand_mi": 1, "network_demand_mbps": 8.0,
        "cpu_limit": "500m", "memory_limit": "256Mi",
    },
    {
        "name": "network-heavy-2",
        "image": "busybox:1.36",
        "command": ["sh", "-c", "while true; do wget -q -O /dev/null http://speedtest.tele2.net/1MB.zip || sleep 2; done"],
        "cpu": 200, "memory": 128,
        "disk_demand_mi": 1, "network_demand_mbps": 8.0,
        "cpu_limit": "500m", "memory_limit": "256Mi",
    },
    {
        "name": "network-heavy-3",
        "image": "busybox:1.36",
        "command": ["sh", "-c", "while true; do wget -q -O /dev/null http://speedtest.tele2.net/1MB.zip || sleep 2; done"],
        "cpu": 200, "memory": 128,
        "disk_demand_mi": 1, "network_demand_mbps": 8.0,
        "cpu_limit": "500m", "memory_limit": "256Mi",
    },
]


def prom_query(query):
    response = requests.get(
        f"{PROMETHEUS}/api/v1/query", params={"query": query}, timeout=10
    )
    response.raise_for_status()
    data = response.json()
    if data.get("status") != "success":
        raise RuntimeError(f"Prometheus query failed: {query}")
    results = data["data"]["result"]
    if not results:
        return None
    return sum(float(item["value"][1]) for item in results)


def get_node_metrics(ip):
    selector = f'instance=~".*{ip}.*"'
    cpu = prom_query(
        f'100 * (1 - avg(rate(node_cpu_seconds_total'
        f'{{mode="idle",{selector}}}[5m])))'
    )
    memory = prom_query(
        f'100 * (1 - avg(node_memory_MemAvailable_bytes'
        f'{{{selector}}}) / avg(node_memory_MemTotal_bytes'
        f'{{{selector}}}))'
    )
    disk = prom_query(
        f'100 * (1 - avg(node_filesystem_avail_bytes'
        f'{{mountpoint="{DISK_MOUNTPOINT}",fstype="{DISK_FSTYPE}",{selector}}})'
        f' / avg(node_filesystem_size_bytes'
        f'{{mountpoint="{DISK_MOUNTPOINT}",fstype="{DISK_FSTYPE}",{selector}}}))'
    )
    disk_free = prom_query(
        f'sum(node_filesystem_avail_bytes'
        f'{{mountpoint="{DISK_MOUNTPOINT}",fstype="{DISK_FSTYPE}",{selector}}})'
    )
    network_rx = prom_query(
        f'sum(rate(node_network_receive_bytes_total'
        f'{{device!~"lo|veth.*|docker.*|br-.*|cni.*",{selector}}}[5m]))'
    )
    network_tx = prom_query(
        f'sum(rate(node_network_transmit_bytes_total'
        f'{{device!~"lo|veth.*|docker.*|br-.*|cni.*",{selector}}}[5m]))'
    )
    if any(value is None for value in (cpu, memory, disk, disk_free, network_rx, network_tx)):
        raise RuntimeError(
            f"Missing Prometheus metrics for worker IP {ip}. "
            "Check node-exporter metrics and the /data disk query."
        )
    return {
        "cpu": max(0, min(100, cpu)),
        "memory": max(0, min(100, memory)),
        "disk": max(0, min(100, disk)),
        "disk_free_mi": max(0, disk_free / (1024 ** 2)),
        "network_rx": max(0, network_rx),
        "network_tx": max(0, network_tx),
        "network_raw": max(0, network_rx + network_tx),
    }


def quantity_cpu_m(value):
    return float(parse_quantity(value or "0")) * 1000


def quantity_memory_mi(value):
    return float(parse_quantity(value or "0")) / (1024 ** 2)


def get_existing_pod_requests(core, node_name):
    cpu_m = 0.0
    memory_mi = 0.0
    demo_names = {workload["name"] for workload in WORKLOADS}
    for pod in core.list_pod_for_all_namespaces().items:
        if pod.spec.node_name != node_name:
            continue
        if pod.status.phase in ("Succeeded", "Failed"):
            continue
        if pod.metadata.namespace == NAMESPACE and pod.metadata.name in demo_names:
            continue

        containers = pod.spec.containers or []
        init_containers = pod.spec.init_containers or []
        overhead = pod.spec.overhead or {}

        app_cpu = sum(
            quantity_cpu_m((container.resources.requests or {}).get("cpu", "0"))
            for container in containers
        )
        app_memory = sum(
            quantity_memory_mi((container.resources.requests or {}).get("memory", "0"))
            for container in containers
        )
        init_cpu = max((
            quantity_cpu_m((container.resources.requests or {}).get("cpu", "0"))
            for container in init_containers
        ), default=0.0)
        init_memory = max((
            quantity_memory_mi((container.resources.requests or {}).get("memory", "0"))
            for container in init_containers
        ), default=0.0)

        cpu_m += max(app_cpu, init_cpu) + quantity_cpu_m(overhead.get("cpu", "0"))
        memory_mi += max(app_memory, init_memory) + quantity_memory_mi(overhead.get("memory", "0"))

    return cpu_m, memory_mi


def get_workers(core):
    workers = {}
    for node in core.list_node().items:
        name = node.metadata.name
        labels = node.metadata.labels or {}
        taints = node.spec.taints or []

        if ("node-role.kubernetes.io/control-plane" in labels
                or "node-role.kubernetes.io/master" in labels):
            continue
        if node.spec.unschedulable:
            continue
        if any(taint.effect in ("NoSchedule", "NoExecute") for taint in taints):
            continue
        ready = any(
            condition.type == "Ready" and condition.status == "True"
            for condition in (node.status.conditions or [])
        )
        if not ready:
            continue

        ip = next((
            address.address for address in (node.status.addresses or [])
            if address.type == "InternalIP"
        ), None)
        if not ip:
            continue

        allocatable = node.status.allocatable or {}
        cpu_capacity = quantity_cpu_m(allocatable.get("cpu", "0"))
        memory_capacity = quantity_memory_mi(allocatable.get("memory", "0"))
        existing_cpu, existing_memory = get_existing_pod_requests(core, name)
        workers[name] = {
            "ip": ip,
            "cpu_capacity_m": cpu_capacity,
            "memory_capacity_mi": memory_capacity,
            "existing_cpu_m": existing_cpu,
            "existing_memory_mi": existing_memory,
            "projected_cpu_m": 0.0,
            "projected_memory_mi": 0.0,
            "projected_disk_mi": 0.0,
            "projected_network_mbps": 0.0,
        }
    return workers


def main():
    print("Connecting to Kubernetes...", flush=True)
    config.load_kube_config()
    core = client.CoreV1Api()
    workers = get_workers(core)
    if len(workers) < 2:
        raise RuntimeError(f"Expected at least two eligible workers; found {list(workers)}")

    print("\nEligible workers:", flush=True)
    for name, info in workers.items():
        print(
            f"  {name}: capacity CPU={info['cpu_capacity_m']:.0f}m, "
            f"memory={info['memory_capacity_mi']:.1f}Mi; "
            f"existing requests CPU={info['existing_cpu_m']:.0f}m, "
            f"memory={info['existing_memory_mi']:.1f}Mi",
            flush=True,
        )

    print(
        f"\nThe {len(WORKLOADS)} Pods in namespace '{NAMESPACE}' "
        "will be recreated. Existing data in these demo Pods may be lost.",
        flush=True,
    )
    if input("Type YES to continue: ") != "YES":
        print("Cancelled. Nothing was changed.")
        return

    try:
        core.read_namespace(NAMESPACE)
    except ApiException as error:
        if error.status != 404:
            raise
        core.create_namespace(client.V1Namespace(
            metadata=client.V1ObjectMeta(name=NAMESPACE)
        ))

    # Delete only Pods whose names are listed in WORKLOADS.
    for workload in WORKLOADS:
        try:
            core.delete_namespaced_pod(
                name=workload["name"], namespace=NAMESPACE, grace_period_seconds=0
            )
        except ApiException as error:
            if error.status != 404:
                raise

    for workload in WORKLOADS:
        while True:
            try:
                core.read_namespaced_pod(name=workload["name"], namespace=NAMESPACE)
                time.sleep(1)
            except ApiException as error:
                if error.status == 404:
                    break
                raise

    for workload in WORKLOADS:
        print(f"\nCollecting metrics for {workload['name']}...", flush=True)
        metrics = {name: get_node_metrics(info["ip"]) for name, info in workers.items()}
        eligible_workers = {}

        print(
            f"Requirements: CPU={workload['cpu']}m, memory={workload['memory']}Mi",
            flush=True,
        )

        for name, info in workers.items():
            m = metrics[name]
            projected_cpu = min(
                100, m["cpu"] + 100 * info["projected_cpu_m"] / max(info["cpu_capacity_m"], 1)
                + 100 * workload["cpu"] / max(info["cpu_capacity_m"], 1)
            )
            projected_memory = min(
                100, m["memory"] + 100 * info["projected_memory_mi"] / max(info["memory_capacity_mi"], 1)
                + 100 * workload["memory"] / max(info["memory_capacity_mi"], 1)
            )
            estimated_disk_total_mi = m["disk_free_mi"] / max(1 - m["disk"] / 100, 0.01)
            projected_disk = min(100, m["disk"] + 100 * (
                info["projected_disk_mi"] + workload.get("disk_demand_mi", 1)
            ) / max(estimated_disk_total_mi, 1))
            measured_network_pct = 100 * m["network_raw"] / NETWORK_CAPACITY_BYTES_PER_SEC
            projected_network = min(100, measured_network_pct + 100 * (
                info["projected_network_mbps"] + workload.get("network_demand_mbps", 0.1)
            ) / (NETWORK_CAPACITY_BYTES_PER_SEC * 8 / 1_000_000))
            resource_values = {
                "cpu": projected_cpu,
                "memory": projected_memory,
                "disk": projected_disk,
                "network": projected_network,
            }
            weighted_score = sum(WEIGHTS[key] * resource_values[key] for key in WEIGHTS)
            overload = sum(max(0, value - SOFT_LIMIT_PERCENT) ** 2 for value in resource_values.values())
            score = weighted_score + OVERLOAD_PENALTY_WEIGHT * overload

            available_cpu = (
                info["cpu_capacity_m"] - info["existing_cpu_m"] - info["projected_cpu_m"]
            )
            available_memory = (
                info["memory_capacity_mi"] - info["existing_memory_mi"]
                - info["projected_memory_mi"]
            )

            available_disk_mi = m["disk_free_mi"] - info["projected_disk_mi"]
            print(
                f"\n{name}: score={score:.2f}, projected CPU={projected_cpu:.1f}%, "
                f"memory={projected_memory:.1f}%, disk={projected_disk:.1f}%, "
                f"network={projected_network:.1f}%; available CPU={available_cpu:.0f}m, "
                f"memory={available_memory:.1f}Mi, disk={available_disk_mi:.1f}Mi",
                flush=True,
            )
            if (available_cpu >= workload["cpu"] and available_memory >= workload["memory"]
                    and available_disk_mi >= workload.get("disk_demand_mi", 1)
                    and max(resource_values.values()) < HARD_LIMIT_PERCENT):
                eligible_workers[name] = score
                print("  Capacity: ELIGIBLE", flush=True)
            else:
                print("  Capacity: REJECTED", flush=True)

        if not eligible_workers:
            print(
                f"SKIPPED {workload['name']}: no worker has enough CPU and memory capacity.",
                flush=True,
            )
            continue

        selected = min(eligible_workers, key=eligible_workers.get)
        print(f"Selected worker: {selected} (score={eligible_workers[selected]:.2f})", flush=True)

        volumes = []
        volume_mounts = []
        if workload.get("memory_size"):
            volumes.append(client.V1Volume(
                name="memory-volume",
                empty_dir=client.V1EmptyDirVolumeSource(
                    medium="Memory", size_limit=workload["memory_size"]
                ),
            ))
            volume_mounts.append(client.V1VolumeMount(
                name="memory-volume", mount_path="/dev/shm"
            ))
        if workload.get("disk_size"):
            volumes.append(client.V1Volume(
                name="disk-volume",
                empty_dir=client.V1EmptyDirVolumeSource(size_limit=workload["disk_size"]),
            ))
            # The command writes into this disk-backed volume so its data is ephemeral.
            workload_command = workload["command"][:]
            workload_command[2] = workload_command[2].replace(
                "/disk-data.bin", "/disk-volume/disk-data.bin"
            )
        else:
            workload_command = workload["command"]
        if workload.get("disk_size"):
            volume_mounts.append(client.V1VolumeMount(
                name="disk-volume", mount_path="/disk-volume"
            ))

        container = client.V1Container(
            name=workload["name"],
            image=workload["image"],
            command=workload_command,
            resources=client.V1ResourceRequirements(
                requests={"cpu": f"{workload['cpu']}m", "memory": f"{workload['memory']}Mi"},
                limits={"cpu": workload["cpu_limit"], "memory": workload["memory_limit"]},
            ),
            volume_mounts=volume_mounts or None,
        )
        pod = client.V1Pod(
            metadata=client.V1ObjectMeta(
                name=workload["name"], namespace=NAMESPACE,
                labels={"app": workload["name"]},
            ),
            spec=client.V1PodSpec(
                node_name=selected,
                restart_policy="Always",
                containers=[container],
                volumes=volumes or None,
            ),
        )

        try:
            core.create_namespaced_pod(namespace=NAMESPACE, body=pod)
        except ApiException as error:
            print(f"FAILED to create {workload['name']}: {error.reason} {error.body or ''}", flush=True)
            continue

        info = workers[selected]
        info["projected_cpu_m"] += workload["cpu"]
        info["projected_memory_mi"] += workload["memory"]
        info["projected_disk_mi"] += workload.get("disk_demand_mi", 1)
        info["projected_network_mbps"] += workload.get("network_demand_mbps", 0.1)
        print(f"Deployment request submitted: {workload['name']} -> {selected}", flush=True)

    print("\nPlacement requests submitted.", flush=True)
    print(f"Check placement: kubectl get pods -n {NAMESPACE} -o wide", flush=True)
    print(f"Check usage: kubectl top pods -n {NAMESPACE} && kubectl top nodes", flush=True)


if __name__ == "__main__":
    main()
