# Resource-aware pod placement for Kubernetes

A Python script that decides which Kubernetes worker node each pod should run on, using live CPU, memory, disk and network metrics from Prometheus.

The default Kubernetes scheduler places pods mainly by the resources they *request*, not by how busy each node actually is. This prototype scores nodes on measured usage as well. It was built as a cloud computing course project and tested on a three-node Minikube cluster (one control plane, two workers).

![Script output showing the score for each worker and the node selected](docs/placement-output.png)

## How it works

For each of 15 demo pods, `deploy_workloads.py`:

1. **Finds eligible workers.** It skips control-plane, unready, unschedulable and tainted nodes.
2. **Reads live metrics.** It queries Prometheus (node-exporter data) for each worker's CPU, memory, disk and network usage.
3. **Projects usage** as if the pod were placed there, including the pods it has already placed in this run.
4. **Scores each worker.** Lower is better:

   ```
   score = 0.40 × CPU% + 0.30 × memory% + 0.15 × disk% + 0.15 × network%
           + 0.20 × Σ (percentage points above 80%)²
   ```

   The second line penalises a node heavily once any resource passes 80%.
5. **Rejects workers that don't fit.** A worker needs enough unrequested CPU and memory and enough free disk, and every projected value must stay under 95%.
6. **Creates the pod** on the lowest-scoring worker. If no worker fits, the pod is skipped.

The demo pods are BusyBox containers that are light, CPU-heavy, memory-heavy, disk-heavy or network-heavy.

## Sample run

All 15 pods were placed and running, with 8 on `minikube-m02` and 7 on `minikube-m03`.

![kubectl output showing the demo pods running across both workers](docs/pods-by-node.png)

The overload penalty decided where `disk-heavy-1` went. `minikube-m03` had the lower weighted usage, but its memory was further above 80%, so the script chose `minikube-m02`:

| Worker | Projected CPU | Projected memory | Weighted usage | Score with penalty |
|---|---|---|---|---|
| `minikube-m02` | 71.1% | 81.6% | 53.9 | **54.45** (selected) |
| `minikube-m03` | 61.1% | 87.8% | 51.8 | 63.97 |

Node metrics were also viewed in Grafana:

![Grafana graph of node-exporter metrics for the three nodes](docs/grafana-node-metrics.png)

## Running it

You need Docker, Minikube, kubectl, Helm and Python 3. The sample run used Kubernetes v1.37.0.

```bash
# 1. Start a cluster with one control plane and two workers
minikube start --nodes 3 --driver=docker --container-runtime=containerd
minikube addons enable metrics-server   # only needed for "kubectl top"

# 2. Install Prometheus, Grafana and node-exporter
helm repo add prometheus-community https://prometheus-community.github.io/helm-charts
helm repo update
helm install monitoring prometheus-community/kube-prometheus-stack

# 3. Make Prometheus available on localhost:9090 (leave this running)
kubectl port-forward svc/monitoring-kube-prometheus-prometheus 9090:9090
```

Wait a few minutes for Prometheus to collect data. Then, in a second terminal:

```bash
pip install -r requirements.txt
python deploy_workloads.py
kubectl get pods -n workload-demo -o wide
```

- The script uses your current `kubectl` context. It asks you to type `YES`, then deletes and recreates its 15 demo pods in the `workload-demo` namespace.
- The network-heavy pods repeatedly download a 1 MB file from a public speed-test server until you remove them.
- If you see "Missing Prometheus metrics", check that `DISK_MOUNTPOINT` and `DISK_FSTYPE` at the top of the script match your nodes. `NETWORK_CAPACITY_BYTES_PER_SEC` is an assumed 100 MiB/s, so adjust that too.

To clean up, run `kubectl delete namespace workload-demo`.

## Limitations

- **It is not a scheduler plugin.** The script sets `nodeName` directly, which bypasses the Kubernetes scheduler. It only places its own demo pods.
- **Placement happens once.** It does not move pods if a node becomes overloaded later.
- **It has not been benchmarked** against the default scheduler, so there is no evidence yet that it places pods better.
- **Minikube nodes share one machine.** Both workers report the whole host's CPU and memory, so their measured usage is almost identical. In the sample run, most of the difference between them came from the projected demand of pods already placed.
- **Metrics lag.** CPU and network rates are averaged over five minutes, so a run can still count load from pods that were just deleted. A long run can also count a new pod twice, once as projected and once as measured.
- **Weights and thresholds were chosen by hand**, not tuned.

## Authors

S. Ananya and Shreeya Srinivasan
