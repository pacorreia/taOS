# Running taOS on Kubernetes

The controller (API and web UI) runs as one pod. Each agent is a pod that the
controller creates on demand through the `kubernetes` container runtime
(`tinyagentos/containers/kubernetes.py`), which drives `kubectl`.

## Deploy

```bash
docker build -f deploy/k8s/Dockerfile -t <registry>/taos:<tag> . && docker push <registry>/taos:<tag>
# set the image in deploy/k8s/taos.yaml, then
kubectl apply -f deploy/k8s/taos.yaml
kubectl -n taos port-forward svc/taos 6969:6969
```

Inside a pod the runtime is auto-detected (`KUBERNETES_SERVICE_HOST` plus
`kubectl`). To pin it, set `container_runtime: kubernetes` in the config.

## How it works

| Piece | Behaviour |
| --- | --- |
| Agent | A pod named `taos-agent-<slug>` labelled `app.kubernetes.io/managed-by=taos`, `taos.io/role=agent`. It has no ServiceAccount token. |
| Image | `debian:bookworm`, or `TAOS_K8S_AGENT_IMAGE` (a prebuilt image with `socat`, `tar`, `curl` and the framework deps skips the slow install). |
| Limits | Memory and CPU limits map directly; the root size becomes an `ephemeral-storage` limit. |
| Controller access | The controller's LLM gateway and agent listener bind `127.0.0.1`. A `socat` sidecar republishes them on port + 10000, and each agent pod runs its own `socat` so its baked-in `127.0.0.1:<port>` URLs still work. `TAOS_K8S_CONTROLLER_HOST` names the Service; `TAOS_K8S_RELAY_PORT_OFFSET` changes the offset. |
| Isolation | The NetworkPolicy in `taos.yaml` lets only agent pods reach the relay ports. It needs a CNI that enforces NetworkPolicy. |

Settings: `TAOS_K8S_NAMESPACE` (defaults to the pod's namespace),
`TAOS_K8S_AGENT_IMAGE`, `TAOS_K8S_CONTROLLER_HOST`, `TAOS_K8S_RELAY_PORT_OFFSET`,
`TAOS_K8S_IMAGE_PULL_SECRET`.

## Limitations

- **Agent state is ephemeral.** Mounts are `emptyDir` volumes and the pod
  filesystem is lost when the pod is deleted. Stop deletes the pod; restart
  recreates it from its stored spec with a clean filesystem.
- No snapshots, renames, pause, live env changes, or remote (worker) deploys.
- Framework installers that need systemd in the container fall back to
  `nohup` where they support it; others need an agent image that runs systemd.
- Only the container-runtime path is Kubernetes-aware. Incus-specific
  maintenance (for example moving the agent listener proxy device) is skipped
  because `incus` is absent.
- The GPU/NPU worker mesh is unchanged and is not run as pods.
- Verified on k3s v1.31 (single node): the controller image builds and runs as the Deployment, becomes Ready, and creating an agent through `POST /api/agents/deploy` produces a Running agent pod with the relays started and the deploy steps through proxy attachment completing. This also ran as the least-privilege ServiceAccount.
- Also verified on kind v0.25 (Kubernetes 1.31, nftables kube-proxy) with `hostNetwork` pods: the controller Service-less relay chain works. An agent pod's `socat` relay reached the controller sidecar and then the loopback-only LLM gateway (HTTP 401, i.e. reached and asking for auth) and the agent listener (`/api/health` returned 200). This exercised the relay logic but not the CNI, because the test kernel has no working pod networking.
- Not verified: ClusterIP Services, NetworkPolicy enforcement and pod-network traffic (the test kernel lacked the needed netfilter/routing support), plus a real framework install. Agent pods also need egress (or a prebuilt `TAOS_K8S_AGENT_IMAGE` containing `socat`) because the relay installs `socat` with apt.
