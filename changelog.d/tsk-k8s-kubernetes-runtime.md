### Added
- Kubernetes container runtime: the controller runs as one pod and each agent is created on demand as its own pod through `kubectl`. Auto-detected inside a cluster; manifests, a controller Dockerfile and a guide are in `deploy/k8s/` and `docs/deploy/kubernetes.md`.
