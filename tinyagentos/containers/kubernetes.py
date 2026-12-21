"""Kubernetes container backend: every agent is a Pod created on demand.

Drives the cluster through the ``kubectl`` CLI (the same approach the Docker
backend takes), so taOS needs no extra Python dependency. Inside a pod
kubectl picks up the in-cluster ServiceAccount automatically; the controller's
Role only needs pods, pods/exec, pods/log and persistentvolumeclaims in its own
namespace (see ``deploy/k8s/``).

Differences from the incus backend that callers should know about:

* A pod cannot be stopped and started again. ``stop_container`` deletes the
  pod; ``start_container`` only succeeds while the pod exists. ``restart``
  recreates the pod from the manifest stored in an annotation, re-attaching
  any relays.
* Bind mounts become ``emptyDir`` volumes, so their contents do not outlive the
  pod.
* There are no proxy devices. ``add_proxy_device`` starts a ``socat`` relay
  inside the pod that forwards the pod's loopback port to the controller
  Service (``TAOS_K8S_CONTROLLER_HOST``), so the agent's baked-in
  ``127.0.0.1:<port>`` URLs keep working. The controller's listeners are
  loopback-only, so the controller pod runs a sidecar that republishes them
  on ``port + TAOS_K8S_RELAY_PORT_OFFSET`` (default 10000).
* Snapshots, renames and live env changes are not supported.
"""
from __future__ import annotations

import asyncio
import json
import logging
import os
import pty
import re
import shlex
import subprocess

from .backend import ContainerBackend, ContainerInfo, PtyHandle, _parse_memory
from .native import _NativePtyHandle

logger = logging.getLogger(__name__)

MANAGED_BY_LABEL = "app.kubernetes.io/managed-by"
MANAGED_BY_VALUE = "taos"
SPEC_ANNOTATION = "taos.io/spec"
PROXIES_ANNOTATION = "taos.io/proxies"

NAMESPACE_ENV = "TAOS_K8S_NAMESPACE"
AGENT_IMAGE_ENV = "TAOS_K8S_AGENT_IMAGE"
CONTROLLER_HOST_ENV = "TAOS_K8S_CONTROLLER_HOST"
IMAGE_PULL_SECRET_ENV = "TAOS_K8S_IMAGE_PULL_SECRET"
# The controller's agent listeners bind 127.0.0.1 only. A sidecar in the
# controller pod republishes each on <port> + this offset for agent pods.
RELAY_PORT_OFFSET_ENV = "TAOS_K8S_RELAY_PORT_OFFSET"
DEFAULT_RELAY_PORT_OFFSET = 10000

_NAMESPACE_FILE = "/var/run/secrets/kubernetes.io/serviceaccount/namespace"
_COLD_BASE_ALIAS = "images:debian/bookworm"
_COLD_BASE_IMAGE = "debian:bookworm"
_DNS_LABEL = re.compile(r"^[a-z0-9]([-a-z0-9]*[a-z0-9])?$")
_TCP_ADDR = re.compile(r"^tcp:(?P<host>[^:]+):(?P<port>\d+)$")


def _detect_namespace() -> str:
    env = os.environ.get(NAMESPACE_ENV)
    if env:
        return env
    try:
        with open(_NAMESPACE_FILE) as fh:
            return fh.read().strip() or "taos"
    except OSError:
        return "taos"


class KubernetesBackend(ContainerBackend):
    """Agents as pods in one namespace, managed through ``kubectl``."""

    def __init__(self, binary: str = "kubectl", namespace: str | None = None) -> None:
        self.binary = binary
        self.namespace = namespace or _detect_namespace()

    # ------------------------------------------------------------------
    # plumbing
    # ------------------------------------------------------------------

    def _kubectl(self, *args: str) -> list[str]:
        return [self.binary, "-n", self.namespace, *args]

    async def _run(
        self, cmd: list[str], timeout: int = 120, stdin: str | None = None,
    ) -> tuple[int, str]:
        proc = await asyncio.create_subprocess_exec(
            *cmd,
            stdin=asyncio.subprocess.PIPE if stdin is not None else None,
            stdout=asyncio.subprocess.PIPE,
            stderr=asyncio.subprocess.STDOUT,
        )
        try:
            stdout, _ = await asyncio.wait_for(
                proc.communicate(stdin.encode() if stdin is not None else None),
                timeout=timeout,
            )
        except asyncio.TimeoutError:
            proc.kill()
            await proc.wait()
            return 124, f"timed out after {timeout}s: {' '.join(cmd[:4])}"
        return proc.returncode, stdout.decode() if stdout else ""

    @staticmethod
    def _resolve_image(image: str) -> str:
        override = os.environ.get(AGENT_IMAGE_ENV)
        if override:
            return override
        # incus image aliases mean nothing to a cluster: fall back to a stock
        # Debian image. Set TAOS_K8S_AGENT_IMAGE to use a prebuilt agent image.
        return _COLD_BASE_IMAGE if image == _COLD_BASE_ALIAS else image

    async def _get_pod(self, name: str) -> dict | None:
        code, output = await self._run(self._kubectl("get", "pod", name, "-o", "json"), timeout=30)
        if code != 0:
            return None
        try:
            return json.loads(output)
        except json.JSONDecodeError:
            return None

    def _info(self, pod: dict) -> ContainerInfo:
        status = pod.get("status") or {}
        spec = pod.get("spec") or {}
        phase = status.get("phase") or "Unknown"
        if (pod.get("metadata") or {}).get("deletionTimestamp"):
            phase = "Stopping"
        limits = {}
        for c in spec.get("containers") or []:
            limits = ((c.get("resources") or {}).get("limits")) or {}
            break
        memory_mb = 0
        mem = str(limits.get("memory", ""))
        if mem.endswith("Mi"):
            memory_mb = int(float(mem[:-2]))
        elif mem.endswith("Gi"):
            memory_mb = int(float(mem[:-2]) * 1024)
        cpu_raw = str(limits.get("cpu", "0"))
        try:
            cpu = int(float(cpu_raw[:-1]) / 1000) if cpu_raw.endswith("m") else int(float(cpu_raw))
        except ValueError:
            cpu = 0
        return ContainerInfo(
            name=pod["metadata"]["name"],
            status=phase,
            ip=status.get("podIP"),
            memory_mb=memory_mb,
            cpu_cores=cpu,
        )

    # ------------------------------------------------------------------
    # listing
    # ------------------------------------------------------------------

    async def list_containers(self, prefix: str = "taos-agent-") -> list[ContainerInfo]:
        code, output = await self._run(self._kubectl(
            "get", "pods", "-l", f"{MANAGED_BY_LABEL}={MANAGED_BY_VALUE}", "-o", "json",
        ), timeout=30)
        if code != 0:
            logger.error("kubectl get pods failed: %s", output)
            return []
        try:
            items = json.loads(output).get("items", [])
        except json.JSONDecodeError:
            return []
        return [
            self._info(p) for p in items
            if p.get("metadata", {}).get("name", "").startswith(prefix)
        ]

    async def pod_exists(self, name: str) -> bool:
        return (await self._get_pod(name)) is not None

    async def get_state(self, name: str) -> dict | None:
        pod = await self._get_pod(name)
        if pod is None:
            return None
        return {"project": self.namespace, "status": self._info(pod).status}

    # ------------------------------------------------------------------
    # lifecycle
    # ------------------------------------------------------------------

    async def set_root_quota(self, name: str, size_gib: int) -> dict:
        # Enforced at creation as an ephemeral-storage limit.
        return {"success": True, "note": "root size is an ephemeral-storage limit set at pod creation"}

    def _build_manifest(
        self,
        name: str,
        image: str,
        memory_limit: str | None,
        cpu_limit: int | None,
        mounts: list[tuple[str, str]] | None,
        env: dict[str, str] | None,
        root_size_gib: int | None,
    ) -> dict:
        limits: dict[str, str] = {}
        if memory_limit:
            mb = _parse_memory(memory_limit)
            if mb:
                limits["memory"] = f"{mb}Mi"
        if cpu_limit:
            limits["cpu"] = str(cpu_limit)
        if root_size_gib:
            limits["ephemeral-storage"] = f"{root_size_gib}Gi"

        volumes = []
        volume_mounts = []
        for i, (_host_path, container_path) in enumerate(mounts or []):
            vol = f"mount-{i}"
            volumes.append({"name": vol, "emptyDir": {}})
            volume_mounts.append({"name": vol, "mountPath": container_path})

        container: dict = {
            "name": "agent",
            "image": self._resolve_image(image),
            # The pod is a long-lived workspace; the deployer installs and
            # starts the framework with exec.
            "command": ["sleep", "infinity"],
            "env": [{"name": k, "value": str(v)} for k, v in (env or {}).items()],
            "volumeMounts": volume_mounts,
        }
        if limits:
            container["resources"] = {"limits": limits}
            if root_size_gib:
                # A limit alone becomes the request too, and the scheduler would
                # then demand the whole quota up front.
                container["resources"]["requests"] = {"ephemeral-storage": "1Gi"}

        pod_spec: dict = {
            "restartPolicy": "Always",
            # Agents must not be able to talk to the Kubernetes API.
            "automountServiceAccountToken": False,
            "enableServiceLinks": False,
            "containers": [container],
            "volumes": volumes,
        }
        pull_secret = os.environ.get(IMAGE_PULL_SECRET_ENV)
        if pull_secret:
            pod_spec["imagePullSecrets"] = [{"name": pull_secret}]

        return {
            "apiVersion": "v1",
            "kind": "Pod",
            "metadata": {
                "name": name,
                "labels": {
                    MANAGED_BY_LABEL: MANAGED_BY_VALUE,
                    "taos.io/role": "agent",
                },
            },
            "spec": pod_spec,
        }

    async def _apply(self, manifest: dict, wait: bool = True) -> dict:
        name = manifest["metadata"]["name"]
        stored = json.loads(json.dumps(manifest))
        manifest["metadata"].setdefault("annotations", {})[SPEC_ANNOTATION] = json.dumps(stored)
        code, output = await self._run(
            self._kubectl("create", "-f", "-"), timeout=60, stdin=json.dumps(manifest),
        )
        if code != 0:
            return {"success": False, "error": output}
        if wait:
            code, output = await self._run(
                self._kubectl("wait", "--for=condition=Ready", f"pod/{name}", "--timeout=300s"),
                timeout=330,
            )
            if code != 0:
                await self._run(self._kubectl("delete", "pod", name, "--ignore-not-found", "--wait=false"))
                return {"success": False, "error": output}
        return {"success": True, "output": output}

    async def create_container(
        self,
        name: str,
        image: str = _COLD_BASE_ALIAS,
        memory_limit: str | None = None,
        cpu_limit: int | None = None,
        mounts: list[tuple[str, str]] | None = None,
        env: dict[str, str] | None = None,
        host_uid: int | None = None,
        root_size_gib: int | None = None,
    ) -> dict:
        if not _DNS_LABEL.match(name) or len(name) > 63:
            return {
                "success": False,
                "error": f"{name!r} is not a valid Kubernetes pod name "
                         "(lowercase letters, digits and '-', at most 63 characters)",
            }
        manifest = self._build_manifest(
            name, image, memory_limit, cpu_limit, mounts, env, root_size_gib,
        )
        return await self._apply(manifest)

    async def exec_in_container(
        self, name: str, cmd: list[str], timeout: int = 300
    ) -> tuple[int, str]:
        return await self._run(self._kubectl("exec", name, "--", *cmd), timeout=timeout)

    async def push_file(
        self, name: str, local_path: str, remote_path: str
    ) -> tuple[int, str]:
        # kubectl cp needs tar in the image.
        return await self._run(
            self._kubectl("cp", local_path, f"{self.namespace}/{name}:{remote_path}"),
            timeout=120,
        )

    async def start_container(self, name: str) -> dict:
        pod = await self._get_pod(name)
        if pod is None:
            return {"success": False, "output": "pod no longer exists; a stopped agent must be redeployed"}
        return {"success": True, "output": "pod already exists"}

    async def stop_container(self, name: str, force: bool = False) -> dict:
        args = ["delete", "pod", name, "--ignore-not-found", "--wait=true"]
        if force:
            args += ["--grace-period=0", "--force"]
        code, output = await self._run(self._kubectl(*args), timeout=180)
        return {
            "success": code == 0,
            "output": output,
            "note": "pods cannot be stopped; the pod was deleted",
        }

    async def restart_container(self, name: str) -> dict:
        pod = await self._get_pod(name)
        if pod is None:
            return {"success": False, "output": "pod not found"}
        annotations = (pod.get("metadata") or {}).get("annotations") or {}
        raw_spec = annotations.get(SPEC_ANNOTATION)
        if not raw_spec:
            return {"success": False, "output": "pod has no stored spec to recreate from"}
        try:
            proxies = json.loads(annotations.get(PROXIES_ANNOTATION) or "[]")
        except json.JSONDecodeError:
            proxies = []
        code, output = await self._run(
            self._kubectl("delete", "pod", name, "--wait=true"), timeout=180,
        )
        if code != 0:
            return {"success": False, "output": output}
        result = await self._apply(json.loads(raw_spec))
        if not result["success"]:
            return {"success": False, "output": result.get("error", "")}
        for p in proxies:
            await self.add_proxy_device(
                name, p["device"], p["listen"], p["connect"], p.get("bind_mode"),
            )
        return {"success": True, "output": "pod recreated"}

    async def destroy_container(self, name: str) -> dict:
        code, output = await self._run(
            self._kubectl("delete", "pod", name, "--ignore-not-found", "--wait=true"),
            timeout=180,
        )
        return {"success": code == 0, "output": output}

    async def get_container_logs(self, name: str, lines: int = 100) -> str:
        code, output = await self._run(
            self._kubectl("logs", name, f"--tail={int(lines)}"), timeout=30,
        )
        return output if code == 0 else f"Error getting logs: {output}"

    async def rename_container(self, old_name: str, new_name: str) -> dict:
        return {"success": False, "output": "kubernetes pods cannot be renamed"}

    # ------------------------------------------------------------------
    # networking
    # ------------------------------------------------------------------

    async def add_proxy_device(
        self, name: str, device_name: str, listen: str, connect: str,
        bind_mode: str | None = None,
    ) -> dict:
        """Relay ``listen`` inside the pod to the same port on the controller Service."""
        listen_m = _TCP_ADDR.match(listen)
        connect_m = _TCP_ADDR.match(connect)
        if not listen_m or not connect_m:
            return {"success": False, "output": f"unsupported proxy address: {listen} -> {connect}"}
        target_host = os.environ.get(CONTROLLER_HOST_ENV)
        if not target_host:
            return {
                "success": False,
                "output": f"{CONTROLLER_HOST_ENV} is not set; agents cannot reach the controller",
            }
        listen_host, listen_port = listen_m["host"], listen_m["port"]
        connect_port = int(connect_m["port"]) + int(
            os.environ.get(RELAY_PORT_OFFSET_ENV, DEFAULT_RELAY_PORT_OFFSET)
        )
        script = (
            "command -v socat >/dev/null 2>&1 || "
            "(timeout 150 sh -c 'apt-get update -qq && DEBIAN_FRONTEND=noninteractive apt-get install -y -qq socat') "
            ">/dev/null 2>&1; "
            f"nohup socat TCP-LISTEN:{listen_port},bind={listen_host},fork,reuseaddr "
            f"TCP:{shlex.quote(target_host)}:{connect_port} >/dev/null 2>&1 & "
            "pid=$!; sleep 1; kill -0 $pid"
        )
        code, output = await self.exec_in_container(name, ["sh", "-c", script], timeout=180)
        if code != 0:
            return {"success": False, "output": output or "socat relay failed to start"}

        pod = await self._get_pod(name)
        annotations = ((pod or {}).get("metadata") or {}).get("annotations") or {}
        try:
            proxies = json.loads(annotations.get(PROXIES_ANNOTATION) or "[]")
        except json.JSONDecodeError:
            proxies = []
        proxies = [p for p in proxies if p.get("device") != device_name]
        proxies.append({
            "device": device_name, "listen": listen, "connect": connect, "bind_mode": bind_mode,
        })
        await self._run(self._kubectl(
            "annotate", "pod", name, "--overwrite",
            f"{PROXIES_ANNOTATION}={json.dumps(proxies)}",
        ), timeout=30)
        return {"success": True, "output": output}

    # ------------------------------------------------------------------
    # unsupported on pods
    # ------------------------------------------------------------------

    async def snapshot_create(self, name: str, snapshot_name: str) -> dict:
        return {"success": False, "output": "", "note": "kubernetes snapshots not supported"}

    async def snapshot_restore(self, name: str, snapshot_name: str) -> dict:
        return {"success": False, "output": "", "note": "kubernetes snapshot restore not supported"}

    async def snapshot_list(self, name: str) -> dict:
        return {"success": True, "snapshots": [], "output": ""}

    async def set_env(self, name: str, key: str, value: str) -> dict:
        return {"success": False, "output": "", "note": "kubernetes env change requires recreate"}

    def spawn_pty(self, name: str, cmd: list[str] | None = None) -> PtyHandle:
        master_fd, slave_fd = pty.openpty()
        shell = "exec bash -l" if cmd is None else " ".join(shlex.quote(c) for c in cmd)
        proc = subprocess.Popen(
            self._kubectl("exec", "-it", name, "--", "bash", "-lc", shell),
            stdin=slave_fd, stdout=slave_fd, stderr=slave_fd, close_fds=True,
        )
        os.close(slave_fd)
        return _NativePtyHandle(proc, master_fd)
