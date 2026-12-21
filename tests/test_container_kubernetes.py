import json
from unittest.mock import AsyncMock, patch

import pytest

import tinyagentos.containers as containers
import tinyagentos.containers.backend as _be
from tinyagentos.containers.backend import configure_container_runtime, detect_runtime
from tinyagentos.containers.kubernetes import KubernetesBackend


@pytest.fixture(autouse=True)
def restore_backend():
    original = _be._active_backend
    yield
    _be._active_backend = original


def _backend() -> KubernetesBackend:
    return KubernetesBackend(namespace="taos-test")


class TestCreate:
    @pytest.mark.asyncio
    async def test_builds_pod_manifest(self, monkeypatch):
        monkeypatch.delenv("TAOS_K8S_AGENT_IMAGE", raising=False)
        b = _backend()
        with patch.object(b, "_run", new_callable=AsyncMock) as run:
            run.return_value = (0, "ok")
            result = await b.create_container(
                "taos-agent-bob",
                memory_limit="2GiB",
                cpu_limit=2,
                mounts=[("/host/trace", "/root/.taos/trace")],
                env={"A": "1"},
                root_size_gib=40,
            )
        assert result["success"] is True
        create_call = run.call_args_list[0]
        assert create_call.args[0][:4] == ["kubectl", "-n", "taos-test", "create"]
        pod = json.loads(create_call.kwargs["stdin"])
        container = pod["spec"]["containers"][0]
        assert container["image"] == "debian:bookworm"
        assert container["resources"]["limits"] == {
            "memory": "2048Mi", "cpu": "2", "ephemeral-storage": "40Gi",
        }
        assert container["resources"]["requests"] == {"ephemeral-storage": "1Gi"}
        assert container["env"] == [{"name": "A", "value": "1"}]
        assert pod["spec"]["volumes"] == [{"name": "mount-0", "emptyDir": {}}]
        assert pod["spec"]["automountServiceAccountToken"] is False
        assert pod["metadata"]["labels"]["app.kubernetes.io/managed-by"] == "taos"
        # The recreate spec must not nest itself.
        stored = json.loads(pod["metadata"]["annotations"]["taos.io/spec"])
        assert "annotations" not in stored["metadata"]

    @pytest.mark.asyncio
    async def test_agent_image_override(self, monkeypatch):
        monkeypatch.setenv("TAOS_K8S_AGENT_IMAGE", "registry/agent:1")
        b = _backend()
        with patch.object(b, "_run", new_callable=AsyncMock) as run:
            run.return_value = (0, "")
            await b.create_container("taos-agent-bob")
        pod = json.loads(run.call_args_list[0].kwargs["stdin"])
        assert pod["spec"]["containers"][0]["image"] == "registry/agent:1"

    @pytest.mark.asyncio
    async def test_rejects_invalid_pod_name(self):
        b = _backend()
        with patch.object(b, "_run", new_callable=AsyncMock) as run:
            result = await b.create_container("taos-agent-Bad_Name")
        assert result["success"] is False
        run.assert_not_called()

    @pytest.mark.asyncio
    async def test_not_ready_pod_is_cleaned_up(self):
        b = _backend()
        calls = []

        async def fake_run(cmd, timeout=120, stdin=None):
            calls.append(cmd)
            return (1, "timed out") if "wait" in cmd else (0, "")

        with patch.object(b, "_run", side_effect=fake_run):
            result = await b.create_container("taos-agent-bob")
        assert result["success"] is False
        assert any("delete" in c for c in calls)


class TestListAndLifecycle:
    @pytest.mark.asyncio
    async def test_list_filters_by_prefix(self):
        pods = {"items": [
            {"metadata": {"name": "taos-agent-a"},
             "status": {"phase": "Running", "podIP": "10.0.0.5"},
             "spec": {"containers": [{"resources": {"limits": {"memory": "512Mi", "cpu": "2"}}}]}},
            {"metadata": {"name": "other"}, "status": {"phase": "Running"}, "spec": {}},
        ]}
        b = _backend()
        with patch.object(b, "_run", new_callable=AsyncMock) as run:
            run.return_value = (0, json.dumps(pods))
            result = await b.list_containers()
        assert [c.name for c in result] == ["taos-agent-a"]
        assert (result[0].status, result[0].ip, result[0].memory_mb, result[0].cpu_cores) == (
            "Running", "10.0.0.5", 512, 2,
        )

    @pytest.mark.asyncio
    async def test_start_fails_when_pod_is_gone(self):
        b = _backend()
        with patch.object(b, "_run", new_callable=AsyncMock) as run:
            run.return_value = (1, "NotFound")
            assert (await b.start_container("taos-agent-a"))["success"] is False

    @pytest.mark.asyncio
    async def test_restart_recreates_from_stored_spec_and_relays(self):
        spec = {"apiVersion": "v1", "kind": "Pod", "metadata": {"name": "taos-agent-a"}, "spec": {}}
        proxy = {"device": "d", "listen": "tcp:127.0.0.1:4000", "connect": "tcp:127.0.0.1:7838", "bind_mode": "instance"}
        pod = {"metadata": {"annotations": {
            "taos.io/spec": json.dumps(spec), "taos.io/proxies": json.dumps([proxy]),
        }}}
        b = _backend()
        verbs = []

        async def fake_run(cmd, timeout=120, stdin=None):
            verbs.append(cmd[3])
            return (0, json.dumps(pod)) if cmd[3] == "get" else (0, "")

        with patch.object(b, "_run", side_effect=fake_run), \
             patch.object(b, "add_proxy_device", new_callable=AsyncMock) as proxy_mock:
            result = await b.restart_container("taos-agent-a")
        assert result["success"] is True
        assert verbs == ["get", "delete", "create", "wait"]
        proxy_mock.assert_awaited_once_with(
            "taos-agent-a", "d", "tcp:127.0.0.1:4000", "tcp:127.0.0.1:7838", "instance",
        )


class TestProxyRelay:
    @pytest.mark.asyncio
    async def test_requires_controller_host(self, monkeypatch):
        monkeypatch.delenv("TAOS_K8S_CONTROLLER_HOST", raising=False)
        res = await _backend().add_proxy_device(
            "p", "d", "tcp:127.0.0.1:4000", "tcp:127.0.0.1:7838",
        )
        assert res["success"] is False

    @pytest.mark.asyncio
    async def test_starts_socat_toward_controller_service(self, monkeypatch):
        monkeypatch.setenv("TAOS_K8S_CONTROLLER_HOST", "taos.taos.svc")
        b = _backend()
        with patch.object(b, "_run", new_callable=AsyncMock) as run:
            run.return_value = (0, "{}")
            res = await b.add_proxy_device("p", "d", "tcp:127.0.0.1:4000", "tcp:127.0.0.1:7838")
        assert res["success"] is True
        script = run.call_args_list[0].args[0][-1]
        assert "TCP-LISTEN:4000,bind=127.0.0.1" in script
        assert "TCP:taos.taos.svc:17838" in script

    @pytest.mark.asyncio
    async def test_rejects_non_tcp_addresses(self, monkeypatch):
        monkeypatch.setenv("TAOS_K8S_CONTROLLER_HOST", "taos")
        res = await _backend().add_proxy_device("p", "d", "unix:/x", "unix:/y")
        assert res["success"] is False


class TestRuntimeSelection:
    def test_configure_sets_kubernetes_backend(self):
        class Cfg:
            container_runtime = "kubernetes"

        assert configure_container_runtime(Cfg()) == "kubernetes"
        assert isinstance(_be._active_backend, KubernetesBackend)

    def test_auto_detects_inside_a_cluster(self, monkeypatch):
        monkeypatch.setenv("KUBERNETES_SERVICE_HOST", "10.0.0.1")
        with patch("tinyagentos.containers.backend.shutil.which", return_value="/usr/bin/x"):
            assert detect_runtime() == "kubernetes"

    def test_not_detected_without_cluster_env(self, monkeypatch):
        monkeypatch.delenv("KUBERNETES_SERVICE_HOST", raising=False)
        with patch("tinyagentos.containers.backend.shutil.which", return_value="/usr/bin/x"):
            assert detect_runtime() != "kubernetes"


class TestModuleLevelDelegation:
    @pytest.mark.asyncio
    async def test_module_api_uses_pods_not_incus(self):
        b = _backend()
        _be.set_backend(b)
        with patch.object(b, "_run", new_callable=AsyncMock) as run, \
             patch.object(containers, "_run", new_callable=AsyncMock) as incus:
            run.return_value = (0, "hi")
            code, out = await containers.exec_in_container("taos-agent-a", ["echo", "hi"])
        assert (code, out) == (0, "hi")
        assert run.call_args.args[0][:5] == ["kubectl", "-n", "taos-test", "exec", "taos-agent-a"]
        incus.assert_not_called()
