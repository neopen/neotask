"""v2.0 HTTPS webhook 适配器测试（EventSink / InstanceRegistry）。"""

from __future__ import annotations

import json
import shutil
import socket
import ssl
import subprocess
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

import pytest

from neotask.flow.adapters import WebhookConfig, WebhookEventSink, WebhookInstanceRegistry
from neotask.flow.adapters.webhook import _is_blocked_address
from neotask.flow.errors import (
    RegistryRejectedError,
    RegistryUnavailableError,
    TargetErrorCode,
)
from neotask.flow.models import OutboundEvent, RegistrationPayload


def _event(event_id: str = "evt_1", sequence: int = 1, task_id: str = "task-1") -> OutboundEvent:
    return OutboundEvent(
        event_id=event_id,
        sequence=sequence,
        event_type="task.completed",
        task_id=task_id,
        data={"result": "ok"},
    )


def _payload() -> RegistrationPayload:
    return RegistrationPayload(
        instance_id="worker-1",
        version="2.0.0",
        capabilities={"executors": ["async"]},
        labels={"env": "test"},
    )


class _State:
    def __init__(self) -> None:
        self.status = 200
        self.delay = 0.0
        self.requests: list[dict] = []
        self.bodies: list[dict] = []
        self.lock = threading.Lock()


def _make_handler(state: _State):
    class Handler(BaseHTTPRequestHandler):
        protocol_version = "HTTP/1.1"

        def log_message(self, format, *args):
            return

        def do_POST(self):
            length = int(self.headers.get("Content-Length", "0"))
            raw = self.rfile.read(length) if length else b""
            try:
                body = json.loads(raw.decode("utf-8")) if raw else None
            except Exception:
                body = None
            with state.lock:
                state.requests.append(
                    {
                        "path": self.path,
                        "headers": {k.lower(): v for k, v in self.headers.items()},
                    }
                )
                state.bodies.append(body)
            if state.delay:
                time.sleep(state.delay)
            status = state.status
            headers = {}
            if 300 <= status < 400:
                headers["Location"] = "http://127.0.0.1:1/redirected"
            response_body = b'{"ok":true}' if status < 300 else b"error"
            try:
                self.send_response(status)
                for key, value in headers.items():
                    self.send_header(key, value)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(response_body)))
                self.end_headers()
                self.wfile.write(response_body)
            except (BrokenPipeError, ConnectionResetError, ConnectionAbortedError):
                pass

    return Handler


class _Server:
    def __init__(self, state: _State, *, ssl_context: ssl.SSLContext | None = None) -> None:
        self.state = state
        self.httpd = ThreadingHTTPServer(("127.0.0.1", 0), _make_handler(state))
        if ssl_context is not None:
            self.httpd.socket = ssl_context.wrap_socket(self.httpd.socket, server_side=True)
        self.thread = threading.Thread(target=self.httpd.serve_forever, daemon=True)
        self.thread.start()

    @property
    def port(self) -> int:
        return int(self.httpd.server_address[1])

    def close(self) -> None:
        self.httpd.shutdown()
        self.httpd.server_close()
        self.thread.join(timeout=5)


@pytest.fixture
def http_server():
    state = _State()
    server = _Server(state)
    try:
        yield server, state
    finally:
        server.close()


def _http_sink(server: _Server, **overrides) -> WebhookEventSink:
    options = {
        "url": f"http://127.0.0.1:{server.port}/hook",
        "allow_insecure_http": True,
        "allow_private_networks": True,
        "timeout_seconds": 2.0,
    }
    options.update(overrides)
    return WebhookEventSink(**options)


def _http_registry(server: _Server, **overrides) -> WebhookInstanceRegistry:
    options = {
        "url": f"http://127.0.0.1:{server.port}/registry",
        "allow_insecure_http": True,
        "allow_private_networks": True,
        "timeout_seconds": 2.0,
    }
    options.update(overrides)
    return WebhookInstanceRegistry(**options)


class TestWebhookConfig:
    def test_https_required_by_default(self):
        with pytest.raises(ValueError, match="https"):
            WebhookConfig(url="http://example.com/hook")
        config = WebhookConfig(url="http://example.com/hook", allow_insecure_http=True)
        assert config.url.startswith("http://")

    def test_rejects_credentials_in_url_and_bad_headers(self):
        with pytest.raises(ValueError, match="credentials"):
            WebhookConfig(url="https://user:secret@example.com/hook")
        with pytest.raises(ValueError, match="CR/LF"):
            WebhookConfig(
                url="https://example.com/hook",
                headers={"Authorization": "Bearer token\r\nX-Evil: 1"},
            )
        with pytest.raises(ValueError, match="host"):
            WebhookConfig(url="https://evil.example/hook", allowed_hosts=("api.example.com",))

    def test_invalid_limits(self):
        with pytest.raises(ValueError):
            WebhookConfig(url="https://example.com/hook", timeout_seconds=0)
        with pytest.raises(ValueError):
            WebhookConfig(url="https://example.com/hook", max_response_bytes=0)
        with pytest.raises(ValueError):
            WebhookConfig(url="ftp://example.com/hook")
        with pytest.raises(ValueError):
            WebhookEventSink()

    @pytest.mark.asyncio
    async def test_ssrf_private_network_blocked_by_default(self):
        sink = WebhookEventSink(
            url="https://127.0.0.1/hook",
            timeout_seconds=1.0,
        )
        result = await sink.publish([_event()], target_id="t1")
        assert result.permanent["evt_1"] == TargetErrorCode.CLIENT_ERROR
        assert not result.retryable
        assert not result.acked_event_ids

    @pytest.mark.parametrize(
        "address",
        [
            "100.64.0.1",
            "100.100.100.200",
            "100.127.255.254",
            "::ffff:100.100.100.200",
        ],
    )
    def test_cgnat_addresses_blocked_even_for_private_network_config(self, address):
        assert _is_blocked_address(address, allow_private_networks=False)
        assert _is_blocked_address(address, allow_private_networks=True)

    @pytest.mark.parametrize("address", ["2001:db8::1", "198.18.0.1", "192.0.0.8"])
    def test_other_non_global_addresses_blocked_by_default(self, address):
        assert _is_blocked_address(address, allow_private_networks=False)

    @pytest.mark.parametrize("address", ["8.8.8.8", "1.1.1.1", "2001:4860:4860::8888"])
    def test_public_addresses_allowed(self, address):
        assert not _is_blocked_address(address, allow_private_networks=False)

    @pytest.mark.asyncio
    async def test_ssrf_cgnat_metadata_endpoint_blocked_by_default(self, monkeypatch):
        monkeypatch.setattr(
            socket,
            "getaddrinfo",
            lambda *args, **kwargs: [
                (socket.AF_INET, socket.SOCK_STREAM, 6, "", ("100.100.100.200", 443))
            ],
        )
        sink = WebhookEventSink(
            url="https://metadata.example.test/hook",
            timeout_seconds=1.0,
        )
        result = await sink.publish([_event()], target_id="t1")
        assert result.permanent["evt_1"] == TargetErrorCode.CLIENT_ERROR
        assert not result.retryable
        assert not result.acked_event_ids


class TestWebhookEventSink:
    @pytest.mark.asyncio
    async def test_publish_success_and_credentials_stay_in_headers(self, http_server):
        server, state = http_server
        secret = "super-secret-token"
        sink = _http_sink(server, headers={"Authorization": f"Bearer {secret}"})
        await sink.start()
        assert sink.started
        result = await sink.publish(
            [_event("evt_1", 1), _event("evt_2", 2)],
            target_id="neoflow-a",
        )
        assert result.acked_event_ids == ("evt_1", "evt_2")
        assert not result.retryable
        assert not result.permanent
        await sink.stop()
        assert not sink.started

        assert len(state.requests) == 1
        request = state.requests[0]
        assert request["path"] == "/hook"
        assert request["headers"]["authorization"] == f"Bearer {secret}"
        body = state.bodies[0]
        assert body["schema_version"] == 1
        assert body["target_id"] == "neoflow-a"
        assert [item["event_id"] for item in body["events"]] == ["evt_1", "evt_2"]
        assert "assertion" not in body
        serialized = json.dumps(body)
        assert secret not in serialized
        assert "Authorization" not in serialized

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        ("status", "code", "retryable"),
        [
            (201, None, False),
            (204, None, False),
            (400, TargetErrorCode.CLIENT_ERROR, False),
            (401, TargetErrorCode.AUTH_ERROR, False),
            (403, TargetErrorCode.AUTH_ERROR, False),
            (404, TargetErrorCode.CLIENT_ERROR, False),
            (302, TargetErrorCode.REDIRECT_REJECTED, False),
            (408, TargetErrorCode.TIMEOUT, True),
            (429, TargetErrorCode.RATE_LIMITED, True),
            (500, TargetErrorCode.SERVER_ERROR, True),
            (503, TargetErrorCode.SERVER_ERROR, True),
        ],
    )
    async def test_status_classification(self, http_server, status, code, retryable):
        server, state = http_server
        state.status = status
        sink = _http_sink(server, timeout_seconds=2.0)
        result = await sink.publish([_event()], target_id="t1")
        if code is None:
            assert result.acked_event_ids == ("evt_1",)
        elif retryable:
            assert result.retryable == {"evt_1": code}
        else:
            assert result.permanent == {"evt_1": code}
        assert len(state.requests) == 1
        if 300 <= status < 400:
            assert state.requests[0]["path"] == "/hook"

    @pytest.mark.asyncio
    async def test_timeout_is_retryable(self, http_server):
        server, state = http_server
        state.delay = 0.5
        sink = _http_sink(server, timeout_seconds=0.05)
        result = await sink.publish([_event()], target_id="t1")
        assert result.retryable["evt_1"] == TargetErrorCode.TIMEOUT

    @pytest.mark.asyncio
    async def test_connection_error_is_retryable_network_error(self, monkeypatch):
        def refuse(*args, **kwargs):
            raise ConnectionRefusedError("refused")

        monkeypatch.setattr(socket, "create_connection", refuse)
        sink = WebhookEventSink(
            url="http://127.0.0.1:1/hook",
            allow_insecure_http=True,
            allow_private_networks=True,
            timeout_seconds=1.0,
        )
        result = await sink.publish([_event()], target_id="t1")
        assert result.retryable["evt_1"] == TargetErrorCode.NETWORK_ERROR

    @pytest.mark.asyncio
    async def test_repeated_event_retry_uses_fresh_http_attempt(self, http_server):
        server, state = http_server
        state.status = 503
        sink = _http_sink(server)
        event = _event("evt_retry")
        first = await sink.publish([event], target_id="t1")
        assert first.retryable == {"evt_retry": TargetErrorCode.SERVER_ERROR}
        state.status = 200
        second = await sink.publish([event], target_id="t1")
        assert second.acked_event_ids == ("evt_retry",)
        assert len(state.requests) == 2


class TestWebhookRegistry:
    @pytest.mark.asyncio
    async def test_report_success_posts_registration_payload(self, http_server):
        server, state = http_server
        registry = _http_registry(server, headers={"X-Api-Key": "key-1"})
        await registry.start()
        await registry.report(_payload())
        await registry.stop()
        assert len(state.requests) == 1
        assert state.requests[0]["path"] == "/registry"
        assert state.requests[0]["headers"]["x-api-key"] == "key-1"
        body = state.bodies[0]
        assert body["instance_id"] == "worker-1"
        assert body["status"] == "active"
        assert body["capabilities"] == {"executors": ["async"]}
        assert "key-1" not in json.dumps(body)

    @pytest.mark.asyncio
    @pytest.mark.parametrize("status", [400, 401, 403, 404])
    async def test_registry_4xx_is_rejected(self, http_server, status):
        server, state = http_server
        state.status = status
        registry = _http_registry(server)
        with pytest.raises(RegistryRejectedError):
            await registry.report(_payload())

    @pytest.mark.asyncio
    @pytest.mark.parametrize("status", [408, 429, 500, 503])
    async def test_registry_retryable_status_is_unavailable(self, http_server, status):
        server, state = http_server
        state.status = status
        registry = _http_registry(server)
        with pytest.raises(RegistryUnavailableError):
            await registry.report(_payload())

    @pytest.mark.asyncio
    async def test_registry_timeout_is_unavailable(self, http_server):
        server, state = http_server
        state.delay = 0.5
        registry = _http_registry(server, timeout_seconds=0.05)
        with pytest.raises(RegistryUnavailableError):
            await registry.report(_payload())


def _generate_self_signed(tmp_path):
    if not shutil.which("openssl"):
        pytest.skip("openssl not available")
    cert = tmp_path / "cert.pem"
    key = tmp_path / "key.pem"
    result = subprocess.run(
        [
            "openssl",
            "req",
            "-x509",
            "-newkey",
            "rsa:2048",
            "-nodes",
            "-keyout",
            str(key),
            "-out",
            str(cert),
            "-days",
            "1",
            "-subj",
            "/CN=localhost",
            "-addext",
            "subjectAltName=DNS:localhost",
        ],
        capture_output=True,
        text=True,
        timeout=30,
    )
    if result.returncode != 0:
        pytest.skip(f"openssl failed: {result.stderr[:200]}")
    return cert, key


class TestWebhookTLS:
    @pytest.mark.asyncio
    async def test_https_with_trusted_bundle_succeeds(self, tmp_path):
        cert, key = _generate_self_signed(tmp_path)
        context = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
        context.load_cert_chain(certfile=str(cert), keyfile=str(key))
        state = _State()
        server = _Server(state, ssl_context=context)
        try:
            sink = WebhookEventSink(
                url=f"https://localhost:{server.port}/hook",
                ca_bundle=str(cert),
                allow_private_networks=True,
                timeout_seconds=2.0,
            )
            result = await sink.publish([_event()], target_id="t1")
            assert result.acked_event_ids == ("evt_1",)
            assert state.bodies[0]["events"][0]["event_id"] == "evt_1"
        finally:
            server.close()

    @pytest.mark.asyncio
    async def test_https_untrusted_certificate_is_permanent_tls_error(self, tmp_path):
        cert, key = _generate_self_signed(tmp_path)
        context = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
        context.load_cert_chain(certfile=str(cert), keyfile=str(key))
        state = _State()
        server = _Server(state, ssl_context=context)
        try:
            sink = WebhookEventSink(
                url=f"https://localhost:{server.port}/hook",
                allow_private_networks=True,
                timeout_seconds=2.0,
            )
            result = await sink.publish([_event()], target_id="t1")
            assert result.permanent["evt_1"] == TargetErrorCode.TLS_ERROR
            assert not result.retryable
            assert state.requests == []
        finally:
            server.close()

    @pytest.mark.asyncio
    async def test_https_hostname_mismatch_is_tls_error(self, tmp_path):
        cert, key = _generate_self_signed(tmp_path)
        context = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
        context.load_cert_chain(certfile=str(cert), keyfile=str(key))
        state = _State()
        server = _Server(state, ssl_context=context)
        try:
            sink = WebhookEventSink(
                url=f"https://127.0.0.1:{server.port}/hook",
                ca_bundle=str(cert),
                allow_private_networks=True,
                timeout_seconds=2.0,
            )
            result = await sink.publish([_event()], target_id="t1")
            assert result.permanent["evt_1"] == TargetErrorCode.TLS_ERROR
        finally:
            server.close()
