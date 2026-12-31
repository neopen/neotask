"""
Copyright (c) 2025 - 2026 neopen (余一叶知秋尽)
Licensed under the Apache License, Version 2.0.
See LICENSE File For Details.

@FileName: webhook.py
@Description: v2.0 HTTPS webhook 适配器（EventSink / InstanceRegistry，标准库实现）
@Author: neopen
@GitHub: https://github.com/neopen/neotask
@Time: 2026/12/22
"""

from __future__ import annotations

import asyncio
import http.client
import ipaddress
import json
import socket
import ssl
from dataclasses import dataclass, field
from typing import Any, Mapping, Sequence
from urllib.parse import urlsplit

from neotask.common.logger import log_with_context
from neotask.flow.errors import (
    RegistryRejectedError,
    RegistryUnavailableError,
    TargetErrorCode,
)
from neotask.flow.models import (
    OutboundEvent,
    PublishResult,
    RegistrationPayload,
)
from neotask.flow.outbound.delivery import is_permanent_target_error


@dataclass(frozen=True)
class WebhookConfig:
    """HTTPS webhook 端点配置；凭证只允许通过 ``headers`` 传递。"""

    url: str
    headers: Mapping[str, str] = field(default_factory=dict)
    timeout_seconds: float = 10.0
    ca_bundle: str | None = None
    allow_private_networks: bool = False
    allow_insecure_http: bool = False
    allowed_hosts: tuple[str, ...] = ()
    max_response_bytes: int = 65536
    schema_version: int = 1

    def __post_init__(self) -> None:
        parsed = _parse_url(self.url)
        if parsed.scheme == "http":
            if not self.allow_insecure_http:
                raise ValueError("WebhookConfig requires https URL; http is disabled by default")
        elif parsed.scheme != "https":
            raise ValueError("WebhookConfig URL must use https")
        if parsed.username is not None or parsed.password is not None:
            raise ValueError("WebhookConfig URL must not embed credentials")
        host = (parsed.hostname or "").lower()
        allowed = tuple(
            str(item).strip().lower() for item in self.allowed_hosts if str(item).strip()
        )
        if allowed and host not in allowed:
            raise ValueError(f"WebhookConfig host {host!r} is not in allowed_hosts")
        if isinstance(self.timeout_seconds, bool) or float(self.timeout_seconds) <= 0:
            raise ValueError("timeout_seconds must be > 0")
        if isinstance(self.max_response_bytes, bool) or int(self.max_response_bytes) <= 0:
            raise ValueError("max_response_bytes must be > 0")
        if isinstance(self.schema_version, bool) or int(self.schema_version) < 1:
            raise ValueError("schema_version must be >= 1")
        cleaned: dict[str, str] = {}
        for key, value in dict(self.headers or {}).items():
            if not isinstance(key, str) or not key or not isinstance(value, str):
                raise ValueError("headers must be a mapping of non-empty string pairs")
            if "\r" in key or "\n" in key or "\r" in value or "\n" in value:
                raise ValueError("headers must not contain CR/LF")
            cleaned[key] = value
        object.__setattr__(self, "headers", cleaned)
        object.__setattr__(self, "allowed_hosts", allowed)


@dataclass(frozen=True)
class _WebhookResponse:
    status: int | None
    error_code: str | None
    detail: str = ""


class _WebhookFailure(Exception):
    def __init__(self, code: str, detail: str = "") -> None:
        super().__init__(detail or code)
        self.code = code
        self.detail = detail


def _parse_url(url: str):
    if not isinstance(url, str) or not url.strip():
        raise ValueError("webhook url must be a non-empty string")
    parsed = urlsplit(url.strip())
    if parsed.scheme not in ("http", "https"):
        raise ValueError("webhook url scheme must be http or https")
    if not parsed.hostname:
        raise ValueError("webhook url hostname is required")
    if parsed.fragment:
        raise ValueError("webhook url must not contain a fragment")
    return parsed


def _is_blocked_address(address: str, *, allow_private_networks: bool) -> bool:
    try:
        ip = ipaddress.ip_address(address)
    except ValueError:
        return True
    if isinstance(ip, ipaddress.IPv6Address) and ip.ipv4_mapped is not None:
        ip = ip.ipv4_mapped
    if ip.is_loopback or ip.is_private:
        return not allow_private_networks
    if ip.is_link_local or ip.is_multicast or ip.is_reserved or ip.is_unspecified:
        return True
    # CGNAT（100.64.0.0/10，含云厂商元数据 100.100.100.200）等共享地址段
    # is_private 为 False，只能靠 is_global 拦截，否则可绕过 SSRF 防护。
    if not ip.is_global:
        return True
    return False


def _resolve_allowed_address(config: WebhookConfig, host: str, port: int) -> str:
    try:
        infos = socket.getaddrinfo(host, port, type=socket.SOCK_STREAM)
    except OSError as exc:
        raise _WebhookFailure(
            TargetErrorCode.NETWORK_ERROR, f"resolve host failed: {type(exc).__name__}"
        ) from exc
    addresses: list[str] = []
    for info in infos:
        sockaddr = info[4]
        if sockaddr and sockaddr[0] not in addresses:
            addresses.append(str(sockaddr[0]))
    if not addresses:
        raise _WebhookFailure(TargetErrorCode.NETWORK_ERROR, "host resolved to no address")
    for address in addresses:
        if _is_blocked_address(address, allow_private_networks=config.allow_private_networks):
            raise _WebhookFailure(
                TargetErrorCode.CLIENT_ERROR,
                f"blocked outbound address for host {host}: {address}",
            )
    for address in addresses:
        if ":" not in address:
            return address
    return addresses[0]


class _PinnedHTTPSConnection(http.client.HTTPSConnection):
    def __init__(
        self, host: str, address: str, port: int, *, timeout: float, context: ssl.SSLContext
    ):
        super().__init__(host, port=port, timeout=timeout, context=context)
        self._address = address
        self._ssl_context = context

    def connect(self) -> None:
        sock = socket.create_connection((self._address, self.port), self.timeout)
        try:
            self.sock = self._ssl_context.wrap_socket(sock, server_hostname=self.host)
        except Exception:
            sock.close()
            raise


class _PinnedHTTPConnection(http.client.HTTPConnection):
    def __init__(self, host: str, address: str, port: int, *, timeout: float):
        super().__init__(host, port=port, timeout=timeout)
        self._address = address

    def connect(self) -> None:
        self.sock = socket.create_connection((self._address, self.port), self.timeout)


def _classify_status(status: int) -> str | None:
    if 200 <= status < 300:
        return None
    if 300 <= status < 400:
        return TargetErrorCode.REDIRECT_REJECTED
    if status in (401, 403):
        return TargetErrorCode.AUTH_ERROR
    if status == 408:
        return TargetErrorCode.TIMEOUT
    if status == 429:
        return TargetErrorCode.RATE_LIMITED
    if 400 <= status < 500:
        return TargetErrorCode.CLIENT_ERROR
    if status >= 500:
        return TargetErrorCode.SERVER_ERROR
    return TargetErrorCode.CLIENT_ERROR


def _send_sync(config: WebhookConfig, body: bytes) -> _WebhookResponse:
    parsed = _parse_url(config.url)
    scheme = parsed.scheme
    host = parsed.hostname or ""
    port = parsed.port or (443 if scheme == "https" else 80)
    path = parsed.path or "/"
    if parsed.query:
        path = f"{path}?{parsed.query}"
    try:
        address = _resolve_allowed_address(config, host, port)
    except _WebhookFailure as exc:
        return _WebhookResponse(None, exc.code, exc.detail)

    headers = {
        "User-Agent": "neotask-flow/2.0",
        "Accept": "application/json",
        "Content-Type": "application/json",
        "Connection": "close",
        **dict(config.headers),
    }
    default_port = 443 if scheme == "https" else 80
    headers["Host"] = host if port == default_port else f"{host}:{port}"

    conn: http.client.HTTPConnection | None = None
    try:
        if scheme == "https":
            context = ssl.create_default_context(cafile=config.ca_bundle)
            context.check_hostname = True
            context.verify_mode = ssl.CERT_REQUIRED
            conn = _PinnedHTTPSConnection(
                host,
                address,
                port,
                timeout=float(config.timeout_seconds),
                context=context,
            )
        else:
            conn = _PinnedHTTPConnection(host, address, port, timeout=float(config.timeout_seconds))
        conn.request("POST", path, body=body, headers=headers)
        response = conn.getresponse()
        try:
            response.read(int(config.max_response_bytes) + 1)
        except Exception:
            pass
        status = int(response.status)
        code = _classify_status(status)
        return _WebhookResponse(status, code, f"HTTP {status}")
    except (socket.timeout, TimeoutError) as exc:
        return _WebhookResponse(None, TargetErrorCode.TIMEOUT, f"{type(exc).__name__}")
    except ssl.SSLError as exc:
        return _WebhookResponse(None, TargetErrorCode.TLS_ERROR, f"{type(exc).__name__}")
    except (OSError, http.client.HTTPException) as exc:
        return _WebhookResponse(None, TargetErrorCode.NETWORK_ERROR, f"{type(exc).__name__}: {exc}")
    except Exception as exc:
        return _WebhookResponse(None, TargetErrorCode.NETWORK_ERROR, f"{type(exc).__name__}: {exc}")
    finally:
        if conn is not None:
            try:
                conn.close()
            except Exception:
                pass


async def _send_json(config: WebhookConfig, document: Mapping[str, Any]) -> _WebhookResponse:
    try:
        body = json.dumps(document, ensure_ascii=False, separators=(",", ":"), default=str).encode(
            "utf-8"
        )
    except Exception as exc:
        return _WebhookResponse(
            None, TargetErrorCode.CLIENT_ERROR, f"encode payload failed: {type(exc).__name__}"
        )
    return await asyncio.to_thread(_send_sync, config, body)


def _endpoint_label(config: WebhookConfig) -> str:
    parsed = _parse_url(config.url)
    host = parsed.hostname or ""
    port = parsed.port or (443 if parsed.scheme == "https" else 80)
    return f"{parsed.scheme}://{host}:{port}"


class WebhookEventSink:
    """把出站事件批次 POST 到 HTTPS webhook 的 ``EventSink``。"""

    def __init__(
        self,
        url: str | None = None,
        *,
        config: WebhookConfig | None = None,
        headers: Mapping[str, str] | None = None,
        timeout_seconds: float = 10.0,
        ca_bundle: str | None = None,
        allow_private_networks: bool = False,
        allow_insecure_http: bool = False,
        allowed_hosts: Sequence[str] = (),
        max_response_bytes: int = 65536,
    ) -> None:
        if config is None:
            if url is None:
                raise ValueError("WebhookEventSink requires url or config")
            config = WebhookConfig(
                url=url,
                headers=dict(headers or {}),
                timeout_seconds=timeout_seconds,
                ca_bundle=ca_bundle,
                allow_private_networks=allow_private_networks,
                allow_insecure_http=allow_insecure_http,
                allowed_hosts=tuple(allowed_hosts),
                max_response_bytes=max_response_bytes,
            )
        elif url is not None:
            raise ValueError("pass either url or config, not both")
        self.config = config
        self._started = False

    @property
    def started(self) -> bool:
        return self._started

    async def start(self) -> None:
        self._started = True

    async def stop(self) -> None:
        self._started = False

    async def publish(self, events: Sequence[OutboundEvent], *, target_id: str) -> PublishResult:
        batch = list(events)
        if not batch:
            return PublishResult()
        event_ids = [event.event_id for event in batch]
        try:
            payload_events = [event.to_envelope() for event in batch]
        except Exception as exc:
            log_with_context(
                "ERROR",
                "webhook batch encoding failed",
                {
                    "target_id": target_id,
                    "event_count": len(batch),
                    "error": type(exc).__name__,
                },
            )
            return PublishResult(permanent=dict.fromkeys(event_ids, TargetErrorCode.CLIENT_ERROR))
        document = {
            "schema_version": int(self.config.schema_version),
            "target_id": target_id,
            "events": payload_events,
        }
        response = await _send_json(self.config, document)
        if response.error_code is None:
            return PublishResult(acked_event_ids=tuple(event_ids))
        log_with_context(
            "WARNING",
            "webhook publish failed",
            {
                "target_id": target_id,
                "endpoint": _endpoint_label(self.config),
                "status": response.status,
                "error_code": response.error_code,
                "event_count": len(batch),
            },
        )
        if is_permanent_target_error(response.error_code):
            return PublishResult(permanent=dict.fromkeys(event_ids, response.error_code))
        return PublishResult(retryable=dict.fromkeys(event_ids, response.error_code))


class WebhookInstanceRegistry:
    """把实例注册/心跳载荷 POST 到 HTTPS webhook 的 ``InstanceRegistry``。"""

    def __init__(
        self,
        url: str | None = None,
        *,
        config: WebhookConfig | None = None,
        headers: Mapping[str, str] | None = None,
        timeout_seconds: float = 10.0,
        ca_bundle: str | None = None,
        allow_private_networks: bool = False,
        allow_insecure_http: bool = False,
        allowed_hosts: Sequence[str] = (),
        max_response_bytes: int = 65536,
    ) -> None:
        if config is None:
            if url is None:
                raise ValueError("WebhookInstanceRegistry requires url or config")
            config = WebhookConfig(
                url=url,
                headers=dict(headers or {}),
                timeout_seconds=timeout_seconds,
                ca_bundle=ca_bundle,
                allow_private_networks=allow_private_networks,
                allow_insecure_http=allow_insecure_http,
                allowed_hosts=tuple(allowed_hosts),
                max_response_bytes=max_response_bytes,
            )
        elif url is not None:
            raise ValueError("pass either url or config, not both")
        self.config = config
        self._started = False

    @property
    def started(self) -> bool:
        return self._started

    async def start(self) -> None:
        self._started = True

    async def stop(self) -> None:
        self._started = False

    async def report(self, payload: RegistrationPayload) -> None:
        response = await _send_json(self.config, payload.to_dict())
        if response.error_code is None:
            return
        message = f"{response.error_code}: {response.detail}".strip()
        log_with_context(
            "WARNING",
            "webhook registration failed",
            {
                "instance_id": payload.instance_id,
                "status": payload.status,
                "endpoint": _endpoint_label(self.config),
                "http_status": response.status,
                "error_code": response.error_code,
            },
        )
        if response.error_code in (
            TargetErrorCode.AUTH_ERROR,
            TargetErrorCode.CLIENT_ERROR,
            TargetErrorCode.REDIRECT_REJECTED,
        ):
            raise RegistryRejectedError(message=message)
        raise RegistryUnavailableError(message=message)
