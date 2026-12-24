#
# SPDX-FileCopyrightText: 2026 AOT Technologies
# SPDX-License-Identifier: Apache-2.0
#

from __future__ import annotations

import json
import socket
from collections.abc import Iterator
from contextlib import contextmanager, suppress
from dataclasses import dataclass, field
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from threading import Thread
from urllib.error import URLError

import pytest

from m8flow_core import api
from m8flow_core.services import connector_proxy_service_tasks
from m8flow_core.services.connector_proxy_service_tasks import (
    _connector_proxy_json_request,
)
from m8flow_core.services.service_tasks import CONNECTOR_PROXY_COMMANDS_PATH


@dataclass
class _RecordedProxyRequest:
    method: str
    path: str
    payload: object | None


@dataclass
class _ProxyResponse:
    status_code: int
    payload: object | None


@dataclass
class _FakeConnectorProxyState:
    command_catalog: list[dict[str, object]]
    responses_by_path: dict[tuple[str, str], _ProxyResponse] = field(
        default_factory=dict
    )
    seen_requests: list[_RecordedProxyRequest] = field(default_factory=list)


class _FakeConnectorProxyHandler(BaseHTTPRequestHandler):
    server: _FakeConnectorProxyServer

    def do_GET(self) -> None:
        if self.path == CONNECTOR_PROXY_COMMANDS_PATH:
            self.server.state.seen_requests.append(
                _RecordedProxyRequest(method="GET", path=self.path, payload=None)
            )
            self._write_json_response(
                200,
                self.server.state.command_catalog,
            )
            return
        self._write_json_response(404, {"error": {"message": "not found"}})

    def do_POST(self) -> None:
        payload = _read_json_request_body(self)
        self.server.state.seen_requests.append(
            _RecordedProxyRequest(method="POST", path=self.path, payload=payload)
        )
        response = self.server.state.responses_by_path.get(("POST", self.path))
        if response is None:
            self._write_json_response(404, {"error": {"message": "not found"}})
            return
        self._write_json_response(response.status_code, response.payload)

    def log_message(self, format: str, *args: object) -> None:
        return

    def _write_json_response(self, status_code: int, payload: object | None) -> None:
        encoded = json.dumps(payload).encode("utf-8")
        self.send_response(status_code)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(encoded)))
        self.end_headers()
        self.wfile.write(encoded)


class _FakeConnectorProxyServer(ThreadingHTTPServer):
    state: _FakeConnectorProxyState


@contextmanager
def _fake_connector_proxy_server(
    state: _FakeConnectorProxyState,
) -> Iterator[str]:
    server = _FakeConnectorProxyServer(("127.0.0.1", 0), _FakeConnectorProxyHandler)
    server.state = state
    thread = Thread(target=server.serve_forever, daemon=True)
    thread.start()
    try:
        host, port = server.server_address
        yield f"http://{host}:{port}"
    finally:
        server.shutdown()
        server.server_close()
        thread.join(timeout=5)


def test_build_connector_proxy_registry_fetches_and_groups_catalog() -> None:
    state = _FakeConnectorProxyState(
        command_catalog=[
            {
                "id": "http/GetRequestV2",
                "parameters": [
                    {"id": "url", "type": "str", "required": True},
                    {"id": "headers", "type": "any", "required": False},
                ],
            },
            {
                "id": "smtp/SendHTMLEmail",
                "parameters": [
                    {"id": "smtp_host", "type": "any", "required": True},
                ],
            },
        ]
    )

    with _fake_connector_proxy_server(state) as base_url:
        registry = api.build_connector_proxy_service_task_registry(base_url)

    assert registry.list_connectors() == ("http", "smtp")
    commands = registry.list_commands(connector_key="http")
    assert len(commands) == 1
    assert commands[0].operation_id == "http/GetRequestV2"
    assert commands[0].display_name == "GetRequestV2"
    assert commands[0].parameters[0].name == "url"
    assert commands[0].parameters[0].parameter_type == "str"
    assert commands[0].parameters[0].required is True
    assert state.seen_requests == [
        _RecordedProxyRequest(
            method="GET",
            path=CONNECTOR_PROXY_COMMANDS_PATH,
            payload=None,
        )
    ]


def test_connector_proxy_connector_executes_service_task_request() -> None:
    state = _FakeConnectorProxyState(
        command_catalog=[
            {
                "id": "http/GetRequestV2",
                "parameters": [
                    {"id": "url", "type": "str", "required": True},
                ],
            },
        ],
        responses_by_path={
            ("POST", "/v1/do/http/GetRequestV2"): _ProxyResponse(
                status_code=200,
                payload={
                    "command_response_version": 2,
                    "status": 200,
                    "body": {"ok": True},
                },
            )
        },
    )

    with _fake_connector_proxy_server(state) as base_url:
        registry = api.build_connector_proxy_service_task_registry(base_url)
        result = registry.execute(
            api.ServiceTaskRequest(
                operation_id="http/GetRequestV2",
                parameters={"url": "https://example.test"},
                task_data={"approval_id": 17},
                callback_url="https://callback.test/hook",
                context=api.ServiceTaskContext(
                    tenant_id="tenant-a",
                    process_instance_id=42,
                ),
            )
        )

    assert result.payload == {
        "command_response_version": 2,
        "status": 200,
        "body": {"ok": True},
    }
    assert result.metadata == {
        "connector_proxy_base_url": base_url,
        "status_code": 200,
    }
    assert state.seen_requests[1] == _RecordedProxyRequest(
        method="POST",
        path="/v1/do/http/GetRequestV2",
        payload={
            "url": "https://example.test",
            "spiff__task_data": {"approval_id": 17},
            "spiff__callback_url": "https://callback.test/hook",
        },
    )


def test_connector_proxy_connector_surfaces_proxy_error_payload() -> None:
    state = _FakeConnectorProxyState(
        command_catalog=[
            {
                "id": "http/GetRequestV2",
                "parameters": [
                    {"id": "url", "type": "str", "required": True},
                ],
            },
        ],
        responses_by_path={
            ("POST", "/v1/do/http/GetRequestV2"): _ProxyResponse(
                status_code=500,
                payload={"error": {"message": "upstream exploded"}},
            )
        },
    )

    with _fake_connector_proxy_server(state) as base_url:
        registry = api.build_connector_proxy_service_task_registry(base_url)
        with pytest.raises(api.ServiceTaskExecutionError) as exc_info:
            registry.execute(
                api.ServiceTaskRequest(
                    operation_id="http/GetRequestV2",
                    parameters={"url": "https://example.test"},
                )
            )

    assert "http/GetRequestV2" in str(exc_info.value)
    assert "upstream exploded" in str(exc_info.value)
    assert exc_info.value.error_code is None


@pytest.mark.parametrize("proxy_status", [200, 500])
def test_connector_proxy_error_keeps_the_proxy_error_code(proxy_status: int) -> None:
    state = _FakeConnectorProxyState(
        command_catalog=[{"id": "http/GetRequestV2", "parameters": []}],
        responses_by_path={
            ("POST", "/v1/do/http/GetRequestV2"): _ProxyResponse(
                status_code=proxy_status,
                payload={
                    "error": {"error_code": "HttpError404", "message": "Received Error"}
                },
            )
        },
    )

    with _fake_connector_proxy_server(state) as base_url:
        registry = api.build_connector_proxy_service_task_registry(base_url)
        with pytest.raises(api.ServiceTaskExecutionError) as exc_info:
            registry.execute(api.ServiceTaskRequest(operation_id="http/GetRequestV2"))

    assert exc_info.value.error_code == "HttpError404"
    assert "Received Error" in str(exc_info.value)


@contextmanager
def _stalling_proxy(sent: bytes) -> Iterator[str]:
    """Accept calls, send only ``sent``, and never finish the reply."""
    with socket.create_server(("127.0.0.1", 0)) as server:
        clients: list[socket.socket] = []

        def serve() -> None:
            with suppress(OSError):
                while True:
                    client, _ = server.accept()
                    clients.append(client)
                    client.recv(65536)
                    client.sendall(sent)

        Thread(target=serve, daemon=True).start()
        host, port = server.getsockname()
        yield f"http://{host}:{port}"
        for client in clients:
            client.close()


@pytest.mark.parametrize(
    "sent",
    [
        pytest.param(b"", id="no-reply"),
        pytest.param(b"HTTP/1.1 200 OK\r\nContent-Length: 9\r\n\r\n", id="body"),
        pytest.param(b"HTTP/1.1 500 No\r\nContent-Length: 9\r\n\r\n", id="error-body"),
    ],
)
def test_connector_proxy_timeout_has_an_error_code(sent: bytes) -> None:
    with _stalling_proxy(sent) as base_url:
        with pytest.raises(api.ServiceTaskExecutionError) as exc_info:
            _connector_proxy_json_request(
                base_url=base_url,
                path="/v1/do/http/GetRequestV2",
                method="POST",
                payload={},
                timeout_seconds=0.2,
                operation_id="http/GetRequestV2",
            )
    assert exc_info.value.error_code == "ConnectorTimeout"
    assert "http/GetRequestV2" in str(exc_info.value)
    assert "0.2s" in str(exc_info.value)


@pytest.mark.parametrize(
    ("reason", "error_code"),
    [
        (TimeoutError("timed out"), "ConnectorTimeout"),
        (ConnectionRefusedError("refused"), None),
    ],
)
def test_connector_proxy_connect_failure(
    monkeypatch: pytest.MonkeyPatch, reason: OSError, error_code: str | None
) -> None:
    def fail(*_args: object, **_kwargs: object) -> None:
        raise URLError(reason)

    monkeypatch.setattr(connector_proxy_service_tasks, "open_http_url", fail)
    with pytest.raises(api.ServiceTaskExecutionError) as exc_info:
        _connector_proxy_json_request(
            base_url="http://proxy.test",
            path="/v1/do/http/GetRequestV2",
            method="POST",
            payload={},
            timeout_seconds=5,
            operation_id="http/GetRequestV2",
        )
    assert exc_info.value.error_code == error_code


@pytest.mark.parametrize(
    ("proxy_status", "payload", "body"),
    [
        (
            200,
            {
                "command_response": {"body": {"reason": "private"}},
                "error": {"error_code": "HttpError404", "message": "HTTP 404"},
            },
            '{"reason": "private"}',
        ),
        (500, {"reason": "private"}, '{"reason": "private"}'),
        (
            400,
            {"error": "invalid_grant", "error_description": "private"},
            '{"error": "invalid_grant", "error_description": "private"}',
        ),
        (
            400,
            {"error": {"reason": "private"}},
            '{"error": {"reason": "private"}}',
        ),
    ],
)
def test_connector_proxy_error_keeps_the_response_body_out_of_the_message(
    proxy_status: int, payload: object, body: str
) -> None:
    path = "/v1/do/http/GetRequestV2"
    state = _FakeConnectorProxyState(
        command_catalog=[{"id": "http/GetRequestV2", "parameters": []}],
        responses_by_path={("POST", path): _ProxyResponse(proxy_status, payload)},
    )
    with _fake_connector_proxy_server(state) as base_url:
        registry = api.build_connector_proxy_service_task_registry(base_url)
        with pytest.raises(api.ServiceTaskExecutionError) as exc_info:
            registry.execute(api.ServiceTaskRequest(operation_id="http/GetRequestV2"))
    assert "private" not in str(exc_info.value)
    assert exc_info.value.response_body == body


def test_connector_proxy_connector_rejects_reserved_request_keys() -> None:
    state = _FakeConnectorProxyState(
        command_catalog=[
            {
                "id": "http/GetRequestV2",
                "parameters": [
                    {"id": "url", "type": "str", "required": True},
                ],
            },
        ]
    )

    with _fake_connector_proxy_server(state) as base_url:
        registry = api.build_connector_proxy_service_task_registry(base_url)
        with pytest.raises(api.ValidationError):
            registry.execute(
                api.ServiceTaskRequest(
                    operation_id="http/GetRequestV2",
                    parameters={"spiff__task_data": "bad"},
                )
            )


@pytest.mark.parametrize(
    "base_url",
    [
        "file:///etc/passwd",
        "ftp://proxy.example.com",
        "proxy.example.com:7004",
        "http://",
    ],
)
def test_connector_proxy_rejects_non_http_base_urls(base_url: str) -> None:
    with pytest.raises(api.ValidationError, match="http or https"):
        api.build_connector_proxy_service_task_registry(base_url)


def _read_json_request_body(handler: BaseHTTPRequestHandler) -> object | None:
    content_length = int(handler.headers.get("Content-Length", "0"))
    raw_body = handler.rfile.read(content_length)
    if not raw_body:
        return None
    return json.loads(raw_body.decode("utf-8"))
