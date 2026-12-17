"""REST 状态、日志与键值查询、写入入口，以及两个 Raft RPC。"""

from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
from pathlib import Path
import re
import socket
from urllib.parse import parse_qs, unquote, urlsplit

from .node import ClientRequestError, NodeUnavailable, RaftNode
from .protocol import (AppendEntries, MAX_BODY_BYTES, PayloadTooLarge, RequestVote,
                       json_bytes, parse_command, reject_constant, validate_key)


def make_server(node: RaftNode) -> ThreadingHTTPServer:
    class Handler(BaseHTTPRequestHandler):
        def setup(self) -> None:
            super().setup()
            self.connection.settimeout(2)

        def log_message(self, format: str, *args) -> None:
            pass  # Role/term changes are logged by the node, rather than every heartbeat.

        def _reply(self, status: int, body: dict, *, no_store: bool) -> None:
            self._send(status, json_bytes(body), "application/json", no_store=no_store)

        def _send(self, status: int, data: bytes, content_type: str, *, no_store: bool,
                  location: str | None = None) -> None:
            try:
                self.send_response(status)
                self.send_header("Content-Type", content_type + "; charset=utf-8")
                self.send_header("Content-Length", str(len(data)))
                self.send_header("Connection", "close")
                if no_store:
                    self.send_header("Cache-Control", "no-store")
                if location:
                    self.send_header("Location", location)
                if status == 405:
                    allow = "GET, POST" if urlsplit(self.path).path == "/query" else "GET, PUT, DELETE"
                    self.send_header("Allow", allow)
                self.end_headers()
                self.wfile.write(data)
            except (OSError, TimeoutError):
                pass  # A timed-out client may already have disconnected.
            self.close_connection = True

        def _handle(self) -> None:
            no_store = False
            try:
                url = urlsplit(self.path)
                if self.command == "GET" and url.path == "/demo":
                    page = Path(__file__).with_name("demo.html").read_bytes()
                    self._send(200, page, "text/html", no_store=True)
                    return
                no_store = url.path == "/query" or url.path.startswith("/kv/")
                if url.path == "/query":
                    self._query(url.query)
                    return
                elif url.path.startswith("/kv/"):
                    status, body = self._kv(url.path.removeprefix("/kv/"))
                else:
                    status, body = self._existing(url.path)
            except ClientRequestError as exc:
                status, body = exc.status, exc.body
            except PayloadTooLarge as exc:
                status, body = 413, {"error": str(exc)}
            except (ValueError, UnicodeError, RecursionError) as exc:
                status, body = 400, {"error": str(exc)}
            except NodeUnavailable as exc:
                status, body = 503, {"error": str(exc)}
            except (OSError, TimeoutError):
                status, body = 408, {"error": "Timed out reading request"}
            self._reply(status, body, no_store=no_store)

        do_GET = do_POST = do_PUT = do_DELETE = _handle

        def _json_body(self) -> dict:
            if self.headers.get("Transfer-Encoding"):
                raise ValueError("Transfer-Encoding is not supported")
            length = int(self.headers.get("Content-Length", "0"))
            if length <= 0:
                raise ValueError("A JSON request body is required")
            if length > MAX_BODY_BYTES:
                raise PayloadTooLarge(f"Request body exceeds {MAX_BODY_BYTES} bytes")
            data = self.rfile.read(length)
            if len(data) != length:
                raise ValueError("Request body is shorter than Content-Length")
            body = json.loads(data.decode("utf-8"), parse_constant=reject_constant)
            if not isinstance(body, dict):
                raise ValueError("Request body must be a JSON object")
            return body

        def _query(self, query: str) -> None:
            try:
                status, body = self._query_result(query)
            except ClientRequestError as exc:
                # 只有尚未执行的请求才能重定向。已追加的 POST 不能重新发给别的 Leader。
                leader = exc.body.get("leaderUrl")
                if "index" in exc.body:
                    if exc.body["error"] == "leadership_lost":
                        status, body = 409, {"error": "entry_lost"}
                    else:
                        status, body = 503, {"error": "apply_timeout"}
                elif leader and exc.body["leaderId"] != node.node_id:
                    location = leader.rstrip("/") + "/query" + ("?" + query if query else "")
                    self._send(307, b"", "text/plain", no_store=True, location=location)
                    return
                else:
                    status, body = 503, {"error": "leader_unknown"}
            except NodeUnavailable:
                status, body = 503, {"error": "leader_unknown"}
            except PayloadTooLarge:
                raise
            except (ValueError, RecursionError) as exc:
                loc = ["query", "key"] if self.command == "GET" else ["body"]
                status, body = self._invalid(loc, str(exc))
            self._reply(status, body, no_store=True)

        @staticmethod
        def _invalid(loc: list[str], msg: str, kind: str = "value_error") -> tuple[int, dict]:
            return 422, {"detail": [{"loc": loc, "msg": msg, "type": kind}]}

        def _query_result(self, query: str) -> tuple[int, dict]:
            if self.command == "GET":
                if re.search(r"%(?![0-9a-fA-F]{2})", query):
                    raise ValueError("Invalid URL encoding")
                keys = parse_qs(query, keep_blank_values=True, errors="strict").get("key", [])
                if len(keys) != 1 or not keys[0]:
                    raise ValueError("GET /query requires one nonempty key")
                result = node.read_key(keys[0])
                if result is None:
                    return 404, {"error": "not_found"}
                return 200, result
            if self.command == "POST":
                if self.headers.get_content_type() != "application/json":
                    raise ValueError("Expected application/json")
                body = self._json_body()
                for field in ("key", "value"):
                    if field not in body:
                        return self._invalid(["body", field], "Field required", "missing")
                if not isinstance(body["key"], str):
                    return self._invalid(["body", "key"], "Expected a string", "string_type")
                command = {"op": "set", "key": body["key"], "value": body["value"]}
                status, result = self._write(command, require_client=False)
                if status != 200:
                    return status, result
                return 200, {"leader_log_index": result["leader_log_index"]}
            return 405, {"error": "Method not allowed"}

        def _write(self, command: dict, *, require_client: bool) -> tuple[int, dict]:
            client = self.headers.get("X-Client-Id")
            serial = self.headers.get("X-Request-Serial")
            if require_client or client is not None or serial is not None:
                if not client or not client.strip() or not re.fullmatch(r"[0-9]+", serial or ""):
                    raise ValueError("X-Client-Id and a positive integer X-Request-Serial are required")
                command.update(clientId=client, serial=int(serial))
            result = node.add_entry(command)["result"]
            return (409 if "error" in result else 200), result

        def _kv(self, segment: str) -> tuple[int, dict]:
            if self.command not in ("GET", "PUT", "DELETE"):
                return 405, {"error": "Method not allowed"}
            if "/" in segment or re.search(r"%(?![0-9a-fA-F]{2})", segment):
                raise ValueError("key must be one URL-encoded path segment")
            key = unquote(segment, encoding="utf-8", errors="strict")
            validate_key(key)

            if self.command == "GET":
                result = node.read_key(key)
                if result is None:
                    return 404, {"error": "key_not_found", "key": key}
                return 200, result
            command = {"op": "delete", "key": key}
            if self.command == "PUT":
                body = self._json_body()
                if body.keys() != {"value"}:
                    raise ValueError('PUT body must be {"value": ...}')
                command.update(op="set", value=body["value"])
            status, result = self._write(command, require_client=True)
            result.pop("leader_log_index", None)  # 旧接口的返回格式
            return status, result

        def _existing(self, path: str) -> tuple[int, dict]:
            if self.command == "GET":
                if path == "/state":
                    return 200, node.show_state()
                if path == "/log":
                    return 200, node.show_log()
                if path == "/status":
                    return 200, node.status()
                if path == "/health":
                    return 200, {"status": "ok", "nodeId": node.status()["nodeId"]}
            elif self.command == "POST":
                if path == "/entries":
                    command = parse_command(self._json_body().get("command"), legacy_only=True)
                    response = node.add_entry(command)
                    response["result"].pop("leader_log_index")
                    return 201, response
                if path == "/raft/request-vote":
                    request = RequestVote.parse(self._json_body(), node.config.nodes)
                    return 200, node.request_vote(request)
                if path == "/raft/append-entries":
                    request = AppendEntries.parse(self._json_body(), node.config.nodes)
                    return 200, node.append_entries(request)
            return 404, {"error": "Unknown endpoint"}

    address = urlsplit(node.config.nodes[node.node_id])

    class Server(ThreadingHTTPServer):
        address_family = socket.AF_INET6 if ":" in address.hostname else socket.AF_INET
        daemon_threads = True

    return Server((address.hostname, address.port), Handler)
