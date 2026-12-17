"""One bounded HTTP request per call; no proxy or redirect handling."""

import http.client
import json
from urllib.parse import urlsplit

from .protocol import REPLICATION_BATCH_BYTES, json_bytes, reject_constant


MAX_RPC_RESPONSE_BYTES = 64 * 1024


class HTTPTransport:
    def __init__(self, timeout_seconds: float):
        self.timeout = timeout_seconds

    def call(self, address: str, path: str, body: dict) -> dict:
        url = urlsplit(address)
        data = json_bytes(body)
        # 大条目传输和 Follower 解码需要额外时间。
        timeout = max(self.timeout, 2) if len(data) > REPLICATION_BATCH_BYTES else self.timeout
        connection = http.client.HTTPConnection(url.hostname, url.port, timeout=timeout)
        try:
            connection.request("POST", path, data,
                               {"Content-Type": "application/json"})
            response = connection.getresponse()
            data = response.read(MAX_RPC_RESPONSE_BYTES + 1)
            if response.status != 200:
                raise ValueError(f"RPC returned HTTP {response.status}")
            if len(data) > MAX_RPC_RESPONSE_BYTES:
                raise ValueError("RPC response is too large")
            result = json.loads(data, parse_constant=reject_constant)
            if not isinstance(result, dict):
                raise ValueError("RPC response must be a JSON object")
            return result
        finally:
            connection.close()
