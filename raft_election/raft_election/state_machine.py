"""调用者持有节点锁，按顺序应用已提交的日志。"""

import copy

from .protocol import json_bytes


class KeyValueStateMachine:
    def __init__(self):
        self.values: dict[str, object] = {}
        self._clients: dict[str, tuple[int, bytes, dict]] = {}

    def read(self, key: str) -> dict | None:
        if key not in self.values:
            return None
        return {"key": key, "value": copy.deepcopy(self.values[key])}

    def apply(self, command: dict, index: int) -> dict | None:
        if command["op"] == "noop":
            return None

        client = command.get("clientId")
        if client is None:
            return self._apply_mutation(command, index)

        serial = command["serial"]
        encoded = json_bytes(command)
        previous = self._clients.get(client)
        if previous is not None:
            last_serial, last_command, last_result = previous
            if serial < last_serial:
                return {"error": "stale_serial"}
            if serial == last_serial:
                if encoded != last_command:
                    return {"error": "serial_conflict"}
                return last_result

        result = self._apply_mutation(command, index)
        self._clients[client] = (serial, encoded, result)
        return result

    def _apply_mutation(self, command: dict, index: int) -> dict:
        # 不访问时间、随机数或网络：相同初态和命令顺序得到相同结果。
        key = command["key"]
        if command["op"] == "delete":
            deleted = key in self.values
            self.values.pop(key, None)
            return {"key": key, "deleted": deleted}
        # 使用真正执行这次写入的日志索引。重放时索引相同，重复请求沿用原结果。
        self.values[key] = copy.deepcopy(command["value"])
        return {"key": key, "value": copy.deepcopy(command["value"]), "leader_log_index": index}
