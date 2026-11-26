"""确定性的内存键值状态机；调用者持有节点状态锁，只传入已提交的 set 命令。"""

import copy


class KeyValueStateMachine:
    def __init__(self):
        self.values: dict[str, object] = {}

    def apply(self, command: dict) -> dict:
        # 不访问时间、随机数或网络：相同初态和命令顺序得到相同结果。
        key = command["key"]
        self.values[key] = copy.deepcopy(command["value"])
        return {"key": key, "value": copy.deepcopy(self.values[key])}
