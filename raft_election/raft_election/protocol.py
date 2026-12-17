"""HTTP wire models keep the field names used in the Raft paper."""

from dataclasses import dataclass
import copy
import json


REPLICATION_BATCH_BYTES = 64 * 1024
# 让 16 MiB 的值也能写入，分别给键名和命令字段、Raft 消息头预留空间。
MAX_COMMAND_BYTES = 16 * 1024 * 1024 + 64 * 1024
MAX_BODY_BYTES = MAX_COMMAND_BYTES + 64 * 1024
MAX_PROTOCOL_INTEGER = 2**63 - 1


class PayloadTooLarge(ValueError):
    pass


def json_bytes(value) -> bytes:
    """统一编码规则，用同一种规则测量大小并发送 RPC；拒绝 NaN/Infinity。"""
    return json.dumps(value, ensure_ascii=True, allow_nan=False, sort_keys=True,
                      separators=(",", ":")).encode("utf-8")


def reject_constant(value: str):
    raise ValueError(f"Nonstandard JSON constant: {value}")


def parse_command(command: object, *, legacy_only: bool = False) -> dict:
    if not isinstance(command, dict):
        raise ValueError("command must be a JSON object")
    op = command.get("op")
    fields = set(command)
    if op == "noop" and fields == {"op"} and not legacy_only:
        return {"op": "noop"}

    if op == "set":
        required = {"op", "key", "value"}
    elif op == "delete" and not legacy_only:
        required = {"op", "key"}
    else:
        raise ValueError("Invalid command operation")

    if fields == required | {"clientId", "serial"} and not legacy_only:
        client = command["clientId"]
        if not isinstance(client, str) or not client.strip():
            raise ValueError("clientId must be a nonempty string")
        if integer(command, "serial") == 0:
            raise ValueError("serial must be positive")
    elif fields != required or op != "set":
        raise ValueError("Invalid command fields")

    # /query 的写入允许任意字符串键，复制和重放也必须接受同样的键。
    if legacy_only or op == "delete":
        validate_key(command["key"])
    elif not isinstance(command["key"], str):
        raise ValueError("key must be a string")
    if len(json_bytes(command)) > MAX_COMMAND_BYTES:
        raise PayloadTooLarge(f"Encoded command exceeds {MAX_COMMAND_BYTES} bytes")
    return copy.deepcopy(command)


def validate_key(key: object) -> None:
    if not isinstance(key, str) or not key.strip():
        raise ValueError("key must be a nonempty string")


@dataclass(frozen=True)
class LogEntry:
    term: int
    command: dict

    @classmethod
    def parse(cls, body: dict) -> "LogEntry":
        if not isinstance(body, dict):
            raise ValueError("Each log entry must be an object")
        term = integer(body, "term")
        if term == 0:
            raise ValueError("Log entry term must be positive")
        return cls(term, parse_command(body.get("command")))


def integer(body: dict, name: str) -> int:
    value = body.get(name)
    if type(value) is not int or value < 0:
        raise ValueError(f"{name} must be a nonnegative integer")
    # 保持协议整数范围固定，即使 Python 内存中的整数可以继续增长。
    if value > MAX_PROTOCOL_INTEGER:
        raise ValueError(f"{name} exceeds the supported integer range")
    return value


def member(body: dict, name: str, members: dict[str, str]) -> str:
    value = body.get(name)
    if not isinstance(value, str) or value not in members:
        raise ValueError(f"{name} must identify a configured member")
    return value


@dataclass(frozen=True)
class RequestVote:
    term: int
    candidateId: str
    lastLogIndex: int
    lastLogTerm: int

    @classmethod
    def parse(cls, body: dict, members: dict[str, str]) -> "RequestVote":
        return cls(integer(body, "term"), member(body, "candidateId", members),
                   integer(body, "lastLogIndex"), integer(body, "lastLogTerm"))


@dataclass(frozen=True)
class AppendEntries:
    term: int
    leaderId: str
    prevLogIndex: int
    prevLogTerm: int
    entries: list[LogEntry]
    leaderCommit: int

    @classmethod
    def parse(cls, body: dict, members: dict[str, str]) -> "AppendEntries":
        entries = body.get("entries")
        if not isinstance(entries, list):
            raise ValueError("entries must be a list")
        term = integer(body, "term")
        prev_term = integer(body, "prevLogTerm")
        parsed = [LogEntry.parse(entry) for entry in entries]
        terms = [prev_term] + [entry.term for entry in parsed]
        if any(left > right for left, right in zip(terms, terms[1:])) or terms[-1] > term:
            raise ValueError("Log terms must be nondecreasing and not exceed leader term")
        return cls(term, member(body, "leaderId", members),
                   integer(body, "prevLogIndex"), prev_term,
                   parsed, integer(body, "leaderCommit"))


def parse_response(body: dict, flag: str) -> tuple[int, bool]:
    term = integer(body, "term")
    if type(body.get(flag)) is not bool:
        raise ValueError(f"{flag} must be a boolean")
    return term, body[flag]


def log_is_up_to_date(candidate_term: int, candidate_index: int,
                      local_term: int, local_index: int) -> bool:
    return (candidate_term, candidate_index) >= (local_term, local_index)
