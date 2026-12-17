"""内存版 Raft 选举、日志复制与应用。共享状态在锁内修改，网络在线程池执行。"""

from concurrent.futures import Future, ThreadPoolExecutor
from dataclasses import asdict
import copy
import logging
import random
import threading
import time
from typing import Callable

from .config import Config
from .events import emit
from .protocol import (AppendEntries, LogEntry, MAX_BODY_BYTES, MAX_PROTOCOL_INTEGER,
                       REPLICATION_BATCH_BYTES, PayloadTooLarge, RequestVote, json_bytes,
                       log_is_up_to_date, parse_command, parse_response)
from .transport import HTTPTransport
from .state_machine import KeyValueStateMachine


class NodeUnavailable(RuntimeError):
    pass


class ClientRequestError(RuntimeError):
    def __init__(self, status: int, body: dict):
        super().__init__(body["error"])
        self.status = status
        self.body = body


class RaftNode:
    def __init__(self, node_id: str, config: Config, *, transport=None,
                 clock: Callable[[], float] = time.monotonic, rng=None):
        self.node_id = node_id
        self.config = config
        # 每个进程从空状态启动，运行中的 Leader 通过 AppendEntries 补齐日志。
        self.current_term = 0
        self.voted_for: str | None = None
        self.log: list[LogEntry] = []
        self.role = "follower"
        self.leader_id: str | None = None
        self.commit_index = 0
        self.last_applied = 0
        self._state_machine = KeyValueStateMachine()
        self._apply_results: list[dict | None] = []
        self.next_index: dict[str, int] = {}
        self.match_index: dict[str, int] = {}
        self.peers = {key: url for key, url in config.nodes.items() if key != node_id}
        self.majority = len(config.nodes) // 2 + 1
        self.clock = clock
        self.rng = rng if rng is not None else random.Random()
        self.transport = transport or HTTPTransport(config.rpc_timeout_ms / 1000)
        # HTTP 请求线程、计时线程、RPC 回调线程共同使用这一把状态锁。
        # Condition 还用于唤醒计时线程，以及等待提交并应用的 HTTP 写入线程。
        self._condition = threading.Condition(threading.RLock())
        self._executor = ThreadPoolExecutor(max_workers=max(10, len(self.peers)),
                                             thread_name_prefix="raft-rpc")
        self._busy: set[str] = set()
        self._heartbeat_busy: set[str] = set()
        self._votes: set[str] = set()
        self._running = False
        self._closed = False
        self._deadline = 0.0
        self._next_heartbeat = 0.0
        self._thread: threading.Thread | None = None

    def start(self) -> None:
        with self._condition:
            if self._closed or self._thread is not None:
                raise RuntimeError("Node cannot be started twice")
            self._running = True
            self._reset_deadline()
            self._thread = threading.Thread(target=self._run, name="raft-timer")
            self._thread.start()

    def stop(self) -> None:
        with self._condition:
            if self._closed:
                return
            self._running = False
            self._condition.notify_all()
        if self._thread is not None:
            self._thread.join()
        self._executor.shutdown(wait=True, cancel_futures=True)
        with self._condition:
            self._closed = True

    def _require_running(self) -> None:
        if not self._running:
            raise NodeUnavailable("Node is stopping or has not started")

    def _reset_deadline(self) -> None:
        self._deadline = self.clock() + self.rng.uniform(
            self.config.election_timeout_min_ms,
            self.config.election_timeout_max_ms) / 1000
        self._condition.notify_all()

    def _set_term_vote(self, term: int, vote: str | None) -> None:
        """调用者必须持有状态锁；任期和投票作为一次状态变更共同更新。"""
        self.current_term, self.voted_for = term, vote

    def _follow(self, term: int) -> None:
        previous_role = self.role
        previous_term = self.current_term
        if term > self.current_term:
            self._set_term_vote(term, None)
        self.role = "follower"
        self.leader_id = None
        self._votes.clear()
        self.next_index.clear()
        self.match_index.clear()
        self._condition.notify_all()
        if previous_role != self.role or previous_term != self.current_term:
            emit("became_follower", nodeId=self.node_id, currentTerm=self.current_term,
                 previousRole=previous_role, previousTerm=previous_term)

    def last_log(self) -> tuple[int, int]:
        """调用者持锁；返回 (末尾任期, 末尾索引)，索引从 1 开始。"""
        return (self.log[-1].term, len(self.log)) if self.log else (0, 0)

    def _term_at(self, index: int) -> int:
        return self.log[index - 1].term if index else 0

    def status(self) -> dict:
        with self._condition:
            # 在同一临界区内复制所有字段，避免读到角色与任期不一致的快照。
            self._require_running()
            log_term, log_index = self.last_log()
            return {
                "nodeId": self.node_id,
                "role": self.role,
                "currentTerm": self.current_term,
                "votedFor": self.voted_for,
                "leaderId": self.leader_id,
                "leaderUrl": self.config.nodes.get(self.leader_id),
                "peers": dict(self.peers),
                "lastLogIndex": log_index,
                "lastLogTerm": log_term,
                "commitIndex": self.commit_index,
                "lastApplied": self.last_applied,
            }

    def show_log(self) -> dict:
        with self._condition:
            self._require_running()
            return {
                "nodeId": self.node_id, "role": self.role,
                "currentTerm": self.current_term, "leaderId": self.leader_id,
                "commitIndex": self.commit_index, "lastApplied": self.last_applied,
                "entries": [
                    {"index": index, "term": entry.term,
                     "command": copy.deepcopy(entry.command),
                     "committed": index <= self.commit_index}
                    for index, entry in enumerate(self.log, 1)
                ],
            }

    def show_state(self) -> dict:
        with self._condition:
            self._require_running()
            return {
                "nodeId": self.node_id, "role": self.role,
                "currentTerm": self.current_term, "leaderId": self.leader_id,
                "commitIndex": self.commit_index, "lastApplied": self.last_applied,
                "values": copy.deepcopy(self._state_machine.values),
            }

    def _client_error(self, status: int, message: str,
                      entry: LogEntry | None = None, index: int | None = None):
        body = {"error": message, "leaderId": self.leader_id,
                "leaderUrl": self.config.nodes.get(self.leader_id)}
        if entry is not None:
            body.update(index=index, term=entry.term, committed=False,
                        message="Commit not confirmed. The entry may commit later.")
        raise ClientRequestError(status, body)

    def _append_local(self, entry: LogEntry) -> int:
        index = len(self.log) + 1
        self.log.append(entry)
        emit("entry_appended", nodeId=self.node_id, currentTerm=self.current_term,
             index=index)
        self._advance_commit()  # 单节点集群的多数派是自己。
        self._schedule_replication()
        return index

    def add_entry(self, command) -> dict:
        command = parse_command(command)
        # 在锁外校验完整 RPC 的大小，避免大值编码占用心跳线程需要的锁。
        maximum = MAX_PROTOCOL_INTEGER
        envelope = AppendEntries(maximum, self.node_id, maximum, maximum,
                                 [LogEntry(maximum, command)], maximum)
        if len(json_bytes(asdict(envelope))) > MAX_BODY_BYTES:
            raise PayloadTooLarge("Entry cannot fit in a replication request")
        with self._condition:
            self._require_running()
            if self.role != "leader":
                self._client_error(409, "not_leader")
            entry = LogEntry(self.current_term, command)
            index = self._append_local(entry)
            deadline = self.clock() + self.config.commit_timeout_ms / 1000
            while True:
                # 先检查原条目，不能把后来覆盖了同一索引的新条目当成自己的成功。
                if (self.last_applied >= index and len(self.log) >= index
                        and self.log[index - 1] is entry):
                    return {"index": index, "term": entry.term,
                            "command": copy.deepcopy(entry.command), "committed": True,
                            "applied": True,
                            "result": copy.deepcopy(self._apply_results[index - 1])}
                if not self._running:
                    self._client_error(503, "node_stopping", entry, index)
                if self.role != "leader" or self.current_term != entry.term:
                    self._client_error(409, "leadership_lost", entry, index)
                remaining = deadline - self.clock()
                if remaining <= 0:
                    self._client_error(504, "commit_timeout", entry, index)
                # 等待提交并应用时放开锁，心跳、投票及 RPC 回调才能继续工作。
                self._condition.wait(timeout=remaining)

    def read_key(self, key: str) -> dict | None:
        with self._condition:
            self._require_running()
            if self.role != "leader":
                self._client_error(409, "not_leader")
            term = self.current_term
            deadline = self.clock() + self.config.commit_timeout_ms / 1000

            # 本任期第一条是 no-op。看到本任期条目已应用，就知道此前的前缀也已应用。
            while self._term_at(self.last_applied) != term:
                self._wait_for_read(term, deadline)
            self._check_read(term, deadline)
            read_index = self.commit_index
            votes = {self.node_id}
            pending = []
            try:
                for peer_id, address in self.peers.items():
                    self._check_read(term, deadline)
                    # 只带已经确认匹配的前缀，探测无需等待落后副本补齐。
                    previous = self.match_index[peer_id]
                    request = AppendEntries(term, self.node_id, previous,
                                            self._term_at(previous), [], read_index)
                    pending.append(self._send(peer_id, address, "/raft/append-entries",
                                              asdict(request), read_votes=votes))
                while len(votes) < self.majority or self.last_applied < read_index:
                    self._wait_for_read(term, deadline)
                self._check_read(term, deadline)
                return self._state_machine.read(key)
            finally:
                for future in pending:
                    future.cancel()  # 仅取消已排队、还未发送的探测。

    def _check_read(self, term: int, deadline: float) -> float:
        self._require_running()
        if self.role != "leader" or self.current_term != term:
            self._client_error(409, "leadership_lost")
        remaining = deadline - self.clock()
        if remaining <= 0:
            self._client_error(504, "read_timeout")
        return remaining

    def _wait_for_read(self, term: int, deadline: float) -> None:
        self._condition.wait(timeout=self._check_read(term, deadline))

    def request_vote(self, request: RequestVote) -> dict:
        with self._condition:
            self._require_running()
            if request.term > self.current_term:
                self._follow(request.term)
            granted = False
            if request.term == self.current_term:
                local_term, local_index = self.last_log()
                can_vote = self.voted_for in (None, request.candidateId)
                if can_vote and log_is_up_to_date(
                        request.lastLogTerm, request.lastLogIndex, local_term, local_index):
                    if self.voted_for != request.candidateId:
                        self._set_term_vote(self.current_term, request.candidateId)
                    self._reset_deadline()
                    granted = True
                    emit("vote_granted", nodeId=self.node_id,
                         currentTerm=self.current_term, candidateId=request.candidateId)
            return {"term": self.current_term, "voteGranted": granted}

    def append_entries(self, request: AppendEntries) -> dict:
        with self._condition:
            self._require_running()
            if request.term < self.current_term:
                return {"term": self.current_term, "success": False}
            if request.term > self.current_term or self.role != "follower":
                self._follow(request.term)
            self.leader_id = request.leaderId
            # Even a log mismatch proves a current-term leader is communicating.
            self._reset_deadline()
            if request.prevLogIndex > len(self.log):
                # Leader 可直接跳到本节点日志的末尾后一格，空日志时就是 1。
                return {"term": self.current_term, "success": False,
                        "nextIndexHint": len(self.log) + 1}
            if self._term_at(request.prevLogIndex) != request.prevLogTerm:
                return {"term": self.current_term, "success": False}
            # 先找到冲突再修改，已提交前缀绝不能被截断或覆盖。
            offset = 0
            while offset < len(request.entries):
                index = request.prevLogIndex + offset + 1
                if index > len(self.log):
                    break
                local, incoming = self.log[index - 1], request.entries[offset]
                if local.term != incoming.term:
                    if index <= self.commit_index:
                        return {"term": self.current_term, "success": False}
                    break
                # 同索引同任期按 Raft 应是相同命令；异常输入不能篡改已有条目。
                if json_bytes(local.command) != json_bytes(incoming.command):
                    return {"term": self.current_term, "success": False}
                offset += 1
            if offset < len(request.entries):
                start = request.prevLogIndex + offset
                incoming = copy.deepcopy(request.entries[offset:])
                self.log[start:] = incoming
                emit("log_updated", nodeId=self.node_id, currentTerm=self.current_term,
                     lastLogIndex=len(self.log))
            covered = request.prevLogIndex + len(request.entries)
            new_commit = min(request.leaderCommit, covered)
            if new_commit > self.commit_index:
                self.commit_index = new_commit
                emit("commit_advanced", nodeId=self.node_id,
                     currentTerm=self.current_term, commitIndex=self.commit_index)
                self._apply_committed()
            return {"term": self.current_term, "success": True}

    def _start_election(self) -> None:
        self._set_term_vote(self.current_term + 1, self.node_id)
        self.role = "candidate"
        self.leader_id = None
        self._votes = {self.node_id}
        self._reset_deadline()
        emit("election_started", nodeId=self.node_id, currentTerm=self.current_term)
        if len(self._votes) >= self.majority:
            self._become_leader()
            return
        last_term, last_index = self.last_log()
        request = RequestVote(self.current_term, self.node_id, last_index, last_term)
        self._broadcast("/raft/request-vote", asdict(request))

    def _become_leader(self) -> None:
        self.role = "leader"
        self.leader_id = self.node_id
        self.next_index = {peer: len(self.log) + 1 for peer in self.peers}
        self.match_index = {peer: 0 for peer in self.peers}
        emit("became_leader", nodeId=self.node_id, currentTerm=self.current_term,
             votes=len(self._votes), majority=self.majority)
        self._append_local(LogEntry(self.current_term, {"op": "noop"}))

    def _broadcast(self, path: str, body: dict) -> None:
        """只用于投票广播，调用者已经持锁。"""
        for peer_id, address in self.peers.items():
            if (not self._running or self.role != "candidate"
                    or self.current_term != body["term"]):
                break  # 注册回调时 Future 可能已经完成，当前线程的回调可改变角色。
            if peer_id not in self._busy:
                self._send(peer_id, address, path, body)

    def _send(self, peer_id: str, address: str, path: str, body: dict, *,
              read_votes: set[str] | None = None, heartbeat_only: bool = False) -> Future:
        """锁内登记任务；工作线程只读独立请求快照，不持有节点状态锁。"""
        if heartbeat_only:
            self._heartbeat_busy.add(peer_id)
        elif read_votes is None:
            self._busy.add(peer_id)
        request = copy.deepcopy(body)
        future = self._executor.submit(self.transport.call, address, path, request)
        future.add_done_callback(lambda result: self._receive_response(
            peer_id, path, request, result, read_votes, heartbeat_only))
        return future

    def _schedule_replication(self) -> None:
        self._next_heartbeat = self.clock()
        self._condition.notify_all()

    def _replicate(self) -> None:
        term = self.current_term
        for peer_id, address in self.peers.items():
            if not self._running or self.role != "leader" or self.current_term != term:
                break
            if peer_id in self._busy:
                # 慢复制期间仍发送心跳，只引用此前已确认的前缀。每个同伴最多一条在途。
                previous = self.match_index[peer_id]
                if previous < len(self.log) and peer_id not in self._heartbeat_busy:
                    heartbeat = AppendEntries(term, self.node_id, previous,
                                              self._term_at(previous), [], self.commit_index)
                    self._send(peer_id, address, "/raft/append-entries", asdict(heartbeat),
                               heartbeat_only=True)
                continue
            previous = self.next_index[peer_id] - 1
            body = asdict(AppendEntries(term, self.node_id, previous,
                                       self._term_at(previous), [], self.commit_index))
            # 小条目合并发送。已在追加时检查过单条大小，大条目独占一批。
            size = len(json_bytes(body))
            for offset in range(previous, len(self.log)):
                wire_entry = asdict(self.log[offset])
                if offset == previous and offset + 1 == len(self.log):
                    body["entries"].append(wire_entry)
                    break
                added = len(json_bytes(wire_entry)) + (1 if body["entries"] else 0)
                if body["entries"] and size + added > REPLICATION_BATCH_BYTES:
                    break
                body["entries"].append(wire_entry)
                size += added
                if size >= REPLICATION_BATCH_BYTES:
                    break
            self._send(peer_id, address, "/raft/append-entries", body)

    def _advance_commit(self) -> None:
        # 自己的日志算一份，其他副本必须有本任期的有效 RPC 确认。
        replicated = sorted([len(self.log), *self.match_index.values()], reverse=True)
        candidate = replicated[self.majority - 1]
        if candidate > self.commit_index and self._term_at(candidate) == self.current_term:
            self.commit_index = candidate
            emit("commit_advanced", nodeId=self.node_id,
                 currentTerm=self.current_term, commitIndex=self.commit_index)
            self._apply_committed()
            self._schedule_replication()  # 同时唤醒等待写入和安排提交位置传播。

    def _apply_committed(self) -> None:
        """调用者持锁；按索引执行已提交前缀，重复心跳不会重复执行。"""
        while self.last_applied < self.commit_index:
            entry = self.log[self.last_applied]
            result = self._state_machine.apply(entry.command, self.last_applied + 1)
            self._apply_results.append(result)
            self.last_applied += 1
            emit("entry_applied", nodeId=self.node_id, currentTerm=self.current_term,
                 index=self.last_applied)
        # HTTP 写入线程醒来后仍须重新检查原条目和应用位置。
        self._condition.notify_all()

    def _receive_response(self, peer_id: str, path: str, request: dict,
                          future: Future, read_votes: set[str] | None, heartbeat_only: bool) -> None:
        sent_term = request["term"]
        flag = "voteGranted" if path == "/raft/request-vote" else "success"
        try:
            response = future.result()
            response_term, accepted = parse_response(response, flag)
        except Exception as exc:
            response_term, accepted = None, False
            emit("rpc_failed", level=logging.DEBUG, nodeId=self.node_id,
                 peerId=peer_id, rpc=path, error=str(exc))
        with self._condition:
            if heartbeat_only:
                self._heartbeat_busy.discard(peer_id)
            elif read_votes is None:
                self._busy.discard(peer_id)
            if not self._running or response_term is None:
                return
            if response_term > self.current_term:
                self._follow(response_term)
            if heartbeat_only:
                return  # 额外心跳不推进复制进度，也不计入任何一次读确认。
            if sent_term != self.current_term or response_term != self.current_term:
                return
            if read_votes is not None:
                if accepted and self.role == "leader":
                    read_votes.add(peer_id)
                    self._condition.notify_all()
                return  # 读探测与复制可并行，读回包不推进复制位置。
            if flag == "voteGranted" and accepted and self.role == "candidate":
                self._votes.add(peer_id)
                if len(self._votes) >= self.majority:
                    self._become_leader()
            elif flag == "success" and self.role == "leader":
                self._record_replication(peer_id, request, response, accepted)

    def _record_replication(self, peer_id: str, request: dict, response: dict,
                            accepted: bool) -> None:
        previous = request["prevLogIndex"]
        if accepted:
            covered = previous + len(request["entries"])
            self.match_index[peer_id] = covered
            self.next_index[peer_id] = covered + 1
            self._advance_commit()
            if covered < len(self.log) or request["leaderCommit"] < self.commit_index:
                self._schedule_replication()
            return

        hint = response.get("nextIndexHint")
        retry = hint if type(hint) is int and 1 <= hint <= previous else previous
        if retry < self.next_index[peer_id]:
            # 重启的副本会丢失整个内存日志，原来确认的前缀不再可靠。
            self.match_index[peer_id] = min(self.match_index[peer_id], retry - 1)
            self.next_index[peer_id] = retry
            emit("replication_rewind", nodeId=self.node_id, currentTerm=self.current_term,
                 peerId=peer_id, prevLogIndex=previous, nextIndex=retry)
            self._schedule_replication()

    def _run(self) -> None:
        with self._condition:
            while self._running:
                now = self.clock()
                if self.role == "leader":
                    if now >= self._next_heartbeat:
                        # 提交任务之前设置时间，避免覆盖即时回调安排的更早发送。
                        self._next_heartbeat = now + self.config.heartbeat_interval_ms / 1000
                        self._replicate()
                else:
                    if now >= self._deadline:
                        self._start_election()
                        continue
                # 即时 Future 回调可能改变角色，派发后必须重新读取。
                wake_at = self._next_heartbeat if self.role == "leader" else self._deadline
                # wait() 等待期间释放锁；唤醒后重新获取锁、重新检查状态。
                self._condition.wait(timeout=max(0, wake_at - self.clock()))
