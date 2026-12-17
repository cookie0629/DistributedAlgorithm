from concurrent.futures import ThreadPoolExecutor
from contextlib import closing
from dataclasses import replace
import http.client
import json
from pathlib import Path
import socket
import threading
import time
import unittest
from unittest.mock import patch
from urllib.parse import quote, urlsplit

from raft_election.config import Config
from raft_election.node import RaftNode
from raft_election.phone import phone_server
from raft_election.protocol import MAX_BODY_BYTES
from raft_election.server import make_server
from raft_election.transport import HTTPTransport


SPEC = json.loads((Path(__file__).resolve().parents[2] / "Book" / "openapi_lock.json")
                  .read_text(encoding="utf-8"))
QUERY = SPEC["paths"]["/query"]


def free_addresses(node_ids):
    sockets = [socket.socket() for _ in node_ids]
    try:
        for listener in sockets:
            listener.bind(("127.0.0.1", 0))
        return {node_id: f"http://127.0.0.1:{listener.getsockname()[1]}"
                for node_id, listener in zip(node_ids, sockets)}
    finally:
        for listener in sockets:
            listener.close()


class RaftKVTests(unittest.TestCase):
    def setUp(self):
        self.config = Config(free_addresses(["n1", "n2", "n3"]), heartbeat_interval_ms=25,
                             election_timeout_min_ms=15000, election_timeout_max_ms=16000,
                             rpc_timeout_ms=200, commit_timeout_ms=450)
        self.servers = {}
        self.network_lock = threading.Condition()
        self.in_flight = 0
        self.isolated = set()
        self.drop_log_entries = False
        self.addCleanup(self.stop_all)

    def start(self, node_id):
        http_transport = HTTPTransport(self.config.rpc_timeout_ms / 1000)

        class Transport:
            def call(inner, address, path, body):
                with self.network_lock:
                    blocked = (node_id in self.isolated or address in self.isolated
                               or (self.drop_log_entries and body.get("entries")))
                    if blocked:
                        raise ConnectionError("simulated partition")
                    self.in_flight += 1
                try:
                    return http_transport.call(address, path, body)
                finally:
                    with self.network_lock:
                        self.in_flight -= 1
                        self.network_lock.notify_all()

        node = RaftNode(node_id, self.config, transport=Transport())
        try:
            server = make_server(node)
        except Exception:
            node.stop()
            raise
        node.start()
        thread = threading.Thread(target=server.serve_forever, kwargs={"poll_interval": 0.02})
        thread.start()
        self.servers[node_id] = node, server, thread
        return node

    def stop(self, node_id):
        node, server, thread = self.servers.pop(node_id)
        node.stop()
        server.shutdown()
        thread.join()
        server.server_close()

    def stop_all(self):
        for node_id in list(self.servers):
            self.stop(node_id)

    def connection(self, node_id):
        address = urlsplit(self.config.nodes[node_id])
        return http.client.HTTPConnection(address.hostname, address.port, timeout=2)

    def request(self, node_id, method, path, body=None, *, client=None, serial=None):
        headers = {"Content-Type": "application/json"}
        if client is not None:
            headers.update({"X-Client-Id": client, "X-Request-Serial": str(serial)})
        connection = self.connection(node_id)
        try:
            connection.request(method, path, None if body is None else json.dumps(body), headers)
            reply = connection.getresponse()
            raw = reply.read()
            data = json.loads(raw) if raw else None
            if reply.status == 307:
                self.assertEqual(raw, b"")
                data = reply.getheader("Location")
            if path.startswith(("/kv/", "/query")):
                self.assertEqual(reply.getheader("Cache-Control"), "no-store")
            if reply.status == 405 and path == "/query":
                self.assertEqual(reply.getheader("Allow"), "GET, POST")
            return reply.status, data
        finally:
            connection.close()

    def until(self, condition):
        deadline = time.monotonic() + 5
        while time.monotonic() < deadline:
            if condition():
                return
            time.sleep(0.01)
        self.fail("Cluster did not reach the expected state")

    def elect(self, node_id, *, wait_for_commit=True):
        # 选举由测试触发，心跳、复制和 HTTP 请求仍使用正常线程与 TCP。
        node = self.servers[node_id][0]
        with node._condition:
            node._start_election()
        self.until(lambda: node.status()["role"] == "leader")
        if wait_for_commit:
            self.until(lambda: node.status()["lastApplied"] == node.status()["lastLogIndex"])

    def test_single_node_rest_and_legacy_routes(self):
        self.config = Config({"n1": self.config.nodes["n1"]})
        self.start("n1")
        self.elect("n1")
        key = "房间/百分号%?"
        path = "/kv/" + quote(key, safe="")
        self.assertEqual(self.request("n1", "GET", path), (404, {"error": "key_not_found", "key": key}))
        self.assertEqual(self.request("n1", "PUT", path, {"value": None}, client="a", serial=1),
                         (200, {"key": key, "value": None}))
        self.assertEqual(self.request("n1", "GET", path), (200, {"key": key, "value": None}))
        value = {"list": [1, False, "新值"]}
        self.assertEqual(self.request("n1", "PUT", path, {"value": value}, client="a", serial=2),
                         (200, {"key": key, "value": value}))
        self.assertEqual(self.request("n1", "GET", path), (200, {"key": key, "value": value}))
        self.assertEqual(self.request("n1", "DELETE", path, client="a", serial=3),
                         (200, {"key": key, "deleted": True}))
        self.assertEqual(self.request("n1", "DELETE", path, client="a", serial=3),
                         (200, {"key": key, "deleted": True}))
        self.assertEqual(self.request("n1", "DELETE", path, client="a", serial=4),
                         (200, {"key": key, "deleted": False}))
        self.assertEqual(self.request("n1", "DELETE", path, client="a", serial=3),
                         (409, {"error": "stale_serial"}))
        self.assertEqual(self.request("n1", "GET", path)[0], 404)
        self.assertEqual(self.request("n1", "PUT", path, {"value": 1})[0], 400)
        self.assertEqual(self.request("n1", "PUT", path, {"value": 1}, client="a", serial=0)[0], 400)
        self.assertEqual(self.request("n1", "GET", "/kv/%ZZ")[0], 400)

        status, written = self.request("n1", "POST", "/entries",
                                       {"command": {"op": "set", "key": "legacy", "value": 7}})
        self.assertEqual(status, 201)
        self.assertTrue(written["committed"] and written["applied"])
        status, log = self.request("n1", "GET", "/log")
        self.assertEqual(status, 200)
        self.assertEqual(log["entries"][0]["command"], {"op": "noop"})
        self.assertEqual(self.request("n1", "GET", "/kv/legacy"), (200, {"key": "legacy", "value": 7}))
        self.assertEqual(self.request("n1", "GET", "/log")[1], log)

    def test_query_contract_and_shared_state(self):
        self.config = Config({"n1": self.config.nodes["n1"]})
        node = self.start("n1")
        self.elect("n1")
        key = "房间 1/+?&=%"
        path = "/query?key=" + quote(key, safe="")
        self.assertEqual(self.request("n1", "GET", path), (404, {"error": "not_found"}))
        for value in [None, {"items": [True, 0]}, [False, 2.5], "same", "same"]:
            body = {"key": key, "value": value}
            index = node.status()["lastLogIndex"] + 1
            for method, route, payload, expected in [
                ("POST", "/query", body, {"leader_log_index": index}),
                ("GET", path, None, body),
            ]:
                status, result = self.request("n1", method, route, payload)
                self.assertEqual((status, result), (200, expected))
                response = QUERY[method.lower()]["responses"][str(status)]
                ref = response["content"]["application/json"]["schema"]["$ref"]
                schema = SPEC["components"]["schemas"][ref.split("/")[-1]]
                self.assertEqual(set(result), set(schema["required"]))
                if method == "POST":
                    self.assertIs(type(result["leader_log_index"]), int)
                    self.assertEqual(node.status()["lastApplied"], index)
            self.assertEqual(node.status()["lastLogIndex"], index)

        legacy_path = "/kv/" + quote(key, safe="")
        self.assertEqual(self.request("n1", "GET", legacy_path), (200, body))
        self.assertEqual(self.request("n1", "DELETE", legacy_path, client="a", serial=1)[0], 200)
        self.assertEqual(self.request("n1", "GET", path)[0], 404)
        status, entry = self.request("n1", "POST", "/entries",
                                     {"command": {"op": "set", "key": key, "value": "same"}})
        self.assertEqual(status, 201)
        self.assertEqual(entry["result"], body)
        self.assertGreater(entry["index"], index)
        self.assertEqual(self.request("n1", "GET", path), (200, body))

    def test_invalid_query_does_not_append(self):
        self.config = Config({"n1": self.config.nodes["n1"]})
        node = self.start("n1")
        self.elect("n1")
        before = node.show_log()

        def check_invalid(method, route, payload, location):
            status, result = self.request("n1", method, route, payload)
            self.assertEqual(status, 422)
            error = result["detail"][0]
            self.assertEqual(error["loc"], location)
            self.assertTrue(error["msg"] and error["type"])

        for query in ["", "?key=", "?key=x&key=y", "?key=%ZZ", "?key=%ff", "?name=x"]:
            with self.subTest(query=query):
                check_invalid("GET", "/query" + query, None, ["query", "key"])
        for body, field in [({"key": "x"}, "value"), ({"key": 1, "value": 1}, "key"),
                            ({"value": 2}, "key"), ({"key": None, "value": True}, "key")]:
            with self.subTest(body=body):
                check_invalid("POST", "/query", body, ["body", field])
        check_invalid("POST", "/query", [], ["body"])
        self.assertEqual(self.request("n1", "POST", "/query", {"key": "x", "value": 1},
                                      client="a", serial=0)[0], 422)
        with closing(self.connection("n1")) as client:
            client.request("POST", "/query", headers={"Content-Type": "application/json",
                                                      "Content-Length": str(MAX_BODY_BYTES + 1)})
            self.assertEqual(client.getresponse().status, 413)
        self.assertEqual(self.request("n1", "PUT", "/query")[0], 405)
        self.assertEqual(node.show_log(), before)

    def test_query_large_value(self):
        self.config = replace(self.config, commit_timeout_ms=1500)
        self.start("n1")
        self.start("n2")
        self.elect("n1")
        first = {"key": "x", "value": "a" * 32736}
        self.assertEqual(self.request("n1", "POST", "/query", first), (200, {"leader_log_index": 2}))
        self.assertEqual(self.request("n1", "GET", "/query?key=x"), (200, first))
        body = {"key": "large-value", "value": "a" * (1024 * 1024) + "中文🙂"}
        self.assertEqual(self.request("n1", "POST", "/query", body), (200, {"leader_log_index": 3}))
        self.assertEqual(self.request("n1", "GET", "/query?key=large-value"), (200, body))

        # 空节点追赶时，大条目及后面的普通条目都要能复制和重放。
        self.assertEqual(self.request("n1", "POST", "/query", {"key": "after", "value": 1})[0], 200)
        third = self.start("n3")
        self.until(lambda: third.show_state()["values"].get("after") == 1)
        self.assertEqual(third.show_state()["values"]["large-value"], body["value"])
        self.stop("n1")
        self.elect("n3")
        self.assertEqual(self.request("n3", "GET", "/query?key=large-value"), (200, body))

    def test_heartbeat_during_large_replication(self):
        self.config = replace(self.config, commit_timeout_ms=1500)
        leader = self.start("n1")
        self.start("n2")
        self.elect("n1")
        send = leader.transport.call
        blocked = threading.Event()
        heartbeat = threading.Event()
        release = threading.Event()

        def delay_entry(address, path, request):
            if address != self.config.nodes["n2"]:
                raise ConnectionError("n3 is offline")
            if request["entries"]:
                blocked.set()
                release.wait(2)
            elif blocked.is_set():
                heartbeat.set()
            return send(address, path, request)

        with (patch.object(leader.transport, "call", side_effect=delay_entry),
              ThreadPoolExecutor(max_workers=1) as clients):
            body = {"key": "x", "value": "a" * 131072}
            write = clients.submit(self.request, "n1", "POST", "/query", body)
            try:
                self.assertTrue(blocked.wait(1))
                self.assertTrue(heartbeat.wait(0.8))
                self.assertEqual(leader.status()["commitIndex"], 1)
                self.assertFalse(write.done())
            finally:
                release.set()
            self.assertEqual(write.result(), (200, {"leader_log_index": 2}))

    def test_query_string_keys_replicate(self):
        self.start("n1")
        second = self.start("n2")
        self.elect("n1")
        for key in ["", " "]:
            body = {"key": key, "value": False, "extra": "ignored"}
            self.assertEqual(self.request("n1", "POST", "/query", body)[0], 200)
        self.until(lambda: second.show_state()["values"] == {"": False, " ": False})
        self.assertEqual(self.request("n1", "GET", "/query?key=%20"), (200, {"key": " ", "value": False}))
        self.assertEqual(self.request("n1", "GET", "/query?key=")[0], 422)

    def test_query_redirect_and_unknown_leader(self):
        follower = self.start("n2")
        requests = [("GET", "/query?key=%E9%94%AE%20%2B%26", None),
                    ("POST", "/query", {"key": "键 +&", "value": None})]
        for method, route, payload in requests:
            self.assertEqual(self.request("n2", method, route, payload), (503, {"error": "leader_unknown"}))
        self.start("n1")
        self.elect("n1")
        for method, route, payload in requests:
            self.assertIn("Location", QUERY[method.lower()]["responses"]["307"]["headers"])
            self.assertEqual(self.request("n2", method, route, payload),
                             (307, self.config.nodes["n1"] + route))
        self.assertEqual(follower.status()["lastLogIndex"], 1)

    def test_phone_redirect_preserves_path_and_query(self):
        self.start("n1")
        self.start("n2")
        self.elect("n1")
        # 用第二个回环地址代替电脑 Wi-Fi，无需连接真实热点。
        computer = "127.0.0.2"
        port = urlsplit(self.config.nodes["n2"]).port
        target = self.config.nodes["n1"].replace("127.0.0.1", computer)
        with phone_server(computer, "127.0.0.1", port) as proxy:
            thread = threading.Thread(target=proxy.serve_forever, kwargs={"poll_interval": 0.02})
            thread.start()
            try:
                for method, path, body in [("GET", "/query?key=a%2F%25%26%20b", None),
                                           ("POST", "/query", '{"key":"x","value":null}')]:
                    with closing(http.client.HTTPConnection(computer, port, timeout=2)) as client:
                        client.request(method, path, body, {"Content-Type": "application/json"})
                        response = client.getresponse()
                        self.assertEqual(response.status, 307)
                        self.assertEqual(response.getheader("Location"), target + path)
                        self.assertEqual(response.read(), b"")
            finally:
                proxy.shutdown()
                thread.join()

    def test_query_entry_lost_does_not_redirect(self):
        self.config = replace(self.config, commit_timeout_ms=1500)
        leader = self.start("n1")
        self.start("n2")
        self.elect("n1")
        with self.network_lock:
            self.drop_log_entries = True
        with ThreadPoolExecutor(max_workers=1) as clients:
            write = clients.submit(self.request, "n1", "POST", "/query", {"key": "x", "value": 3})
            self.until(lambda: leader.status()["lastLogIndex"] == 2)
            heartbeat = {"term": 2, "leaderId": "n2", "prevLogIndex": 1, "prevLogTerm": 1,
                         "entries": [], "leaderCommit": 1}
            self.assertEqual(self.request("n1", "POST", "/raft/append-entries", heartbeat)[0], 200)
            self.assertEqual(write.result(), (409, {"error": "entry_lost"}))
        self.assertEqual(leader.show_state()["values"], {})

    def test_query_index_and_retries_survive_election_and_replay(self):
        self.start("n1")
        second = self.start("n2")
        self.elect("n1")
        body = {"key": "x", "value": 3}
        path = "/query?key=x"
        original = self.request("n1", "POST", "/query", body, client="a", serial=1)
        self.assertEqual(original, (200, {"leader_log_index": 2}))
        latest = (200, dict(body, value=4))
        self.assertEqual(self.request("n1", "POST", "/query", latest[1]), (200, {"leader_log_index": 3}))
        self.assertEqual(self.request("n1", "POST", "/query", {"key": "y", "value": 1})[0], 200)
        third = self.start("n3")
        self.until(lambda: all(node.status()["lastApplied"] == 4 for node in (second, third)))
        self.stop("n1")
        self.elect("n2")
        self.assertEqual(self.request("n2", "GET", path), latest)
        self.assertEqual(self.request("n2", "POST", "/query", body, client="a", serial=1), original)
        self.assertEqual(self.request("n2", "POST", "/query", dict(body, value=9),
                                      client="a", serial=1), (409, {"error": "serial_conflict"}))
        self.assertEqual(self.request("n2", "GET", path), latest)
        # 重新加入的空节点从 Leader 复制日志，重建键值和去重回执。
        restarted = self.start("n1")
        self.until(lambda: restarted.status()["lastApplied"] == second.status()["lastApplied"])
        self.stop("n2")
        self.elect("n1")
        self.assertEqual(self.request("n1", "POST", "/query", body, client="a", serial=1), original)
        self.assertEqual(self.request("n1", "GET", path), latest)

    def test_noop_barrier_and_minority(self):
        leader = self.start("n1")
        second = self.start("n2")
        self.start("n3")
        with self.network_lock:
            self.drop_log_entries = True
        self.elect("n1", wait_for_commit=False)
        self.assertEqual(leader.status()["commitIndex"], 0)
        status, body = self.request("n1", "GET", "/kv/x")
        self.assertEqual((status, body["error"]), (504, "read_timeout"))
        with self.network_lock:
            self.drop_log_entries = False
        self.until(lambda: leader.status()["commitIndex"] == 1)
        self.assertEqual(self.request("n1", "PUT", "/kv/x", {"value": 1}, client="a", serial=1)[0], 200)
        self.assertEqual(self.request("n1", "GET", "/kv/x")[1]["value"], 1)
        self.until(lambda: second.show_state()["values"].get("x") == 1)

        with self.network_lock:
            self.isolated.update({"n1", self.config.nodes["n1"]})
            self.assertTrue(self.network_lock.wait_for(lambda: self.in_flight == 0, timeout=2))
        self.elect("n2")
        self.assertEqual(self.request("n2", "PUT", "/kv/x", {"value": 2}, client="a", serial=2)[0], 200)
        self.assertEqual(leader.status()["role"], "leader")
        self.assertEqual(self.request("n1", "GET", "/query?key=x"), (503, {"error": "leader_unknown"}))
        self.assertEqual(self.request("n1", "POST", "/query", {"key": "x", "value": 8}),
                         (503, {"error": "apply_timeout"}))
        status, body = self.request("n1", "GET", "/kv/x")
        self.assertEqual((status, body["error"]), (504, "read_timeout"))
        status, body = self.request("n1", "PUT", "/kv/x", {"value": 9}, client="b", serial=1)
        self.assertEqual((status, body["error"]), (504, "commit_timeout"))
        self.assertEqual(leader.show_state()["values"]["x"], 1)
        with self.network_lock:
            self.isolated.clear()
        self.until(lambda: leader.show_state()["values"].get("x") == 2)
        entries = leader.show_log()["entries"]
        self.assertFalse(any(entry["command"].get("value") == 9 for entry in entries))

    def test_retry_after_failover_and_restart_and_follower_catchup(self):
        self.start("n1")
        second = self.start("n2")
        self.elect("n1")
        for serial in range(1, 11):
            self.assertEqual(self.request("n1", "PUT", "/kv/x", {"value": serial},
                                          client="a", serial=serial)[0], 200)
        third = self.start("n3")
        self.until(lambda: third.show_state()["values"].get("x") == 10)
        self.assertEqual(third.status()["lastApplied"], 11)  # 1 no-op 和 10 次写入
        for method in ("GET", "PUT", "DELETE"):
            status, hint = self.request("n3", method, "/kv/x", {"value": 0} if method == "PUT" else None,
                                        client="a", serial=11)
            self.assertEqual((status, hint["error"], hint["leaderId"], hint["leaderUrl"]),
                             (409, "not_leader", "n1", self.config.nodes["n1"]))

        connection = self.connection("n1")
        try:
            connection.request("DELETE", "/kv/x", headers={"X-Client-Id": "a", "X-Request-Serial": "11"})
        finally:
            connection.close()  # 模拟请求已发出，但客户端没收到应用结果。
        self.until(lambda: all("x" not in node.show_state()["values"] for node in (second, third)))
        self.stop("n1")
        self.elect("n2")
        self.assertEqual(self.request("n2", "PUT", "/kv/x", {"value": "new"}, client="b", serial=1)[0], 200)
        self.assertEqual(self.request("n2", "DELETE", "/kv/x", client="a", serial=11),
                         (200, {"key": "x", "deleted": True}))
        self.assertEqual(self.request("n2", "PUT", "/kv/x", {"value": 0}, client="a", serial=11),
                         (409, {"error": "serial_conflict"}))
        self.assertEqual(self.request("n2", "GET", "/kv/x")[1]["value"], "new")

        self.start("n1")
        self.until(lambda: self.request("n1", "GET", "/state")[1]["values"].get("x") == "new")

    def test_read_requires_acknowledgment_for_its_own_round_and_term(self):
        self.config = replace(self.config, commit_timeout_ms=1200)
        leader = self.start("n1")
        self.start("n2")
        self.elect("n1")
        self.assertEqual(self.request("n1", "PUT", "/kv/x", {"value": 4}, client="a", serial=1)[0], 200)

        def park_ordinary_heartbeat():
            with leader._condition:
                leader._next_heartbeat = time.monotonic() + 10
                leader._condition.notify_all()
                return not leader._busy

        self.until(park_ordinary_heartbeat)
        first_arrived = threading.Event()
        later_arrived = threading.Event()
        release_first = threading.Event()

        def reply_to_probe(address, path, request):
            if address != self.config.nodes["n2"]:
                raise ConnectionError("n3 is offline")
            if first_arrived.is_set():
                later_arrived.set()
                return {"term": request["term"] - 1, "success": True}
            first_arrived.set()
            if not release_first.wait(2):
                raise TimeoutError("Timed out waiting to release the first probe")
            return {"term": request["term"], "success": True}

        with (patch.object(leader.transport, "call", side_effect=reply_to_probe),
              ThreadPoolExecutor(max_workers=2) as clients):
            first = clients.submit(self.request, "n1", "GET", "/kv/x")
            try:
                self.assertTrue(first_arrived.wait(1))
                later = clients.submit(self.request, "n1", "GET", "/kv/x")
                self.assertTrue(later_arrived.wait(1))
            finally:
                release_first.set()
            self.assertEqual(first.result(), (200, {"key": "x", "value": 4}))
            status, body = later.result()
            self.assertEqual((status, body["error"]), (504, "read_timeout"))

    def test_vote_is_scoped_to_the_running_node(self):
        self.start("n1")
        request = {"term": 7, "candidateId": "n2", "lastLogIndex": 0, "lastLogTerm": 0}
        self.assertEqual(self.request("n1", "POST", "/raft/request-vote", request),
                         (200, {"term": 7, "voteGranted": True}))
        self.assertEqual(self.request("n1", "POST", "/raft/request-vote", dict(request, candidateId="n3")),
                         (200, {"term": 7, "voteGranted": False}))
        self.assertEqual(self.request("n1", "POST", "/raft/request-vote", request),
                         (200, {"term": 7, "voteGranted": True}))

        self.stop("n1")
        fresh = self.start("n1")
        self.assertEqual(fresh.status()["currentTerm"], 0)
        self.assertIsNone(fresh.status()["votedFor"])

    def test_restart_follower_under_same_leader(self):
        leader = self.start("n1")
        self.start("n2")
        self.start("n3")
        self.elect("n1")
        body = {"key": "x", "value": 42}
        self.assertEqual(self.request("n1", "POST", "/query", body), (200, {"leader_log_index": 2}))
        self.until(lambda: self.request("n2", "GET", "/state")[1]["lastApplied"] == 2)
        term = leader.status()["currentTerm"]
        self.stop("n2")
        with self.network_lock:
            self.drop_log_entries = True
        fresh = self.start("n2")
        self.assertEqual(fresh.show_state()["values"], {})
        self.assertEqual(fresh.show_log()["entries"], [])

        def rewound():
            with leader._condition:
                return leader.match_index["n2"] == 0 and leader.next_index["n2"] == 1

        self.until(rewound)
        with self.network_lock:
            self.drop_log_entries = False
        self.until(lambda: fresh.show_state()["values"] == {"x": 42})
        self.assertEqual(leader.status()["currentTerm"], term)
        self.assertEqual(fresh.show_log()["entries"], leader.show_log()["entries"])
        self.stop("n3")
        self.assertEqual(self.request("n1", "GET", "/query?key=x"), (200, body))

    def test_full_restart_starts_empty(self):
        for node_id in self.config.nodes:
            self.start(node_id)
        self.elect("n1")
        body = {"key": "x", "value": 3}
        self.assertEqual(self.request("n1", "POST", "/query", body, client="a", serial=7),
                         (200, {"leader_log_index": 2}))
        self.stop_all()
        for node_id in self.config.nodes:
            node = self.start(node_id)
            self.assertEqual(node.show_state()["values"], {})
            self.assertEqual(node.show_log()["entries"], [])
            self.assertEqual(node.status()["commitIndex"], 0)
            self.assertEqual(node.status()["lastApplied"], 0)
        self.elect("n1")
        self.assertEqual(self.request("n1", "GET", "/query?key=x"), (404, {"error": "not_found"}))
        self.assertEqual(self.request("n1", "POST", "/query", dict(body, value=8), client="a", serial=1),
                         (200, {"leader_log_index": 2}))


if __name__ == "__main__":
    unittest.main()
