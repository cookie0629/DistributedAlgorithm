# Raft 项目代码导读 · 从启动到一次请求完成

如果老师问「这条请求是怎么执行的」，先打开 [server.py](raft_election/server.py) 找到 `_query()` 和 `_query_result()`，再打开 [node.py](raft_election/node.py) 的 `add_entry()` 或 `read_key()`，最后看 [state_machine.py](raft_election/state_machine.py) 如何得到结果。跟着下面的例子，可以把第一题的选举、第二题的日志和第三题的读写连起来。

## 1. 目录和模块分工

在存放 `configs` 和 `tests` 的目录运行 `python -m raft_election --node-id n1 --config configs/cluster.json`。同一份程序通过节点 ID 区分角色和数据。`__init__.py` 标识 Python 包，命令行入口是内层包里的 `__main__.py`。

| 文件 | 主要入口 | 负责什么 |
| --- | --- | --- |
| [demo.cmd](demo.cmd) 和 [demo.html](raft_election/demo.html) | 双击启动、`GET /demo` | 启动三个独立进程。浏览器从 `/status` 找到 Leader，按钮直接调用 `POST /query` 和 `GET /query`，副本链接打开各节点的 `/state` |
| [phone.cmd](phone.cmd) 和 [phone.py](raft_election/phone.py) | `wifi_addresses()`、`phone_server()` | 识别 WLAN 地址和热点网关，只接收电脑与开热点手机的请求。将演示页、状态和键值请求转发给本机同端口节点，把 `/status` 链接和 `307 Location` 的主机名换成电脑的热点地址，保留端口、路径和查询串。Raft 投票和复制仍走回环地址 |
| [configs/cluster.json](configs/cluster.json) | `nodes` 和各项毫秒数 | 定义固定成员 n1、n2、n3 以及 8001～8003 端口 |
| [config.py](raft_election/config.py) | `Config.load` | 解析 JSON，检查成员、地址、重复端口和超时关系 |
| [__main__.py](raft_election/__main__.py) | `main` | 处理启动参数、日志、服务线程和退出信号 |
| [server.py](raft_election/server.py) | `make_server`、`Handler._handle` | 接收 HTTP，解析请求，把结果和错误翻译为状态码 |
| [protocol.py](raft_election/protocol.py) | `LogEntry`、`RequestVote`、`AppendEntries` | 定义节点间消息格式，检查输入并统一 JSON 编码 |
| [node.py](raft_election/node.py) | `RaftNode` | 管理任期、角色、投票、日志、复制、提交和读取确认 |
| [transport.py](raft_election/transport.py) | `HTTPTransport.call` | 作为 HTTP 客户端向其他节点发送 RPC，限制等待时间和响应大小 |
| [state_machine.py](raft_election/state_machine.py) | `KeyValueStateMachine.apply`、`read` | 执行已提交命令，管理键值、写入回执与客户端去重 |
| [events.py](raft_election/events.py) | `emit` | 向终端输出带 UTC 时间和节点信息的 JSON 事件 |
| [tests/test_raft_kv.py](tests/test_raft_kv.py) | `RaftKVTests` | 用独立的内存节点、真实 HTTP 和可控的断网条件验证行为 |

## 2. 启动后有哪些线程？

`main()` 先加载配置，创建 `RaftNode`，再由 `make_server()` 绑定本机端口。`node.start()` 启动计时线程。HTTP 服务线程运行 `serve_forever()`，每个连接交给请求线程。主线程等待 Ctrl+C 或其他退出信号。退出时 `stop()` 唤醒等待者、等待计时线程和线程池退出，入口再关闭 HTTP 服务。进程退出后该节点的内存状态随之释放。

- **计时线程**运行 `_run()`。Follower 和 Candidate 看选举截止时间，Leader 看下次心跳的时间。计时使用单调时钟。示例配置每 100 ms 发心跳，选举等待 500～1000 ms 的随机时长，RPC 超时 200 ms，客户端等待提交或读取最多 3000 ms。
- **请求线程**从 `_handle()` 进入对应的方法。一次请求等待提交时，`Condition.wait()` 会暂时释放锁，让其他线程继续处理心跳或投票。醒来后重新持锁检查条件。
- **RPC 工作线程**执行 `transport.call()`。`_send()` 给线程池一份独立的请求副本，返回的 `Future` 完成后触发 `_receive_response()`。节点只在处理共享状态时持锁，网络往返在锁外进行。

`_condition` 使用可重入锁。多个线程可以同时等待结果，但修改同一节点的角色、日志、提交位置和状态机需要依次拿到这把锁。保证不同进程达成一致靠的是 Raft 的投票和日志复制。

## 3. 第一题 · 怎么选出 Leader？

在 `node.py` 里依次找 `_reset_deadline()`、`_start_election()`、`request_vote()`、`_receive_response()`、`_become_leader()`。

1. 节点以 Follower 身份启动。每次接受当前 Leader 的消息或投给候选人时，重设随机选举截止时间。随机化可以降低多台节点总在同一时刻发起选举的概率。
2. 超时后，`_start_election()` 在节点锁内把任期加一、投给自己，再变成 Candidate。它给同伴发送 `RequestVote(term, candidateId, lastLogIndex, lastLogTerm)`。单成员集群的一张自选票已经足够。
3. 接收方在 `request_vote()` 中检查任期和本任期的投票。`log_is_up_to_date()` 比较 `(lastLogTerm, lastLogIndex)`，先比较末条日志的任期，任期相同再比较索引。在节点锁内更新 `voted_for` 后回复。
4. `_receive_response()` 只统计当前选举的有效票。`_votes` 是集合，同一节点最多计一票。成员数为 `N` 时，多数派门槛是 `N // 2 + 1`。
5. `_become_leader()` 为每个同伴初始化复制进度，追加本任期的 `noop` 并调度复制。任何角色一旦从有效请求或回复得知更高任期，都会通过 `_follow()` 更新任期并退回 Follower。

### 看懂 GET /status

| 字段 | 对应代码 | 含义 |
| --- | --- | --- |
| `currentTerm`、`votedFor` | `current_term`、`voted_for` | 最新任期，本任期把票投给了谁 |
| `role`、`leaderId`、`leaderUrl` | `role`、`leader_id`、配置中的地址 | 本机角色和最近知道的 Leader。选举中地址可能为空 |
| `lastLogIndex`、`lastLogTerm` | `last_log()` | 本机日志最末条的位置与任期。空日志均为 0 |
| `commitIndex` | `commit_index` | 已知提交到了哪一条 |
| `lastApplied` | `last_applied` | 状态机已经执行到了哪一条 |

任何时刻应满足 `0 ≤ lastApplied ≤ commitIndex ≤ lastLogIndex`。Raft 的日志从 1 开始计数，Python 列表从 0 开始。第 `i` 条日志在 `self.log[i - 1]`。`_term_at(0)` 返回 0，用于空前缀匹配。

## 4. 第二题 · 复制一条日志

以客户端写入 `x=3` 为例。第三题的 `POST /query` 和第二题的 `POST /entries` 最终都会走这一条调用路径。

```text
请求线程      add_entry → _append_local → 追加到内存列表，唤醒计时线程，等待结果
计时线程      _run → _replicate → _send
RPC 工作线程  HTTPTransport.call → 对端 POST /raft/append-entries
对端请求线程  append_entries → 检查前缀 → 保存日志 → 回复
Leader 回调   _receive_response → _record_replication → _advance_commit
应用命令      _apply_committed → KeyValueStateMachine.apply → 唤醒等待者
请求线程      核对原条目和结果 → HTTP 响应
```

### Leader 怎样知道该发哪一段？

`next_index[peer]` 是下一次准备发给该节点的第一条索引，`match_index[peer]` 是本任期已经确认它拥有的一致前缀末尾。刚当选时，Leader 把前者设为已有日志长度加一，把后者设为 0，再追加空操作。

`_replicate()` 取 `previous = nextIndex - 1`，组装 `AppendEntries`。`prevLogIndex` 和 `prevLogTerm` 用来核对前一条。`entries` 装待复制的日志，空列表表示心跳。`leaderCommit` 传递 Leader 知道的提交位置。普通条目按编码后的大小合并，每批目标为 64 KiB。超过这个大小的单条日志独占一次 RPC，仍按一条日志提交。大请求的网络超时至少为 2 秒，为接收和解码留出时间。投票和心跳仍使用配置中的超时。

### Follower 怎么处理冲突？

`append_entries()` 先检查任期和前缀。前缀比本机日志长时，回复 `success=false` 和本机长度加一的 `nextIndexHint`。如果前一条任期不符，Leader 会回退位置重试。匹配后跳过已有的相同记录，在节点锁内从首个冲突位置用 `self.log[start:] = incoming` 替换未提交后缀，保护已提交前缀。空心跳本身不会截断日志。

Follower 只把提交进度推进到 `min(leaderCommit, prevLogIndex + len(entries))`，且进度只能增加。这个上限避免在分批复制时误执行本轮还没确认一致的尾部。

### 什么时候可以回复成功？

常规投票和复制通过 `_busy` 限制每个同伴同时在途的请求。传输大条目期间，`_heartbeat_busy` 允许每个落后副本额外有一次空心跳在途，避免它因长时间等不到消息而发起选举。这种心跳只使用已经确认的前缀，回复可以报告更高任期，不能推进提交或代替读确认。回包要匹配发出时的任期和当前角色。`_record_replication()` 根据**发出时那份请求**的前缀位置和条目数更新复制进度。

`_advance_commit()` 把自己的日志长度与每个 Follower 的 `matchIndex` 放在一起，从大到小排序。例如三台的位置为 `[7, 5, 2]`，多数派能确认到第 5 条。只有第 5 条属于本任期且超过当前提交位置，才直接把 `commitIndex` 推到 5。更早的记录随这个前缀一起提交。

`_apply_committed()` 逐条执行，并把每一条的结果按索引存进 `_apply_results`。`add_entry()` 的等待循环核对该索引仍然对应原来的条目。即使换届后同一个索引被另一条未提交命令替代，也不能把别人的结果返回给原请求。`_schedule_replication()` 会尽快把新的提交位置发给同伴。

## 5. 第三题 · 客户端看到的行为

### POST /query 怎样写入？

依据 [openapi_lock.json 的 `/query`](../Book/openapi_lock.json)，`server.py` 的 `_query_result()` 从 JSON 请求体取出 `key` 和 `value`，生成 `set` 命令。`_write()` 处理可选的一对客户端请求头。`protocol.py` 的 `parse_command()` 校验操作、键、序号和编码后的大小。`node.add_entry()` 负责角色检查、追加与等待。`_query_result()` 只取执行回执中的 `leader_log_index`，例如 `200 {"leader_log_index":2}`。这个数字来自实际执行的那条日志。

`_json_body()` 按 `Content-Length` 读取 UTF-8 JSON 对象。`json_bytes()` 对对象键排序并拒绝非标准数字，非 ASCII 字符转义后按实际字节计量。为容纳 16 MiB 的值，编码后的完整命令上限为 16 MiB 加 64 KiB。HTTP 请求体在此基础上再预留 64 KiB，供复制消息携带任期、索引等字段。电脑和手机入口共用同一请求体上限。Follower 通过 `LogEntry.parse()` 校验 RPC 中的日志条目。

### 日志索引和重试记录从哪里来？

- `values[key]` 保存当前 JSON 值。`apply(command, index)` 收到的 `index` 是 `last_applied + 1`。写入时把它放进回执，按原顺序重放时能得到相同索引。`noop` 不改变任何键。删除会移除键。
- `_clients[clientId]` 记录最近的 `(serial, 编码后的命令, 结果)`。同序号同内容返回原回执，包括首次执行的日志索引。相同序号换内容返回 `serial_conflict`，旧序号返回 `stale_serial`。检查发生在各节点按序执行日志时。
- 编号写入的重试可能有新的日志索引，客户端拿到的仍是第一次实际执行的索引。其他客户端后续写入的值会保留。省略请求头时每次 POST 都执行一次。

### GET /query 为什么能读到已确认的值？

`_query_result()` 对查询串做 URL 解码，要求一个长度至少为 1 的 `key`，然后调用 `node.read_key()`。契约只在 GET 的键上规定了最小长度，POST 接受任意字符串键。演示时建议用 `x`。文件允许读取旧值，项目按 Raft 第 8 节提供线性一致读。它依次完成以下步骤。

1. 记录当前任期和截止时间，等 `lastApplied` 所在的任期等于当前任期。由于当选时先追加了 `noop`，此时之前的提交记录都已经执行。
2. 记录 `read_index = commit_index`，新建一个只包含 Leader 自己的集合。向各同伴发送本轮独有的空 `AppendEntries`，使用该节点已确认的匹配位置作前缀。
3. `_receive_response()` 把同任期的成功回复加入本次读取的集合。读探测与常规复制进度分开处理。其他轮次的回复不能替本次投票。
4. 多数派已确认且 `last_applied ≥ read_index` 时，持锁检查角色、任期和超时，再从状态机取得 `key` 和 `value`。找不到键时返回 `404 {"error":"not_found"}`。值为 `null` 时仍有这条记录，返回 200。

`/query` 和 `/kv/` 的响应带 `Cache-Control: no-store`。`/kv/` 兼容原来的读写删除格式，`/entries` 保留含索引、任期和执行结果的 201 回执。`/log`、`/state` 和 `/status` 都是本机快照，`/health` 用于查看服务是否在线。

### `/query` 怎样报告失败？

`_query()` 根据 `ClientRequestError` 判断请求是否已经追加。浏览器演示页用 `redirect: "manual"`，遇到跳转时重新读取 `/status`，让用户点链接去 Leader。这样跨端口切换也能用。

| 响应 | 含义 |
| --- | --- |
| `307 Location` | 请求未执行，已知 Leader。可向该地址发送相同方法和请求体，GET 的编码查询串原样保留 |
| `503 leader_unknown` | 暂时无法确定 Leader，包括 GET 本轮无法获得多数确认 |
| `409 entry_lost` | POST 已经追加，等待时失去领导权，原操作未确认 |
| `503 apply_timeout` | POST 未能及时确认应用。仍可能稍后生效，超时或 5xx 后不要自动重发 POST |
| `422` | 参数或 JSON 错误。`detail` 数组中用 `loc`、`msg`、`type` 说明原因 |

项目还保留请求大小限制，超过上限时返回 413。使用可选去重头时，序号冲突或过旧会收到 409。

## 6. 纯内存运行与节点重启

每个节点进程各自持有一个 `RaftNode`。启动事件中会显示 `"storage": "memory"`。旧命令里的 `--data-dir` 仍可解析，但只会产生 `data_dir_ignored` 提示。程序不创建数据目录，也不会加载旧数据库。

| 内存中的对象 | 用途 | 新进程初值 |
| --- | --- | --- |
| `current_term`、`voted_for` | 当前任期和投票 | `0`、`None` |
| `log`、`_apply_results` | 顺序保存日志和已执行条目的回执 | 两个空列表 |
| `commit_index`、`last_applied` | 确认与执行进度 | 均为 0 |
| `_state_machine.values`、`_state_machine._clients` | 当前键值和每个客户端的最近一次请求记录 | 两个空字典 |

**单节点重启。** 假设 n1 仍是 Leader，曾确认 n2 已经复制到第 11 条。n2 重启后内存日志为空，收到 `prevLogIndex=11` 的请求时会返回 `nextIndexHint=1`。n1 的 `_record_replication()` 把 n2 的 `match_index` 降到 0，`next_index` 退到 1，重新发送日志。Leader 自身的提交进度不回退。n2 按 `leaderCommit` 依次应用命令，重建键值和去重回执。

**全部节点退出。** 重启后没有旧副本可供复制。新 Leader 先提交本轮的 `noop`，旧键不存在，客户端序号记录也已清空。日志和执行结果随运行时间增长，当前实现没有快照和压缩，适合课堂演示。

**与 Raft 论文图 2 的差异。** 论文要求任期、投票和日志跨重启保留。此版按照作业要求把它们放在内存中。进程重启会忘记已投过的票，也可能丢失构成多数派的日志副本。不能把运行期间的读写确认扩展为任意崩溃和重启下的安全保证。

下面是兼容接口（如 `/kv/x`）和节点内部的错误，`/query` 会按上一节转换响应。

| 现象 | 从哪里查 |
| --- | --- |
| `409 not_leader` 或 `leadership_lost` | `_client_error()` 返回已知的 Leader 地址。地址为空时重新查询各节点 `/status` |
| `504 commit_timeout` | 写入线程未在截止时间前确认原条目已应用。条目以后仍有机会提交 |
| `504 read_timeout` | `_check_read()` 等待本任期提交或本轮多数派确认超时 |

## 7. 怎样验证代码？

在项目目录运行 `python -B -m unittest discover -s tests -v`。测试直接读取 `../Book/openapi_lock.json`，对照 `/query` 成功响应的必填字段以及重定向头。`RaftKVTests` 用独立节点实例和动态端口隔离实验。`elect()` 主动触发选举，复制与客户端请求走真实 HTTP。测试用可控的传输层隔离节点，模拟旧 Leader 仍能接到客户端请求、却联系不到多数派的情形。

| 想查的行为 | 在测试文件中搜索 |
| --- | --- |
| POST 和 GET、URL 编码、同值更新、删除重建、旧接口共享数据 | `test_query_contract_and_shared_state`、`test_single_node_rest_and_legacy_routes` |
| 大值写入、读取、慢复制期间心跳、换届后读取 | `test_query_large_value`、`test_heartbeat_during_large_replication` |
| 无效请求被拒绝，日志长度不变 | `test_invalid_query_does_not_append`、`test_query_string_keys_replicate` |
| 跳转、Leader 未知、等待写入期间换届 | `test_query_redirect_and_unknown_leader`、`test_query_entry_lost_does_not_redirect` |
| 手机入口改写 Leader 地址，保留端口、路径和编码后的键 | `test_phone_redirect_preserves_path_and_query` |
| 空节点补齐日志并当选后重试，返回最初的日志索引 | `test_query_index_and_retries_survive_election_and_replay` |
| 新 Leader 读屏障、隔离、旧任期以及其他读取的迟到回复 | `test_noop_barrier_and_minority`、`test_read_requires_acknowledgment_for_its_own_round_and_term` |
| 回信丢失、空节点补齐、在同一个 Leader 下重启 Follower | `test_retry_after_failover_and_restart_and_follower_catchup`、`test_restart_follower_under_same_leader` |
| 进程内投票约束、全部重启后数据和去重记录清空 | `test_vote_is_scoped_to_the_running_node`、`test_full_restart_starts_empty` |

[Raft 论文图 2](../Book/raft.pdf#page=4) 对应节点状态和两种 RPC，[第 8 节](../Book/raft.pdf#page=13) 对应客户端重试和读确认。[Бёрнс 第 9 章](../Book/Бёрнс_Б_Распределенные_системы_Паттерны_проектирования_Бестселлеры.pdf#page=155) 解释资源版本在后续 CAS 和分布式锁中的用途。

## 8. 看终端事件与答辩追问

### `emit()` 怎么帮我们看节点在做什么

[events.py](raft_election/events.py) 里的 `emit()` 负责记录节点的运行事件。进程启动、发起选举、成为 Leader，或者一条命令追加、提交、执行时，调用处会给事件起个名字，并附上排查时需要的字段。Raft 的命令日志保存在 `self.log`，用于复制和执行命令。这里的 JSON 是记录这些动作何时发生的运行日志。

比如某个节点刚发起选举时，会调用 `emit("election_started", nodeId=self.node_id, currentTerm=self.current_term)`。它会输出类似这样的一行：

```json
{"timestamp": "2026-01-01T12:00:00+00:00", "event": "election_started", "nodeId": "n1", "currentTerm": 2}
```

- `timestamp` 由 `emit()` 自动填写，使用 UTC 时间。`event` 是调用处给出的事件名，`**fields` 把 `nodeId`、`currentTerm` 等额外字段放到同一个 JSON 对象里。`ensure_ascii=False` 让中文等字符在输出里直接可读。
- `level` 是只能通过关键字传入的日志级别，默认是 `INFO`。命令行入口把日志格式设为只输出消息正文，所以每次可见的 `emit()` 调用会向标准错误输出一行 JSON。比如 RPC 失败的 `rpc_failed` 用的是 `DEBUG`，默认的 `INFO` 配置会过滤掉它。
- 排查选举时，可以按 `currentTerm` 和 `nodeId` 找 `election_started` 与 `became_leader`。排查 `set x=3` 时，可以按条目编号对照 `entry_appended`、`commit_advanced` 和 `entry_applied`，找到命令走到了哪一步。前后两个事件带 `index`，提交事件带 `commitIndex`，表示已经提交到第几条。

### 问题一：为什么注释两行后还能写？

| `_append_local()` 中的调用 | 作用 | 注释后的情况 |
| --- | --- | --- |
| `_advance_commit()` | 追加后检查能否提交。单节点只有一个成员，自己的一份就够。 | 第二题的多节点演示可在 Follower 的确认回调中检查。单节点没有确认回调，日志会留在本地，`POST /query` 等到 `503 apply_timeout`。 |
| `_schedule_replication()` | 把下次发送时间提前，唤醒计时线程。 | 计时线程仍会周期发送，下一次有机会发给 Follower 时，新日志会随请求一起发送。 |

第三题把两处调用放到 `_append_local()`。新 Leader 的 `no-op` 和客户端写请求都走这里，因此只有一个成员时也能提交。示例配置的心跳间隔为 100 ms，实际写入时间还受网络、重试和线程调度影响。

**По-русски. Почему запись добавляется, даже если закомментировать оба вызова?**

Лидер уже добавил запись в свой журнал. При очередной отправке `AppendEntries` он передаёт её последователям. После успешного ответа `_receive_response()` всё равно вызывает `_advance_commit()`. В кластере из трёх узлов достаточно копий лидера и одного последователя. В кластере из одного узла ответов от последователей нет, поэтому без вызова в `_append_local()` запись остаётся неподтверждённой, а клиент получает 503 apply_timeout при POST /query.

### 问题二：空 Follower 怎么补日志？

**Каков механизм реализации записей на пустого фоловера?**

假设有 10 条写入和 1 条 `no-op` 时又选出了 Leader。它把尚未启动过的 Follower 的 `nextIndex` 也初始化为 12。该 Follower 第一次启动后收到请求，发现自己的日志是空的，于是回复 `success: false` 和 `nextIndexHint: 1`。提示等于 Follower 的日志长度加 1，所以空日志给出的就是 `1`。

`_receive_response()` 检查回复属于当前任期，`_record_replication()` 将 `nextIndex` 调到 1，并唤醒计时线程。下一次请求的 `prevLogIndex` 和 `prevLogTerm` 都是 0，空 Follower 就能保存日志，并按已知的提交位置执行。进程重启后也会从空日志开始，之前确认过的复制进度需要同步回退。测试 `test_retry_after_failover_and_restart_and_follower_catchup` 演示了先写 10 条、再启动空节点的过程。

**По-русски.** Если журнал пуст, последователь отвечает `success: false` и `nextIndexHint: 1`. Лидер сразу ставит `nextIndex = 1` и отправляет записи с начала журнала одним пакетом, если они в него помещаются. Последователь применяет подтверждённые записи по порядку.
