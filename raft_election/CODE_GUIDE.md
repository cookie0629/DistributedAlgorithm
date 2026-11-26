# 从一条 x=3 看懂 Raft

三个节点各自有一份日志。Leader 接收写入，另外两个节点通常是 Follower，负责接收和保存日志。Follower 等不到 Leader 的消息，就可能发起选举。三节点需要两张选票才能选出 Leader，每轮选举用任期编号区分。

日志记着收到的命令，键值状态保存执行后的值。例如，日志里有 `set x=3`，执行这条命令后，状态里才有 `"x": 3`。

## 一条命令怎么走完

1. **记下来。** 客户端向 Leader 发 `POST /entries`。`add_entry()` 把 `set x=3` 追加到本地日志。
2. **发出去。** 计时线程在 `_run()` 里调用 `_replicate()`。有新日志就随 `AppendEntries` 一起发，没有新日志时就发空心跳。
3. **等确认。** Follower 保存日志后回复 `success: true`。`_receive_response()` 核对任期和角色，再记录这次请求确认了哪些日志。三节点里，Leader 自己的一份，加上一个 Follower 确认的一份，就够两份。`_advance_commit()` 检查多数派，并且只用当前任期的条目直接推进提交位置。
4. **做完再回复。** `_apply_committed()` 按日志顺序执行已提交的命令，把 `x` 设为 `3`。写入线程确认自己的条目已执行后返回 HTTP 201 和该条命令的结果。Follower 收到 Leader 的提交位置后，也会执行已提交的条目。

`commitIndex` 表示本节点确认提交到了第几条。`lastApplied` 表示本节点已经执行到了第几条。代码见 [node.py](F:/7/PA/raft_election/raft_election/node.py) 和 [state_machine.py](F:/7/PA/raft_election/raft_election/state_machine.py)。

## `emit()` 怎么帮我们看节点在做什么

[events.py](F:/7/PA/raft_election/raft_election/events.py) 里的 `emit()` 负责记录节点的运行事件。进程启动、发起选举、成为 Leader，或者一条命令追加、提交、执行时，调用处会给事件起个名字，并附上排查时需要的字段。Raft 的命令日志保存在 `self.log`，用于复制和执行命令。这里的 JSON 是记录这些动作何时发生的运行日志。

比如某个节点刚发起选举时，会调用 `emit("election_started", nodeId=self.node_id, currentTerm=self.current_term)`。它会输出类似这样的一行：

```json
{"timestamp": "2026-01-01T12:00:00+00:00", "event": "election_started", "nodeId": "n1", "currentTerm": 2}
```

- `timestamp` 由 `emit()` 自动填写，使用 UTC 时间。`event` 是调用处给出的事件名，`**fields` 把 `nodeId`、`currentTerm` 等额外字段放到同一个 JSON 对象里。`ensure_ascii=False` 让中文等字符在输出里直接可读。
- `level` 是只能通过关键字传入的日志级别，默认是 `INFO`。命令行入口把日志格式设为只输出消息正文，所以每次可见的 `emit()` 调用会向标准错误输出一行 JSON。比如 RPC 失败的 `rpc_failed` 用的是 `DEBUG`，默认的 `INFO` 配置会过滤掉它。
- 排查选举时，可以按 `currentTerm` 和 `nodeId` 找 `election_started` 与 `became_leader`。排查 `set x=3` 时，可以按条目编号对照 `entry_appended`、`commit_advanced` 和 `entry_applied`，找到命令走到了哪一步。前后两个事件带 `index`，提交事件带 `commitIndex`，表示已经提交到第几条。

## 问题一：为什么注释两行后还能写？

| `add_entry()` 中的调用 | 作用 | 注释后的情况 |
| --- | --- | --- |
| `_advance_commit()` | 追加后检查能否提交。单节点只有一个成员，自己的一份就够。 | 多节点仍可在 Follower 的确认回调中检查。单节点没有确认回调，日志会留在本地，写入等到 504。 |
| `_schedule_replication()` | 把下次发送时间提前，唤醒计时线程。 | 计时线程仍会周期发送，下一次有机会发给 Follower 时，新日志会随请求一起发送。 |

现在 `add_entry()` 里的两行都已注释。在三成员配置中，Leader 和一个 Follower 在线就能提交。只有一个成员的配置里，节点仍能当选并追加，但没有 Follower 回调推动提交，所以写入返回 504。示例配置 `configs/cluster.json` 的心跳间隔为 100 ms，实际写入时间还受网络、重试和线程调度影响。

**По-русски. Почему запись добавляется, даже если закомментировать оба вызова?**

Лидер уже добавил запись в свой журнал. При очередной отправке `AppendEntries` он передаёт её последователям. После успешного ответа `_receive_response()` всё равно вызывает `_advance_commit()`. В кластере из трёх узлов достаточно копий лидера и одного последователя. В кластере из одного узла ответов от последователей нет, поэтому без вызова в `add_entry()` запись остаётся неподтверждённой, а клиент получает 504.

## 三段代码怎么配合

- **`self._condition`** 把锁和等待放在一起。`with self._condition` 让同一时间只有一个线程改节点状态。写入线程调用 `wait()` 时会放开锁，让计时线程发送请求、让回调推进提交。执行完后，`notify_all()` 唤醒等待者。写入线程重新拿到锁，再检查自己的那条命令是否已执行。
- **`submit()`** 把网络请求交给线程池。`submit(self.transport.call, address, path, request)` 让工作线程拿着地址、路径和请求内容去调用 `transport.call()`，计时线程可以继续做其他事。返回的 `Future` 代表这一次任务。
- **Future 回调** 在任务完成后把回复交给 `_receive_response()`。投票回复只计入同一任期的选举。复制回复只确认**发出时那份请求**带到的位置，后来追加的条目要另等确认。回复带来更高任期时，节点先更新任期并退回 Follower。

## 问题二：空 Follower 怎么补日志？

**Каков механизм реализации записей на пустого фоловера?**

假设 Leader 记得 Follower 已经有 10 条日志，所以下次从第 11 条开始。Follower 重启清空了日志，收到请求就回复 `success: false` 和 `nextIndexHint: 1`。提示的值等于 Follower 的日志长度加 1，所以空日志给出的就是 `1`。

`_receive_response()` 检查回复属于当前任期，把 `nextIndex` 从 11 直接改成 1，并唤醒计时线程。下一次请求的 `prevLogIndex` 和 `prevLogTerm` 都是 0，空 Follower 就能接收并执行这批已提交的日志。只有收到有效的位置提示，Leader 才会这样跳转。10 条日志的实验见 [README.md](F:/7/PA/raft_election/README.md)。

**По-русски.** Если журнал пуст, последователь отвечает `success: false` и `nextIndexHint: 1`. Лидер сразу ставит `nextIndex = 1` и отправляет записи с начала журнала одним пакетом, если они в него помещаются. Последователь применяет подтверждённые записи по порядку.
