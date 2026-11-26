# Python Raft 演示

三个节点会选出一个 Leader。你可以让 Leader 把 `x` 设为 `3`，再查看这条命令怎样出现在其他节点的日志和键值状态里。运行需要 Python 3.13 或更高版本，使用标准库。

## 启动三个节点

打开三个 PowerShell 窗口，每个窗口先运行同一条命令进入项目目录。

```powershell
Set-Location F:\7\PA\raft_election
```

然后每个窗口各运行下面一行，对应端口为 8001、8002、8003。演示结束后，在各窗口按 Ctrl+C 停止节点。

```powershell
python -m raft_election --node-id n1 --config configs/cluster.json
python -m raft_election --node-id n2 --config configs/cluster.json
python -m raft_election --node-id n3 --config configs/cluster.json
```

## 找到 Leader，写入 x=3

在第四个 PowerShell 窗口运行下面的命令。如果暂时找不到 Leader，等一会儿再运行这段。

```powershell
$nodes = 8001..8003 | ForEach-Object {
    Invoke-RestMethod "http://127.0.0.1:$_/status"
}
$leader = $nodes | Where-Object role -eq 'leader' | Select-Object -First 1
if (-not $leader) { throw 'Leader not found. Wait and try again.' }
$leaderUrl = $leader.leaderUrl

Invoke-RestMethod "$leaderUrl/entries" -Method Post -ContentType 'application/json' `
    -Body '{"command":{"op":"set","key":"x","value":3}}' | ConvertTo-Json -Depth 5
```

成功时返回 HTTP 201，响应带有 `committed: true`、`applied: true` 和 `result`，表示命令已提交，Leader 也已经把 `x` 设成了 `3`。

## 看日志和结果

```powershell
Invoke-RestMethod "$leaderUrl/log" | ConvertTo-Json -Depth 5
8001..8003 | ForEach-Object {
    Invoke-RestMethod "http://127.0.0.1:$_/state" | ConvertTo-Json -Depth 5
}
```

`/log` 里能找到 `set x=3` 这条命令。`/state` 的 `values` 是各节点执行后的键值，稍等片刻，三个节点都应看到 `"x": 3`。

- **409** 表示接收写入的节点当前不是 Leader，或等待期间失去了 Leader 身份。重新查 `/status` 找到 Leader，看 `/log` 确认原写入的情况。
- **504** 表示等待超时，原命令仍可能稍后提交。查看 `/log` 和 `/state` 后再决定是否重试。
- **重启** 会清空该节点的内存日志和键值。若其他节点还保留日志，重启的节点可以通过复制补齐。

## 发送 10 条日志，观察空节点补齐

先停止上一轮的节点，让这轮从空日志开始。在项目目录的 PowerShell 中生成一份心跳间隔为 0.5 秒的临时配置。选举超时也调长，给心跳留出余量。

```powershell
$config = Get-Content configs/cluster.json -Raw | ConvertFrom-Json
$config.heartbeat_interval_ms = 500
$config.election_timeout_min_ms = 2500
$config.election_timeout_max_ms = 3000
$config | ConvertTo-Json -Depth 5 | Set-Content "$env:TEMP/raft-heartbeat-500.json" -Encoding utf8
```

在两个 PowerShell 窗口中各运行一行，暂时让 n3 保持关闭。三成员集群有两个在线节点就能选出 Leader 并提交日志。

```powershell
python -m raft_election --node-id n1 --config "$env:TEMP/raft-heartbeat-500.json"
python -m raft_election --node-id n2 --config "$env:TEMP/raft-heartbeat-500.json"
```

### 1. 用浏览器找 Leader

等几秒，再用浏览器打开 `http://127.0.0.1:8001/status` 和 `http://127.0.0.1:8002/status`。哪个页面显示 `"role": "leader"`，就把哪个地址填进下面这行。这里以 8001 当选为例。如果两个页面都还没有 Leader，过一会儿再刷新。

```powershell
$leaderUrl = 'http://127.0.0.1:8001'
```

### 2. 先手动写一条，再看日志

在同一个 PowerShell 窗口运行下面两行。

```powershell
$body = '{"command":{"op":"set","key":"x","value":1}}'
Invoke-RestMethod -Uri "$leaderUrl/entries" -Method Post -ContentType 'application/json' -Body $body
```

第一行准备命令，意思是「把 `x` 设为 `1`」。第二行才把它发出去。`-Method Post` 表示提交这条命令，`-Body $body` 表示请求里装着刚才那段 JSON。

看到 `index = 1` 和 `committed = True` 后，在浏览器打开 **Leader 地址加上 `/log`**，例如 `http://127.0.0.1:8001/log`。在 `entries` 里就能看到第一条命令。再打开同一个节点的 `/state`，在 `values` 里可以看到执行后的 `"x": 1`。

### 3. 用同样的方法写完剩下九条

```powershell
foreach ($value in 2..10) {
    $body = @"
{"command":{"op":"set","key":"x","value":$value}}
"@
    Invoke-RestMethod -Uri "$leaderUrl/entries" -Method Post -ContentType 'application/json' -Body $body -ErrorAction Stop
}
```

`2..10` 是 2 到 10。每轮把 `$value` 换成一个数字，再发一次和刚才相同的 `POST`。`@"` 和 `"@` 之间的 JSON 会用当前的数字替换 `$value`。第一条手动发，剩下九条用循环发，总共 10 条。

**答辩时可以边点边讲。**「我先在 `/status` 找到 Leader，再向它的 `/entries` 发送一条把 `x` 设为 `1` 的命令。Leader 先把命令记入日志，另一个在线节点保存并确认后，Leader 就能提交并执行。我打开 `/log` 给您看这条记录，再打开 `/state` 给您看执行结果。接下来重复同样的请求，把 `x` 依次设为 2 到 10。」

**По-русски.** Через `/status` я нахожу лидера. Затем отправляю ему `POST /entries` с командой `set x=1`. Лидер добавляет команду в журнал, получает подтверждение от второго узла и выполняет её. В `/log` видна запись, а в `/state` — значение `x`. Цикл повторяет тот же запрос для значений от 2 до 10.

### 4. 启动空节点当场看结果

等第 10 条写入成功后，在项目目录的另一个 PowerShell 窗口启动 n3。Leader 会自动把已有日志发给它。

```powershell
python -m raft_election --node-id n3 --config "$env:TEMP/raft-heartbeat-500.json"
```

回到客户端窗口确认 n3 有 10 条日志，执行位置 `lastApplied` 到了 10，最终 `values.x` 为 10。刚启动时可以隔一会儿再查。

```powershell
Invoke-RestMethod http://127.0.0.1:8003/log | ConvertTo-Json -Depth 5
Invoke-RestMethod http://127.0.0.1:8003/state | ConvertTo-Json -Depth 5
```

### 答辩题：空节点补齐 10 条要多久？

`nextIndex` 是 Leader 下次准备从第几条开始发。下面从空节点能接收请求时算，假设网络正常，10 条短命令能装进一批。

| Leader 记住的 `nextIndex` | 所需时间 |
| --- | --- |
| `1`。像上面的演示，Leader 在空日志时当选，n3 一直离线。 | 下一次心跳把 10 条一起发过去。通常等 0～0.5 秒，再加传输和处理时间。 |
| `11`。例如 n3 已同步到第 10 条，重启后日志清空，原 Leader 还记得它的旧进度。 | 第一次请求收到 `success: false` 和 `nextIndexHint: 1`。Leader 立即从第 1 条重发，一批发齐 10 条。时间主要是等第一次心跳的 0～0.5 秒，再加两次 RPC 的传输和处理时间。 |

想演示第二种情况，等 n3 同步完后，只重启 n3。Leader 的终端会显示 `replication_rewind`，其中 `prevLogIndex` 是 `10`，`nextIndex` 是 `1`。再打开 n3 的 `/log`，就能看到补回来的 10 条记录。

**По-русски.** При `nextIndex = 1` лидер отправляет все 10 коротких записей одним запросом. При `nextIndex = 11` пустой узел отвечает `success: false` и `nextIndexHint: 1`. Лидер сразу отправляет все записи с первой, без ожидания следующего интервала. Интервал 0,5 с определяет ожидание первой отправки, а обмен запросами занимает дополнительное время.

老师问的两行代码和空 Follower 补齐过程，见 [CODE_GUIDE.md](F:/7/PA/raft_election/CODE_GUIDE.md)。
