# metric-vector-runs

本地精确向量检索组件。它接受 16 维有符号 16 位整数向量和 `0..2147483647` 的整数 ID，按平方欧氏距离和 ID 升序返回邻居。源码使用 Python 3.11 标准库，可嵌入应用，也可通过 `127.0.0.1` 上的 JSON Lines 服务访问。

## 从空目录开始

在仓库根目录运行以下 Bash 命令。目录锁会拒绝同时打开同一存储目录的第二个进程。

```bash
work=$(mktemp -d)
python3 -B -m metric_vector_runs serve --root "$work/data" --port 0 >"$work/ready" &
server=$!
while [ ! -s "$work/ready" ]; do kill -0 "$server" || break; sleep 0.1; done
port=$(python3 -B -c 'import json,sys; print(json.load(open(sys.argv[1]))["port"])' "$work/ready")

mkfifo "$work/requests"
python3 -B -m metric_vector_runs client --port "$port" <"$work/requests" &
reader=$!
exec 3>"$work/requests"
printf '%s\n' '{"op":"apply","items":[{"op":"put","id":7,"vector":[0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0]}]}' '{"op":"pin"}' >&3
# 等待读者输出 pin 响应，再从另一条连接提交删除。
printf '%s\n' '{"op":"apply","items":[{"op":"delete","id":7}]}' '{"op":"compact"}' | \
  python3 -B -m metric_vector_runs client --port "$port"
# 用 compact 返回的 job 编号查询。需要时重复读取，直到作业终止。
printf '%s\n' '{"op":"status","job":1}' | python3 -B -m metric_vector_runs client --port "$port"
printf '%s\n' '{"op":"knn","vector":[0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0],"k":10}' '{"op":"release"}' \
  '{"op":"knn","vector":[0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0],"k":10}' >&3
exec 3>&-
wait "$reader"
kill -TERM "$server"
wait "$server"
python3 -B -m metric_vector_runs serve --root "$work/data" --port 0
```

固定视图中的查询仍可见 ID 7。释放视图后查询返回空列表。重启保留删除状态，此前连接及其视图已失效。

每条请求和响应各占一行。响应通过 `ok` 表示成功或失败。失败响应包含 `error` 与 `message`。

| 操作 | 请求字段和响应 |
| --- | --- |
| `apply` | `items` 包含 1 至 64 个 `put` 或 `delete`。每项按输入顺序取得修订号，返回包含端点的 `first_revision`、`last_revision`。同一 ID 的最后一项生效。删除未知 ID 会登记墓碑。 |
| `pin` / `release` | 每连接可固定一个视图。`pin` 返回 `generation` 和 `upper`。显式视图过期后查询返回 `expired`，可先执行 `release` 再固定新视图。 |
| `knn` | 字段为 `vector` 和 `k`，`1 <= k <= 64`。返回 `generation`、`upper`、`neighbors` 及 `visited_blocks`、`skipped_blocks`、`distance_calculations`。邻居包含 `id`、`revision`、`distance`。 |
| `compact` | 返回作业编号 `job`。同一工作者处理自动和手动整理。 |
| `status` | 可带 `job`。响应包含 `generation`、`upper`、各层段数 `levels`、作业和磁盘计数。手动作业终态包括 `published`、`noop`、`capacity`、`timeout`、`unavailable` 或 `stale`。实例故障时状态请求返回 `unavailable`。 |

批次通过整体校验后才会写盘。连接在收到确认前中断时，应由应用判断写入结果。客户端不自动重发。

嵌入式 API 使用 `from metric_vector_runs import Store`。`with Store(path) as store` 管理目录锁和工作线程。直接调用 `apply(items)`、`knn(vector, k)`、`compact()`、`status(job=None)`。`pin()` 返回 `(token, info)`，使用 `knn(vector, k, token)` 固定读视图，用 `release(token)` 释放。请求错误为 `StoreError`，其 `code` 对应协议错误码。恢复检测到损坏时抛出 `Corruption`。

## 格式与耐久性

段文件全部为小端。节区按下列顺序排列，长度和计数验证通过后才读取对应节区。SHA-256 校验范围为整个文件除最后 32 字节外的内容。清单也记录各段摘要。

| 节区 | 格式 |
| --- | --- |
| 36 字节头 | 8 字节魔数 `MVRSEG01`，然后为 7 个 `u32`，依次是版本 `1`、目录记录数、活向量数、块数、目录节区字节数、包围盒节区字节数、载荷节区字节数。 |
| 修订目录 | ID 严格递增。每项为 `u32 ID`、`u64 修订`、`u32 载荷记录索引`。索引 `0xffffffff` 表示墓碑。 |
| 包围盒目录 | 每项为 `u32 起始载荷记录索引`、`u32 记录数`、16 个 `i16` 下界、16 个 `i16` 上界及该块载荷的 32 字节 SHA-256。 |
| 向量载荷 | 每项为 `u32 ID` 和 16 个 `i16` 坐标。按坐标元组及 ID 字典序排序后连续切分，每块最多 32 条。 |
| 校验尾 | 32 字节原始 SHA-256。 |

查询按包围盒距离下界排列块，打开段文件并读取需要访问的块。候选满且下界严格大于当前最差距离时才跳过其余块。候选修订仍需在固定视图的其他段目录中检查，包含跳过的载荷和只有墓碑的段。距离及平方和用 Python 整数计算。

自动压实优先从较高层取该层最早的四段，L0 移到 L1，L1 移到 L2，L2 原层重写。有手动请求且未达到自动阈值时，取清单中最早的二至四段，提升到输入最高层的下一层，上限为 L2。按 ID 流式归并，保留每组最高修订，包括墓碑。构建阶段固定输入，在发布锁外生成候选。发布时重新检查输入仍在当前清单，并保留构建期间的新提交。旧段只有在当前清单、读者和工作者都不再引用时才会删除。

`manifest` 是唯一提交根，由十六进制 SHA-256、一字节换行和 UTF-8 JSON 构成。JSON 含 `version`、`generation`、`upper` 及 `[文件名, 层, SHA-256]` 列表。先同步段临时文件，替换到唯一终名并同步目录。再同步 `manifest.tmp`，原子替换 `manifest` 并同步目录，最后更新内存视图和确认写入。重启先验证根及所有引用，再删除未引用的受管文件。根缺失的非空目录、发生损坏的根或被引用段会保留现场并拒绝就绪。发布或同步出错会停止当前实例的读写，正常重启重新判定权威根。

## 局部损坏恢复（显式启用）

默认行为不变：只要任一已提交段的块校验、整文件校验或清单校验失败，`serve` 就拒绝打开并保留现场。需要在局部向量载荷损坏后继续服务完好区域时，显式启用恢复模式：

```bash
python3 -B -m metric_vector_runs serve --root "$work/data" --port 0 --recover
# 等价拼写：--recovery、--corruption-recovery；或环境变量 MVR_RECOVERY=1
```

嵌入式 API 对应 `Store(path, recovery=True)`（也接受 `recover=True`）与 `metric_vector_runs.serve(..., recovery=True)`。健康目录在数据完好时加该标志也会直接打开，查询、写入和压实行为与普通模式完全一致；`status` 响应新增 `recovery`、`damaged_blocks`、`degraded_segments` 三个只读字段。

恢复模式的可信边界是提交根与修订关系：`manifest` 自身校验、字段与 `generation/upper` 一致性必须通过；每个被引用段的头、长度计数和修订目录（ID 严格递增、修订范围与唯一性、载荷位置）必须结构合法。这些部分不可信时，恢复启动同样拒绝并保留现场。向量载荷按块判定：块 SHA-256 或块内语义交叉校验失败的块被隔离为 `damaged`，其中坐标不再作为精确数据使用；段尾整文件摘要与清单记录摘要不符不再导致整目录拒绝。

查询协议与排序约定不变。恢复模式下 `knn` 只对校验通过的块计算精确候选，修订胜负仍由各段修订目录按最高修订判定（等距按 ID 升序）。对视图中仍由受损块承载的活修订，用其包围盒距离下界判断它是否可能进入前 `k`：只要存在这样的未决候选可能触及第 `k` 名（或精确胜者不足 `k` 个），答复即为 `{"ok": false, "error": "unavailable", ...}`；能够证明完整精确结果时返回与普通模式相同的 `neighbors`（含 `id`、`revision`、`distance`）和计数。固定视图按固定的 `generation/upper` 与它自己的段集合判定，不受后续写入或压实影响。

修复流程完全复用原有协议：恢复启动后，操作员用 `apply` 按正常修订号补写或删除受损对象；随后 `compact` 归并。压实只在所有胜出修订均可读时才能发布；若选中的输入仍含未被新写入覆盖的受损胜出修订，手动作业终态为 `unavailable`，权威清单保持不变——受损修订对查询的影响继续存在（相关查询仍返回 `unavailable`），且归并严格按修订号取最新，较旧向量不会重新出现。全部受损对象补录完成后，压实产出全新的健康段，旧段进入退役集合；释放仍固定旧视图的 `pin` 后，仅被该视图占用的受损旧段会被回收（`status` 的 `reclaimed_bytes` 增长）。此后不带 `--recover` 的普通 `serve` 即可读到完整新状态。

## 资源边界

每目录最多 32,768 个已登记 ID、128 个当前段、256 MiB 受管文件。墓碑计入 ID 上限。启动检查最多 1,024 个目录项。磁盘限额覆盖固定的旧段和构建产物，写入预留一次压实及临时清单的额度。容量不足返回 `capacity`。

服务最多 16 个连接和 8 个显式视图。帧含换行最多 128 KiB，帧读取限 45 秒，响应发送限 5 秒。视图租期最长 30 秒，已启动的查询持有独立引用。查询最多同时 16 个，执行限 10 秒，超时返回错误。一个发布锁串行提交，一名后台工作者，最多等待一个手动任务，手动作业保留最近 64 条。请求等待锁限 10 秒，压实期限 30 秒，存储关闭等待最多 40 秒。期限检查位于锁和工作循环边界，盘 I/O 的完成还取决于操作系统。

## 离线验证

```bash
python3 -B -m unittest discover -v
python3 -B -m unittest tests.test_recovery -v
python3 -B tools/verify_baseline.py
python3 -B tools/verify_recovery.py
```

`tests/test_recovery.py` 覆盖 64 条确定性向量的局部载荷损坏验收（普通启动拒绝、`--recover` 后 ID 0/修订 1/距离 0 与受损区域 `unavailable`）、单 ID 损坏的允许契约、清单与修订目录受损仍拒绝并保留现场、暂停压实窗口内的固定/当前视图在线进展（修订 65–97、ID 41/74/1000001、ID 64/97、答复先于解除暂停）、固定视图释放后受损段回收、压实前后两个 SIGKILL 中断的恢复路径（修订 97 保留、98 连续推进、压实重启读回）以及部分补录时压实不得丢失受损修订。`tools/verify_recovery.py` 是同一套场景的独立在线演练：独立目录下一次预热加三次正式运行（最多三条客户端连接），并输出 `systems-recovery-v1` JSON 报告。

基线编译源码，执行独立 oracle、并发、损坏和实际 `SIGKILL` 恢复测试，再以种子 `91703` 执行一轮预热、三轮正式负载。每轮启动新服务，预置 2,048 个向量，用三个独立客户端进程完成 96 个耐久批次和 192 个查询。混合阶段的看门狗为 90 秒。报告最后一行包含 `systems-baseline-v1`、完整测试 stdout/stderr、原始样本、压实进度、规范化输入的 SHA-256 和可解压输入。吞吐量以批次每秒计，尾延迟为最近秩 p95。峰值 RSS 对正式服务 PID 一对一调用 `wait4`，取生命周期高水位最大值，Linux 以 KiB 计，Darwin 从字节换算。

有回环权限时，基线使用 TCP。禁止 TCP 的沙箱中，基线会记录拒绝原因，并使用测试装置提供的本地套接字对验证同一协议处理、存储和恢复路径。此时性能指标对应套接字对。目标 Runner 的 TCP 指标以该环境实际执行所得报告为准。
