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
| `submit` | 字段为 `producer`（1 至 16）、`batch`（正的有符号 64 位整数）和 `items`（同 `apply`）。采集端从批次 1 开始连续提交。新批次沿用 `apply` 的整批语义和修订区间，响应另含 `producer`、`batch` 和 `replayed`。同号重发相同有序操作返回原修订区间且 `replayed=true`，不产生受管文件写入或持久同步；同号不同操作返回 `conflict`。跳号返回 `gap`，窗口满返回 `window_full`，已结清编号返回 `settled`。 |
| `result` | 字段为 `producer`、`batch`。只读取已成功提交批次的原修订区间，不写入任何文件。未提交返回 `unknown`，已结清返回 `settled`。 |
| `settle` | 字段为 `producer`、`batch`。结清该号及以前的成功批次并释放窗口名额，不分配向量修订。重复结清成功；结清未来批次返回 `invalid`。 |
| `pin` / `release` | 每连接可固定一个视图。`pin` 返回 `generation` 和 `upper`。显式视图过期后查询返回 `expired`，可先执行 `release` 再固定新视图。 |
| `knn` | 字段为 `vector` 和 `k`，`1 <= k <= 64`。返回 `generation`、`upper`、`neighbors` 及 `visited_blocks`、`skipped_blocks`、`distance_calculations`。邻居包含 `id`、`revision`、`distance`。 |
| `compact` | 返回作业编号 `job`。同一工作者处理自动和手动整理。 |
| `status` | 可带 `job`。响应包含 `generation`、`upper`、各层段数 `levels`、作业和磁盘计数、`ledger_bytes` 以及各采集端的 `settled`、`committed`、`open_batches`。手动作业终态包括 `published`、`noop`、`capacity`、`timeout`、`unavailable` 或 `stale`。实例故障时状态请求返回 `unavailable`。 |

批次通过整体校验后才会写盘。连接在收到确认前中断时，应由应用判断写入结果。普通 `apply` 客户端不自动重发；编号采集端可在换连接或重启后用原 `producer`、`batch` 重发，或直接用 `result` 取回结果。操作比较基于规范化后的操作内容与顺序，JSON 字段顺序不影响判断。

每个采集端最多保留八个未结清的成功批次。窗口满时新编号批次得到 `window_full`，旧答复仍可重取，其他采集端和普通 `apply` 不受影响。因窗口、跳号或容量原因被拒绝的批次不消耗批次号或向量修订，条件解除后可用原编号重试。压实、断线和重启都不会结清批次；只有显式 `settle` 会推进结清前沿。

嵌入式 API 使用 `from metric_vector_runs import Store`。`with Store(path) as store` 管理目录锁和工作线程。直接调用 `apply(items)`、`submit(producer, batch, items)`、`result(producer, batch)`、`settle(producer, batch)`、`knn(vector, k)`、`compact()`、`status(job=None)`。`pin()` 返回 `(token, info)`，使用 `knn(vector, k, token)` 固定读视图，用 `release(token)` 释放。请求错误为 `StoreError`，其 `code` 对应协议错误码（含 `conflict`、`gap`、`window_full`、`settled`、`unknown`）。恢复检测到损坏时抛出 `Corruption`。

## 格式与耐久性

段文件全部为小端。节区按下列顺序排列，长度和计数验证通过后才读取对应节区。SHA-256 校验范围为整个文件除最后 32 字节外的内容。清单也记录各段摘要。

| 节区 | 格式 |
| --- | --- |
| 36 字节头 | 8 字节魔数 `MVRSEG01`，然后为 7 个 `u32`，依次是版本 `1`、目录记录数、活向量数、块数、目录节区字节数、包围盒节区字节数、载荷节区字节数。 |
| 修订目录 | ID 严格递增。每项为 `u32 ID`、`u64 修订`、`u32 载荷记录索引`。索引 `0xffffffff` 表示墓碑。 |
| 包围盒目录 | 每项为 `u32 起始载荷记录索引`、`u32 记录数`、16 个 `i16` 下界、16 个 `i16` 上界及该块载荷的 32 字节 SHA-256。 |
| 向量载荷 | 每项为 `u32 ID` 和 16 个 `i16` 坐标。按坐标元组及 ID 字典序排序后连续切分，每块最多 32 条。 |
| 校验尾 | 32 字节原始 SHA-256。 |

编号批次的采集端状态存放在受管的 `ledger-<32 hex>.bin` 文件中，同样为小端并以 32 字节 SHA-256 结尾。文件头为 8 字节魔数 `MVRLG01\0` 加版本、采集端行数和记录行数三个 `u32`；采集端行是 `u8 编号`、`u64 结清前沿`、`u64 已提交前沿`；批次记录行是 `u8 采集端`、`u64 批次号`、`u64 首修订`、`u64 末修订`、`u32 载荷长度`，其后紧跟规范化 JSON 操作载荷。恢复时校验窗口连续性（每个采集端的未结清批次恰好覆盖结清前沿之后到已提交前沿的连续编号，且不超过八个）、修订范围和载荷形状。

`manifest` 是唯一提交根，由十六进制 SHA-256、一字节换行和 UTF-8 JSON 构成。JSON 含 `version`、`generation`、`upper`、`[文件名, 层, SHA-256]` 段列表，以及在存在编号批次状态时的 `ledger`（`[文件名, SHA-256]`）。编号提交先同步段临时文件和 ledger 临时文件，再在同一次清单原子替换中让两者一起生效；因此任何成功答复都对应已持久生效的完整批次，重放分支在任何文件 I/O 之前返回。结清只重写 ledger 和清单，不分配向量修订。先同步临时文件，替换到唯一终名并同步目录。再同步 `manifest.tmp`，原子替换 `manifest` 并同步目录，最后更新内存视图和确认写入。重启先验证根及所有引用，再删除未引用的受管文件（包括被替换的旧 ledger）。根缺失的非空目录、发生损坏的根或被引用段/ledger 会保留现场并拒绝就绪。发布或同步出错会停止当前实例的读写，正常重启重新判定权威根。没有 ledger 键的旧版清单仍可打开，首次编号提交时再引入该键。

查询按包围盒距离下界排列块，打开段文件并读取需要访问的块。候选满且下界严格大于当前最差距离时才跳过其余块。候选修订仍需在固定视图的其他段目录中检查，包含跳过的载荷和只有墓碑的段。距离及平方和用 Python 整数计算。

自动压实优先从较高层取该层最早的四段，L0 移到 L1，L1 移到 L2，L2 原层重写。有手动请求且未达到自动阈值时，取清单中最早的二至四段，提升到输入最高层的下一层，上限为 L2。按 ID 流式归并，保留每组最高修订，包括墓碑。构建阶段固定输入，在发布锁外生成候选。发布时重新检查输入仍在当前清单，并保留构建期间的新提交。旧段只有在当前清单、读者和工作者都不再引用时才会删除。

`manifest` 是唯一提交根，由十六进制 SHA-256、一字节换行和 UTF-8 JSON 构成。JSON 含 `version`、`generation`、`upper` 及 `[文件名, 层, SHA-256]` 列表。先同步段临时文件，替换到唯一终名并同步目录。再同步 `manifest.tmp`，原子替换 `manifest` 并同步目录，最后更新内存视图和确认写入。重启先验证根及所有引用，再删除未引用的受管文件。根缺失的非空目录、发生损坏的根或被引用段会保留现场并拒绝就绪。发布或同步出错会停止当前实例的读写，正常重启重新判定权威根。

## 资源边界

每目录最多 32,768 个已登记 ID、128 个当前段、256 MiB 受管文件。墓碑计入 ID 上限。启动检查最多 1,024 个目录项。ledger 终文件、临时文件和 `manifest.tmp` 与段文件一样计入磁盘配额和目录项限制；被替换的旧 ledger 在清单生效后立即回收，反复结清并继续写入不会积累无用批次数据。磁盘限额覆盖固定的旧段、ledger 和构建产物，写入预留一次压实及临时清单的额度。容量不足返回 `capacity`。

服务最多 16 个连接和 8 个显式视图。帧含换行最多 128 KiB，帧读取限 45 秒，响应发送限 5 秒。视图租期最长 30 秒，已启动的查询持有独立引用。查询最多同时 16 个，执行限 10 秒，超时返回错误。一个发布锁串行提交，一名后台工作者，最多等待一个手动任务，手动作业保留最近 64 条。请求等待锁限 10 秒，压实期限 30 秒，存储关闭等待最多 40 秒。期限检查位于锁和工作循环边界，盘 I/O 的完成还取决于操作系统。

## 离线验证

```bash
python3 -B -m unittest discover -v
python3 -B tools/verify_baseline.py
python3 -B tools/idempotency_drill.py
```

`test_idempotent.py` 覆盖编号批次的冲突与跳号、字段顺序无关的规范化比较、八名额窗口与采集端隔离、并发重发最多一次提交、覆盖/删除/压实/重启后的原区间取回、冻结版本目录兼容，以及 `submit` 和 `settle` 在持久化边界两侧的真实 `SIGKILL` 恢复。

`idempotency_drill.py` 在独立目录执行一次预热和三次正式运行，服务固定为 2 CPU、2048 MiB 内存、cgroup 128 PID 上限和最多三条并发客户端连接。每轮复现暂停压实期间的编号提交、普通 `apply` 覆盖与零 I/O 重放，按顺序记录请求答复、解除暂停和压实发布，并分别统计重放造成的受管文件写入次数和持久同步次数（正式轮均为零）；随后填满一个采集端的八个名额，验证其他采集端仍可提交，并在结清一个名额后用原编号提交此前被拒绝的第九批。

基线编译源码，执行独立 oracle、并发、损坏和实际 `SIGKILL` 恢复测试，再以种子 `91703` 执行一轮预热、三轮正式负载。每轮启动新服务，预置 2,048 个向量，用三个独立客户端进程完成 96 个耐久批次和 192 个查询。混合阶段的看门狗为 90 秒。报告最后一行包含 `systems-baseline-v1`、完整测试 stdout/stderr、原始样本、压实进度、规范化输入的 SHA-256 和可解压输入。吞吐量以批次每秒计，尾延迟为最近秩 p95。峰值 RSS 对正式服务 PID 一对一调用 `wait4`，取生命周期高水位最大值，Linux 以 KiB 计，Darwin 从字节换算。

有回环权限时，基线使用 TCP。禁止 TCP 的沙箱中，基线会记录拒绝原因，并使用测试装置提供的本地套接字对验证同一协议处理、存储和恢复路径。此时性能指标对应套接字对。目标 Runner 的 TCP 指标以该环境实际执行所得报告为准。
