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
| `task_begin` | 受理一个可分次推进的压实任务，无请求字段。任务输入冻结为受理瞬间清单中的全部当前段；此后 `apply` 产生的新段不扩大范围。同一目录同时最多一个未完成任务。返回 `task`（32 位十六进制标识）、`total`（输入中不同 ID 数，删除标记计入、重复 ID 只计一次）、`completed`、`remaining`、`published`、`phase`、`generation`、`upper`。任务受理即把 `task-<id>.json` 状态原子落盘。 |
| `task_step` | 字段 `task`、`expected`、`limit`。`limit` 为 1 至 32,768 的整数；本次处理 `min(limit, total-completed)` 个尚未持久完成的不同 ID，按 ID 升序逐个裁决保留的最高修订（含墓碑），即使产物随后被丢弃也计入本次工作量。`expected` 是调用方已知的已持久完成数，受理时在发布锁内做比较并占用本次推进位：`expected` 与服务端不一致返回 `conflict`，已有推进在途返回 `busy`，非法 `limit`/`expected`/任务标识返回 `invalid`；这些请求不改变进度或数据。成功响应含 `processed`、`completed`、`remaining`、`published`。每个切片的裁决结果先写成校验段并把新的 `completed` 与切片清单原子写入任务状态，这是持久边界；已完成的 ID 在后续推进中不再重新裁决。最后一次推进在同一调用内读取全部已持久切片、整理成一个发布段，替换冻结输入段并保留受理后新增的段，然后把任务标记为 `published`；该过程只推进清单 `generation`，不消耗写入修订号（`upper` 不变）。 |
| `task_status` | 字段可选 `task`；带任务标识时可从任意新连接查询，返回 `task`、`total`、`completed`（已持久完成数）、`remaining`、`published`、`phase`（`running`/`ready`/`publishing`/`published`）、`advancing`、`generation`、`upper`。不带 `task` 时返回当前唯一未完成任务，没有则 `task=null`、`published=true`。已发布任务再推进返回 `conflict`。 |
| `status` | 可带 `job`。响应包含 `generation`、`upper`、各层段数 `levels`、作业和磁盘计数，以及 `active_chunk_task`（当前未完成分次任务标识或 `null`）。手动作业终态包括 `published`、`noop`、`capacity`、`timeout`、`unavailable` 或 `stale`。实例故障时状态请求返回 `unavailable`。 |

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

## 资源边界

每目录最多 32,768 个已登记 ID、128 个当前段、256 MiB 受管文件。墓碑计入 ID 上限。启动检查最多 1,024 个目录项。磁盘限额覆盖固定的旧段和构建产物，写入预留一次压实及临时清单的额度。容量不足返回 `capacity`。

服务最多 16 个连接和 8 个显式视图。帧含换行最多 128 KiB，帧读取限 45 秒，响应发送限 5 秒。视图租期最长 30 秒，已启动的查询持有独立引用。查询最多同时 16 个，执行限 10 秒，超时返回错误。一个发布锁串行提交，一名后台工作者，最多等待一个手动任务，手动作业保留最近 64 条。请求等待锁限 10 秒，压实期限 30 秒，存储关闭等待最多 40 秒。期限检查位于锁和工作循环边界，盘 I/O 的完成还取决于操作系统。

## 分次推进的压实任务

普通 `compact` 由后台工作者一次做完选定的 2 至 4 段；`task_begin`/`task_step` 则把同一次整理拆成多个维护窗口。任务在受理时冻结当前清单的全部段作为输入（段名、层和摘要记入 `task-<id>.json`），输入中的不同 ID 按升序构成固定工作计划；三个重叠批次（64+64+64 个操作）在种子 `91703` 下恰为 144 个不同 ID。每次 `task_step` 只裁决一个连续前缀切片中尚未完成的 ID，上限 `limit`（1..32768）约束的是实际裁决工作量：为决定保留哪个修订而读取的每个 ID 都计数，重复 ID 与删除标记都占一个位置。切片结果写成独立校验段 `run-<uuid>.bin`，随后任务状态以校验帧原子替换，`completed` 才前进；因此两次推进之间（包括服务被 `SIGKILL` 后重启）任务都停在最后一个持久边界，必须由客户端再次携带 `task`、`expected` 和 `limit` 请求才继续。

并发上，推进受理在发布锁内完成 `expected == completed` 的比较和在途占用；两个连接用同一预期进度并发推进时只有一个生效，另一个得到 `busy` 或 `conflict`。过期（`expected` 落后或超前）与非法请求在任何写操作之前被拒绝。任务未完成期间，自动与普通手动压实的段选择都会排除该任务的冻结输入段，所以既有压实不会使已完成的切片失效；反过来，分次任务发布时只替换自己的输入段，受理之后新提交的段（例如交错期间的修订 193..195 批次）原样保留，查询时仍由跨段最高修订仲裁，发布不会覆盖并发更新或让墓碑删除的向量复活。最后一次推进把所有持久切片整理成一个新段并通过 `manifest` 原子提交：任务输入占用的当前段被替换为一个段，`upper`（写入修订号）不变。发布前后的崩溃由重启恢复归类到 `0`、`completed` 或 `144` 三个边界：清单已交换而任务记录未标记发布时，重启自动对账为 `published`，并清理已并入清单的切片产物；发布前崩溃则保留全部切片，下一次 `expected=total` 的推进只做整理与发布、不重新裁决任何 ID。

任务状态、切片段、临时文件和旧视图仍引用的旧段都计入 256 MiB 受管空间与 1,024 目录项检查；推进前按切片与最终段的上限做容量预检，空间或目录项不足返回 `capacity` 且保留此前确认的进度，释放空间后用同一 `expected` 重试即可。已发布任务的状态记录保留为查询凭据，其切片产物在发布成功后删除；被替换的输入段进入退役集合，在固定视图、在途查询或普通压实工作者不再引用后由现有回收路径删除。

`tools/verify_chunked.py` 是该功能的可运行演练与强杀重放：`drill` 在独立目录执行一次预热和三次正式运行，完整复现种子 `91703` 的三批次（共用一个 `random.Random(91703)`，向量按坐标顺序取 `randint(-32768,32767)`，删除不取随机数）、固定视图受理 144 ID 任务、两次上限 72 的推进、第一次推进在“已开始处理、进度未持久”处受控暂停、另一连接提交修订 193..195 的交错批次、第三条连接在解除暂停前用全零向量 `k=64` 分别核对固定视图（`upper=192`）与当前视图（`upper=195`）的邻居 ID/修订/距离/顺序，并校验三个普通批次确认与两次查询响应均先于解除暂停；报告记录每轮两次推进实际处理的 ID 数与事件顺序。`kill` 在独立目录重放同一交错，分别在第一次推进进度持久化前后与最终发布持久化前后发送 `SIGKILL`（生效后的中断都发生在客户端收到答复之前），从原目录重启后断言任务只恢复到 0、72 或 144 个 ID、修订 193..195 保留，再用恢复进度完成任务（第二次推进不重新裁决已持久 ID）、提交修订从 196 开始的普通写入、执行一次普通压实并再次重启核对最终邻居/修订，以及仅为已完成任务保留且再无引用的数据被回收。`all` 依次执行两者；最后一行输出 `kind=chunked-verification-v1` 的 JSON 报告，退出码非零表示有断言失败。测量环境沿用 cgroup 固定的 2 CPU、2048 MiB、128 PID 上限，演练同时最多使用三条客户端连接。

## 离线验证

```bash
python3 -B -m unittest discover -v
python3 -B tools/verify_baseline.py
python3 -B tools/verify_chunked.py all --base /tmp/mvr-chunked
```

`unittest discover` 除原有 oracle、并发压实、容量、损坏和 `SIGKILL` 回归外，还包含 `tests/test_chunked.py`：144 ID 种子场景的两次推进与交错更新、重开后在 72 边界续做且每个 ID 只裁决一次（计数钩子）、同预期并发推进只有一个生效、过期/非法请求不变更进度、容量拒绝保留进度、自动与手动压实跳过活动任务输入、固定视图跨发布可读且释放后回收，以及第一次推进前后两个 `SIGKILL` 边界的进程级恢复。`tools/verify_baseline.py` 在原有基线之后自动运行 `tools/verify_chunked.py all` 并把其报告纳入总报告。

基线编译源码，执行独立 oracle、并发、损坏和实际 `SIGKILL` 恢复测试，再以种子 `91703` 执行一轮预热、三轮正式负载。每轮启动新服务，预置 2,048 个向量，用三个独立客户端进程完成 96 个耐久批次和 192 个查询。混合阶段的看门狗为 90 秒。报告最后一行包含 `systems-baseline-v1`、完整测试 stdout/stderr、原始样本、压实进度、规范化输入的 SHA-256 和可解压输入。吞吐量以批次每秒计，尾延迟为最近秩 p95。峰值 RSS 对正式服务 PID 一对一调用 `wait4`，取生命周期高水位最大值，Linux 以 KiB 计，Darwin 从字节换算。

有回环权限时，基线使用 TCP。禁止 TCP 的沙箱中，基线会记录拒绝原因，并使用测试装置提供的本地套接字对验证同一协议处理、存储和恢复路径。此时性能指标对应套接字对。目标 Runner 的 TCP 指标以该环境实际执行所得报告为准。
