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
| `status` | 可带 `job`。响应包含 `generation`、`upper`、各层段数 `levels`、作业和磁盘计数，以及当前活动盘点 `inventory`/`inventory_upper`（无盘点时为 `null`）。手动作业终态包括 `published`、`noop`、`capacity`、`timeout`、`unavailable` 或 `stale`。实例故障时状态请求返回 `unavailable`。 |
| `inventory_open` | 每个数据目录最多一个活动盘点。无请求字段。在发布锁内取开启执行期间某个完整已提交状态（当前 `manifest` 视图），原子写入耐久盘点记录后返回 `inventory`（32 位十六进制标识）、`generation`、`upper`（盘点提交上界）。已有活动盘点时返回 `busy`。不消耗修订号。 |
| `inventory_page` | 字段 `inventory`、`limit`（1 至 64）、可选 `after`（上一页最后一个 ID；首页省略或为 `null`）。按 ID 升序返回严格大于 `after` 的有效记录 `records`，每条为 `{id, revision, vector}`（`revision` 是盘点时刻该 ID 获胜记录的原修订号，`vector` 为全部 16 个坐标），并返回 `has_next`、回显 `after`/`limit` 与盘点锚点 `generation`/`upper`。删除对象不出现，同一 ID 只返回盘点时有效那条。服务端不保存翻页进度；重复同一页得到相同内容。空库、空尾页与最大合法 ID `2147483647` 均返回空记录且 `has_next=false`。 |
| `inventory_end` | 字段 `inventory`。耐久删除盘点记录并解除其对段文件的保留，返回 `{inventory, ended:true, generation, upper}`。结束后旧标识的翻页返回 `inventory_ended`；旧标识不会复用，也不会指向之后开启的新盘点。与结束重叠的页要么在途读引用保护下返回完整旧页，要么返回 `inventory_ended`。 |
| `inventory_status` | 无字段。返回 `{inventory, generation, upper}`；无活动盘点时 `inventory` 为 `null`。客户端即使丢失 `inventory_open` 答复，也可在重连后用它取回仍活动的盘点标识和提交上界。 |

批次通过整体校验后才会写盘。连接在收到确认前中断时，应由应用判断写入结果。客户端不自动重发。

嵌入式 API 使用 `from metric_vector_runs import Store`。`with Store(path) as store` 管理目录锁和工作线程。直接调用 `apply(items)`、`knn(vector, k)`、`compact()`、`status(job=None)`。`pin()` 返回 `(token, info)`，使用 `knn(vector, k, token)` 固定读视图，用 `release(token)` 释放。盘点 API 为 `inventory_open()`、`inventory_page(inv_id, after=None, limit=64)`、`inventory_end(inv_id)`、`inventory_status()`（另有 `scan_open`/`inventory_scan`/`inventory_close` 等别名）。请求错误为 `StoreError`，其 `code` 对应协议错误码。恢复检测到损坏时抛出 `Corruption`。

## 盘点（跨连接、跨重启的全量分页）

盘点是目录级、耐久的只读快照扫描，与连接和 `pin` 租期无关：

- 开启时把当前已提交视图的段文件清单（文件名、层、SHA-256）和锚点 `generation`/`upper` 以校验信封原子写入 `inventory-<id>.json`（先写 `.tmp`、fsync、`rename`、fsync 目录）。记录只命名既有不可变段，不复制向量；已有目录无需转换，首次开启会自然新增该文件。
- 盘点视图中的段（包括压实后已退出 `manifest`、仅由盘点保留的旧段）加入读取保护集，压实回收不会删除它们；在途页读取持有视图引用，结束与翻页并发时旧页仍可完整返回。
- 重启时先校验并恢复 `manifest`，再校验盘点记录与其引用段：与当前清单共享的段复用同一对象，清单外的保留段重新打开校验并登记为可回收。强杀发生在记录持久化之前，重启后盘点不存在；发生在持久化之后、答复之前，重启后完整盘点可继续翻页，`inventory_status` 可找回标识和上界。结束同样是原子删除记录：持久化前强杀则旧页重启后仍可读，持久化后强杀则旧标识失效。
- 结束生效且在途读取完成后，仅为该盘点保留的段由既有 `_collect` 流程删除并计入 `reclaimed_bytes`；盘点记录本身也计入受管字节。盘点文件与保留段都计入 256 MiB 受管空间和 1,024 项目录启动边界；开启前预留元数据额度，空间不足返回 `capacity` 且不留下任何 `inventory-*` 半成品。
- 协议还接受常见别名：操作名 `inventory_start`/`scan_open`/`inventory_scan`/`inventory_close`/`inventory_info` 以及 `{"op":"inventory","action":"open|page|end|status"}`；标识字段 `inventory_id`/`snapshot_id`/`scan_id`，游标字段 `after_id`/`cursor`/`last_id`，页大小字段 `page_size`/`size`/`count`；页响应附带 `items`、`has_more`、`next_after` 只读别名。规范字段以上表为准。

固定验收剧本（ID 0..5 的规定写入、压实暂停点、答复先于解除暂停、重启后从 ID 2 续读、强杀矩阵、回收与新盘点周期）由 `tools/inventory_scenario.py` 实现，并由 `tests/test_inventory.py` 的 15 个离线用例覆盖。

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

## 离线验证

```bash
python3 -B -m unittest discover -v
python3 -B tools/verify_baseline.py
python3 -B tools/verify_inventory.py
```

`tools/verify_inventory.py` 先运行完整 `unittest discover`（含 `tests/test_inventory.py` 的分页、并发开启、空间回收与 SIGKILL 中断恢复），再以固定输入在独立目录执行一次预热和三次正式盘点剧本：三次正式运行都校验第一张两记录页（ID 1/2，修订 6/3）、普通更新批次与精确近邻三处成功响应均先于压实解除暂停，恢复发布后查询保留新写入，重启后凭旧标识从 ID 2 续读 ID 3/4/5（修订 4/7/8）并重读首页。报告最后一行 JSON 的 `kind` 为 `systems-inventory-v1`。在禁止 TCP 的沙箱中它与基线一样回退到测试装置的本地套接字对。

基线编译源码，执行独立 oracle、并发、损坏和实际 `SIGKILL` 恢复测试，再以种子 `91703` 执行一轮预热、三轮正式负载。每轮启动新服务，预置 2,048 个向量，用三个独立客户端进程完成 96 个耐久批次和 192 个查询。混合阶段的看门狗为 90 秒。报告最后一行包含 `systems-baseline-v1`、完整测试 stdout/stderr、原始样本、压实进度、规范化输入的 SHA-256 和可解压输入。吞吐量以批次每秒计，尾延迟为最近秩 p95。峰值 RSS 对正式服务 PID 一对一调用 `wait4`，取生命周期高水位最大值，Linux 以 KiB 计，Darwin 从字节换算。

有回环权限时，基线使用 TCP。禁止 TCP 的沙箱中，基线会记录拒绝原因，并使用测试装置提供的本地套接字对验证同一协议处理、存储和恢复路径。此时性能指标对应套接字对。目标 Runner 的 TCP 指标以该环境实际执行所得报告为准。
