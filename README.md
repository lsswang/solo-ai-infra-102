# 地铁牵引录波抗伪同步解包器 + 牵引送电审批台

面向城市轨道交通牵引变电所的录波采集终端：终端不间断上送
**12 字节定长头 + 变长波形体 + 4 字节 CRC** 的二进制帧。真实 ADC 采样波形中
会高频自然出现与同步魔数 `A5 5A` 完全相同的字节组合（本方案 35000 帧压测语料中
注入/自然出现 **119,315** 次伪魔数），旧前置机「见魔数就切」会把约半数合法帧
撕成碎片。本仓库交付：

1. **抗伪同步头二进制流式解包器**：两条等价实现路线（零拷贝整帧批量 / 跨块增量
   CRC 流水线），任意切包、逐字节渗流、零长哑帧、载荷伪魔数、坏帧单字节重锁、
   断链重叠续传全部与整块直解**逐字节相同**；
2. **牵引送电审批台**：SQLite 本地库，读入解码出的馈线峰值电流/绝缘阻值，
   联动检修挂牌接地锁与片区送电配额做单馈线多场景裁决，操作票出票即快照、
   数据库触发器保证旧票只读；
3. **三项独立红线验收**（`python3 acceptance.py`，终验 **44/44 通过**，
   26 个单元测试全部通过）与 35000 帧性能/内存基准（钉单核实测**解码约
   45 ms ≪ 600 ms，内存高点约 43 MiB ≪ 128 MiB**，寻头/CRC 耗时拆分见下）。

仅依赖 Python 3.10+ 标准库（`struct / zlib / sqlite3 / random / hashlib /
resource / subprocess / unittest`），无需联网、无需加速卡、无第三方包。

---

## 1. 帧协议（唯一事实源：`metro/protocol.py`）

所有多字节整数大端：

| 偏移 | 长度 | 字段 | 说明 |
| --- | --- | --- | --- |
| 0 | 2 | 同步魔数 | 固定 `0xA5 0x5A`（`MAGIC`） |
| 2 | 1 | 版本号 | `1`=旧版录波，`2`=新版录波；审批票按出票版号快照 |
| 3 | 1 | 标志位 | 透传 |
| 4 | 2 | 站号 | u16 |
| 6 | 2 | 帧序号 | u16，站内滚动 |
| 8 | 4 | 载荷长度 | u32 大端，波形体字节数 |
| 12 | L | 波形载荷 | 变长真实 ADC 采样，内容任意，**允许含伪魔数** |
| 12+L | 4 | CRC32-IEEE | 覆盖「12 字节头 + L 字节载荷」，大端存放 |

定长头 `struct.Struct(">HBBHHI")` 恰好 12 字节，尾 CRC 恰好 4 字节。
协议策略上限 `MAX_PAYLOAD_LEN = 64 KiB`：**长度通过上限校验前，解包器绝不按
声明长度分配缓冲或等待海量字节**（`0xFFFFFFFF` 坏头直接判越界并重锁）。

波形体业务编码（`metro/waveform.py`，与帧协议正交）：
`u16 采样点数 N + float32 绝缘电阻(MΩ) + N × int16 大端电流采样(1 A/LSB)`，
审批台的峰值电流取采样绝对值最大值。

---

## 2. 快速开始

```bash
# 一键：三项红线总验收 + 26 个单元测试（约 1 秒）
./run_acceptance.sh

# 或分步
python3 acceptance.py                     # 三项红线，产出 runtime/ACCEPTANCE_REPORT.md
python3 -m unittest discover -s tests -v  # 单元测试
python3 -m metro.cli selftest             # 解包器内置自检
python3 -m metro.bench --frames 35000     # 性能/内存基准 -> runtime/bench_report.json

# 审批台一键剧本（建库、跑全部裁决场景、回读旧票）
python3 -m metro.approval.cli demo --db runtime/approval_demo.db

# 解包一个真实抓包文件
python3 -m metro.cli decode capture.bin --json
python3 -m metro.cli decode capture.bin --dump-payloads out_payloads/
```

验收产物：

- `runtime/ACCEPTANCE_REPORT.md` —— 三项红线完整报告（含每张对照表）；
- `runtime/acceptance_result.json` —— 44 项断言机器可读结果；
- `runtime/bench_report.json` —— 性能/内存/耗时拆分/三路径摘要；
- `runtime/acceptance_approval.db` —— 红线 2 使用的真实 SQLite 审批库（6 张票）。

---

## 3. 解包器设计

### 3.1 判定顺序（两条路线一致）

1. 在未消费字节中用 C 层 `bytes.find(MAGIC)` 直搜同步头；
2. 凑齐 12 字节定长头并解包；
3. **先核长头合法性**（版本 ∈ {1,2}）**与载荷长度上限**（≤ 64 KiB）；
4. 按声明长度等齐完整波形体 + 4 字节 CRC；
5. 单次（路线 A）或分片滚动（路线 B）计算 CRC32 并核验尾码；
6. 通过则产出 `Frame`（版本/标志/站号/序号/载荷/CRC/源偏移）并整帧越过；
   任何失败都记录 `ResyncEvent(reason, magic_offset, declared_length, step=1)`，
   **只删除失败魔数的首字节 `0xA5`（游标 = 失败魔数起点 + 1）后重新搜寻**，
   绝不按坏头声明长度整段跳过。

### 3.2 为什么载荷伪魔数不可能误切

合法帧一旦通过头校验，游标直接跳到 `魔数起点 + 12 + length + 4`，
载荷区间内的任何 `A5 5A` 都不会再被当作同步候选。伪魔数只在
「没有合法长度+CRC 背书」的坏候选扫描路径上才会被尝试，而每个候选仍要过
版本/长度/CRC 三关。验收主语料 1200 帧中 746 帧含共 1968 次伪魔数，
两路解包在 8 种喂法下均 1200/1200 逐字节命中标准答案。

### 3.3 两条落地路线（产物逐字节相同，已用 SHA256 对账）

| | 路线 A：`metro/decoder_fast.py` | 路线 B：`metro/decoder_pipeline.py` |
| --- | --- | --- |
| 形态 | 紧凑 `bytearray` 流式泵 + `decode_block()` 整块 `memoryview` 零拷贝批量 | 显式 `SEARCH→HEADER→BODY→CRC` 增量状态机 |
| CRC | 整帧一次 `zlib.crc32(头+体)` | 头初始化后随载荷分片 `crc32(chunk, acc)` 滚动（压测 72,076 次更新） |
| 坏帧处理 | 游标回退 1 字节重锁，`step_trace` 记录每次 `(失败偏移, 下一搜寻起点)` | 保留候选线字节缓冲，尾校验失败把 `candidate[1:]` 回卷缓冲头后单字节重搜 |
| 适用 | 正常流高吞吐（约 78 万帧/s、132 MiB/s） | 大载荷低拷贝峰值、边收边算 |
| 压测墙钟 | **44.6 ms**（寻头 12.25 ms / CRC 10.23 ms） | 69.6 ms（CRC 累计 8.11 ms） |

两条路线在红线 1 的全部矩阵（整块/单次 feed/逐字节/360 随机切口/13B 定长/
1024B 分片/480 个敏感定点切口/重叠续传/对抗坏帧）上输出完全一致；
红线 3 中 35000 帧三路径（A 整块、A 64KiB 流式、B 4KiB 流水线）
`SHA256` 摘要相同。

### 3.4 切包与重叠续传

- **任意下刀**：流式解码器只保留未消费紧凑缓冲；魔数跨块时保留尾 1 字节
  （`0xA5`）拼包；头/体/CRC 未齐则保留候选等待。验收对魔数内部、
  长度字段 4 个边界、头体/体 CRC 边界、CRC 内部共 **480 个敏感切口**
  各做两段切包并跑两条路线，0 失败；另有 360 个随机切口的单流矩阵。
- **断链重叠续传**（`metro/resumable.py`）：`OverlapSession.feed_at(offset, chunk)`
  按绝对偏移合并重读分片，重叠区逐字节校验一致后**只把新增连续后缀**喂给解码器，
  重叠字节绝不二次入流。验收用两种种子/最大重叠 128/256 字节、500+ 续传片段、
  累计去重 1.7 万~3.5 万重叠字节，两路线均 1200/1200 无重（站号+帧序键唯一）无漏。
  重叠区内容不一致会抛 `OverlapMismatchError`。

### 3.5 坏帧单字节重锁的对抗性证明

`acceptance.py` 构造了关键对抗用例 R2：一个 CRC 错误的候选头声明长度 256，
其声明跨度**内部嵌入一帧完全合法的 G1**，跨度之后再跟 G2。

- 本方案（+1 字节重搜）：解出 `[G0, G1(内嵌), G2]`；
- 对照危险策略 `naive.blind_trust_length_decode`（CRC 失败即按坏头长度整段跳）：
  只得到 `[G0, G2]`，**紧贴/内嵌的合法录波被错杀**。

另有 R1（CRC 坏帧紧贴合法帧，事件轨迹精确为 `(26→27)` 单步）、
R3（`length=0xFFFFFFFF` 越界头）、R4（非法版本 9 头）及逐字节/37B 切包变体。
性能语料中 525 个注入坏帧（350 CRC 坏 + 175 长度越界）及其正文伪魔数候选
共产生 1599 次重同步轨迹，`step_trace` 全部满足 `next == pos + 1`。

### 3.6 旧魔数盲切事故复现（`metro/naive.py`）

固定种子构造 2000 帧、其中恰好 1000 帧（50%）正文被注入伪魔数、
填充字节保证无自然魔数。忠实实现旧机 `stream.split(MAGIC)` + 魔数后 10 字节头
解析的结果：

| 指标 | 旧盲切前置机 | 本方案 |
| --- | --- | --- |
| 含伪魔数的合法帧 | 1000（约 50% 被撕） | 1000 全部免疫 |
| 流内魔数总数 / 切分段数 | 4421 / 4422 | 仅帧首魔数被采信 |
| 完整还原帧 | **1000**（恰好只剩无伪魔数的一半） | **2000** |
| 撕裂/拒收碎片段 | 3421 | 0 误切 |

---

## 4. 牵引送电审批台（`metro/approval/`）

### 4.1 本地库表（SQLite，`db.py`）

- `recordings`：上游录波解码摘要（`feeder_id, version, station, seq,
  peak_current_a, insulation_mohm, sample_count, payload_sha256, received_at`）；
- `areas`：片区 `quota_total_kw / quota_used_kw`；
- `feeder_area`：馈线→片区归属；
- `ground_locks`：馈线检修挂牌接地锁（单馈线一把锁 + 锁具编号）；
- `tickets`：操作票快照（票号主键、所据 `recording_id` 与 **version 版号**、
  出票时刻峰值/绝缘/锁态/片区配额/裁决/理由/时间）。

`tickets` 上建有 `tickets_no_update` / `tickets_no_delete` 两个触发器，
任何 `UPDATE/DELETE` 都被 `RAISE(ABORT)` 拒绝（验收 S9 直接用 SQL 篡改验证，
均抛 `sqlite3.IntegrityError`，回读原样）。

### 4.2 裁决优先级（`service.evaluate`）

```
1. 上游最新/指定录波 peak ≥ 1500 A        或 insulation < 1.0 MΩ
       -> FAULT_LOCK   故障闭锁（短路尖峰 / 绝缘骤降）
2. 该馈线检修接地锁已闭合                   -> GROUND_LOCKED 检修接地闭锁
3. 所属片区 quota_used ≥ quota_total       -> QUOTA_DEFER    配额暂缓
4. 其余                                     -> APPROVED      准许送电
```

阈值为保守整定常量（`service.PEAK_FAULT_A / INSULATION_MIN_MOHM`），可按现场
整定单覆盖；无录波安全侧返回 `NO_RECORD`。各馈线在自己的锁/配额上下文独立裁决。

### 4.3 红线 2 剧本（`acceptance.py` 中 S0–S10 全部断言）

以单一馈线 **F01（甲片区 AREA_A）** 为核查对象、**F02（乙片区 AREA_B）** 为对照：

| 场景 | 操作 | F01 裁决 |
| --- | --- | --- |
| S0 | 仅写入正常**旧版 v1** 录波（772 A / 28.5 MΩ） | `APPROVED`，签 `T-AC-0001` 固化 v1 |
| S1 | 上游写入**新版 v2 短路尖峰**（还原约 6330 A） | 即刻翻转为 `FAULT_LOCK`，签 `T-AC-0002` |
| S2 | 新版绝缘骤降（811 A / 0.42 MΩ） | `FAULT_LOCK`（绝缘条款独立命中） |
| S3 | 按号回读 `T-AC-0001`；并显式回读旧版录波复核 | 旧票永远 v1/`APPROVED`；旧版复核仍 `APPROVED`，最新 v2 故障不污染旧票 |
| S4 | 录波钉在正常旧版，**仅合上 F01 接地锁** `G-F01-AC-01` | `GROUND_LOCKED`，签 `T-AC-0004` |
| S5 | 同期检查隔壁 F02（无锁、2600/12000 kW） | `APPROVED`，签 `T-AC-0005` |
| S6 | 分锁后**仅耗空 AREA_A 配额** 12000/12000（旧版正常录波） | `QUOTA_DEFER`，签 `T-AC-0006` |
| S7 | F02 在 F01 连环闭锁期间二次核查 | 仍 `APPROVED`（不株连） |
| S8 | 最新绝缘故障 + 合锁 + 配额耗尽三重叠加 | `FAULT_LOCK`（优先级正确） |
| S9 | 直接 SQL `UPDATE/DELETE tickets` | 触发器双双拒绝，6 张票快照不变 |
| S10 | 解锁并恢复配额，对旧版录波复核 | 恢复 `APPROVED`（状态可随现场恢复翻转） |

端到端链路是真实的：场景指标先经 `waveform.build_waveform_payload` 编码成协议帧
→ `FastFrameDecoder` 解包 → `summarize_payload` 还原峰值/绝缘 → 写入 SQLite →
裁决/出票，而非直接灌指标。

审批台 CLI 另提供 `init / ingest / lock / quota / eval / issue / ticket /
tickets / demo` 子命令；`eval` 在非准许时退出码为 2，便于脚本编排。

---

## 5. 红线 3 性能与资源（`metro/bench.py`，独立子进程测量）

语料 `build_bench_corpus(35000)`：35000 合法帧（载荷 96–224 B，
每帧覆写注入 2–5 个密集伪魔数，全语料 119,315 次伪魔数）+ 350 个 CRC 坏帧 +
175 个长度越界坏头，线上流 5.909 MiB；进程尝试 `sched_setaffinity` 钉核 0。

当前机器终验实测（Python 3.11.2，显式 `sched_setaffinity` 钉到 cpu0，
亲和集 8→1 核）：

| 路径 | 帧数 | 解码墙钟 | 寻头同步 | CRC 计算 | 吞吐 |
| --- | --- | --- | --- | --- | --- |
| A 整块零拷贝 | 35000 | **44.6 ms**（红线 600 ms，余量 ~13×） | 12.25 ms（52.8%） | 10.23 ms（47.2%） | 784,724 帧/s / ~132 MiB/s |
| A 64 KiB 流式 | 35000 | 53.2 ms | 9.00 ms | 14.23 ms | — |
| B 4 KiB 增量流水线 | 35000 | 69.6 ms | 状态机/搜头并入泵 | CRC 累计 8.11 ms（72,076 次分片更新） | — |

- 内存高点 `ru_maxrss = 43,992 KB ≈ 42.96 MiB`（红线 128 MiB）；
  基准中语料规格、帧列表等大对象在用完后立即释放，批量路径载荷为
  `memoryview` 零拷贝视图；
- 三路径产物 SHA256 完全一致；1599 次重同步轨迹全部 +1 字节；
- 机器更慢时按比例放大仍有充足余量；`runtime/bench_report.json` 保存完整数字。

> 耗时拆分口径：路线 A 用 `time.perf_counter_ns()` 分别累计
> `bytes.find`+解包+头判定（寻头同步）与 `zlib.crc32`（校验计算）；
> 总墙钟仅包裹 `decode_block` 解码区间，不含语料构造与进程启动。

---

## 6. 代码结构

```
acceptance.py                 # 三项红线总验收（44 项断言 + Markdown/JSON 报告）
run_acceptance.sh             # 验收 + 单测一键脚本
requirements.txt              # 仅标准库说明
metro/
  protocol.py                 # 协议常量/Struct/Frame/ResyncEvent/CRC/组帧
  waveform.py                 # 波形体摘要：峰值电流 + 绝缘阻值编解码
  corpus.py                   # 固定种子语料：正常/伪魔数/CRC坏/长度越界/坏版本 + 切包/重叠喂法
  decoder_fast.py             # 路线A：FastFrameDecoder 流式紧凑缓冲 + decode_block 零拷贝批量 + 耗时拆分/步进轨迹
  decoder_pipeline.py         # 路线B：增量 CRC 四态流水线 + 失败候选回卷单字节重搜
  resumable.py                # 断链重叠续传 OverlapSession（绝对偏移幂等合并）
  naive.py                    # 旧魔数盲切模型/事故量化 + 盲信长度跳段危险对照
  bench.py                    # 35k 性能/内存基准与 JSON 报告
  cli.py                      # 解包器 CLI：selftest/decode/bench/acceptance
  approval/
    db.py                     # SQLite schema/仓储 + 旧票不可变触发器
    service.py                # 四级裁决优先级 + 出票快照
    seed.py                   # 标准场景拓扑 + 帧→解包→摘要→入库端到端辅助
    cli.py                    # 审批台 CLI
tests/
  test_unpacker.py            # 20 个解包/重同步/重叠/事故/waveform 用例
  test_approval.py            # 10 个审批裁决/只读票用例
runtime/                     # 验收报告、JSON、基准报告、演示库（生成物）
```

## 7. 作为库使用

```python
from metro.decoder_fast import FastFrameDecoder, decode_block
from metro.decoder_pipeline import IncrementalCrcDecoder
from metro.resumable import OverlapSession

# 整块直解（参考基准，载荷为零拷贝 memoryview）
result = decode_block(capture_bytes)
for frame in result.frames:
    print(frame.station, frame.seq, frame.version, len(frame.payload), f"{frame.crc:08X}")
for ev in result.events:
    print(ev.reason, ev.magic_offset, ev.step)   # step 恒为 1

# 串口流式
dec = FastFrameDecoder(timing=True)
for chunk in serial.read_available():
    frames = dec.feed(chunk)
...
dec.flush()

# 断链重叠续传
session = OverlapSession(FastFrameDecoder())
frames = session.feed_at(offset, retransmitted_chunk)
```

审批台：

```python
from metro.approval.db import ApprovalDB
from metro.approval.service import evaluate, issue_ticket

db = ApprovalDB("runtime/approval.db")
ruling = evaluate(db, "F01")          # 默认取最新录波 + 当前锁态/配额
ticket = issue_ticket(db, "OP-20261211-001", "F01")  # 快照出票，之后不可改
old = db.get_ticket("OP-20261211-001")               # 按号回读永远是出票时结果
```

## 8. 边界与取舍

- 协议魔数/字段宽度/CRC 覆盖范围在本仓库中明确定义并由验收固定；若现场终端
  协议另有规格，只需改 `metro/protocol.py` 的常量与 `HEADER_STRUCT`，
  两条解码器与验收矩阵复用不变。
- CRC 为 IEEE 32（与 `zlib.crc32` 同），覆盖头+载荷；不使用任何外部加速库。
- 纯字节流无法仅凭内容判定「重叠重读」与「真实重复」，因此重叠去重由带绝对
  偏移的 `OverlapSession` 承担；`feed()` 面向的是读指针不回退的干净连续字节管。
- 坏候选在极端情况下（伪魔数恰好拼出合法版本/长度且 CRC 2^-32 巧合通过）
  仍可能误收，这是所有魔数成帧协议的固有概率；64KiB 长度上限 + CRC +
  业务帧序号/摘要对账构成多层防线，验收语料未出现该巧合。
