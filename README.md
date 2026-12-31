# s3-cross-cluster-reconciler

[![CI](https://github.com/Wind-ljh/s3-cross-cluster-reconciler/actions/workflows/ci.yml/badge.svg)](https://github.com/Wind-ljh/s3-cross-cluster-reconciler/actions/workflows/ci.yml)
[![Python 3.9+](https://img.shields.io/badge/python-3.9%2B-blue.svg)](https://www.python.org/downloads/)
[![License: MIT](https://img.shields.io/badge/License-MIT-green.svg)](LICENSE)
[![Read-Only Safe](https://img.shields.io/badge/mode-read--only%20safe-brightgreen.svg)](#安全与合规声明)

**异构 S3 对象存储跨集群只读终态对账工具（如 MinIO → Ceph RGW）** — 采用**单线程事件协调器 + 独立非对称双线程池 + 有界在途窗口背压（Bounded In-Flight Window）**，解决 TB 级对象迁移后“伪非对称并发、队头阻塞（HOL）、长尾倾斜、内存失控与中断重跑”五大工程痛点。

核心主脚本 `diff_sync_data.py` 仅依赖 `boto3`，支持 Python 3.9+，全程只读（仅调用 `HeadBucket` 与 `ListObjectsV2`），零写入、零删除风险。

---

## 核心特性（Highlights）

- **目录级前缀剪枝（Prefix Pruning）**：默认仅扫描源端一级目录，自动跳过目标端独有的新增增量分区（可用 `--include-new-only` 显式关闭）。
- **二级小时级分片（Sub-Prefix Sharding）**：利用 `Delimiter="/"` 将大目录打散为小时级子任务，消除单日大目录导致的严重长尾倾斜；同时修复了混合层级（子目录 + 直属文件并存）时的直属对象漏扫边界问题。
- **真非对称解耦并发 + 有界窗口背压（Decoupled Dual-Pool + Backpressure）**：源端与目标端使用完全解耦的两个独立线程池（如源 `4` / 目标 `8`），通过 `--window-size` 显式约束最大在途任务数，避免快端无限超前导致 `new_index` 内存堆积。
- **带任务身份指纹的 JSONL 断点续跑（Fingerprint-Guarded Checkpointing）**：每完成一个子任务立刻 flush 追加至 `checkpoint_<bucket>.jsonl`；断点文件内置 `run_id` 与配置指纹 `config_fingerprint`（覆盖桶名、源/目标 Endpoint、分片粒度、`--include-mismatch` 与截止时间水位线），`--resume` 时自动阻断跨桶、跨集群、改分片或跨迁移批次的脏断点误复用。
- **截止时间水位线与一致性边界保护（Cutoff Watermark `--before`）**：支持传入带时区的 ISO-8601 时间戳（如 `--before 2026-12-31T00:00:00Z`），统一忽略双端晚于迁移冻结时刻的新增写入对象，消除扫描窗口期内增量上传造成的假阳性缺失报警。
- **运行时并发与背压可观测性（Runtime Telemetry）**：实时打印当前活跃并发与窗口占用，汇总输出**源/目标端实际峰值并发**、**在途窗口峰值**、**快端提前缓存峰值**与**背压限流触发次数**。
- **开源脱敏配置**：零硬编码内网域名、IP 或明文密钥，全部连接参数统一通过 CLI 参数或环境变量注入。

---

## 脱敏生产实战成绩单（Production Benchmark）

以下数据来自一次真实生产级异构对象存储迁移（旧 MinIO → 新 Ceph RGW）的**脱敏终态对账记录**：

| 指标维度 | 实战结果 |
| --- | --- |
| 对账数据规模 | **315 万+** 对象 / **28.18 TB** 全量只读盘点 |
| 前缀剪枝收益 | 自动跳过目标端独有 **52** 个增量分区，减少 **~29%** 无效扫描 |
| 子任务分片粒度 | **128** 个一级目录 → **3,305** 个小时级子任务 |
| 单日热点目录处理 | 消除单日 **1.2 万+** 文件大目录引发的长尾倾斜 |
| 运行稳定性 | **零失败**完成全量盘点，输出全量缺失明细 CSV 与一级目录聚合 CSV |
| 权限与安全模型 | 纯只读黑盒对账（`HeadBucket` + `ListObjectsV2`），零业务副作用 |

> 注：仓库内所有示例域名、桶名与密钥均为占位符，未包含任何真实生产域名、内网 IP 或凭据。

---

## 架构演进（Architecture Evolution: v1 → v4）

| 版本 | 核心方案 | 解决的问题 | 暴露的新瓶颈 / 复盘发现 |
| --- | --- | --- | --- |
| **v1** | 单线程串行基线 | 验证只读黑盒 `Key + Size` 口径与 `path-style` s3v4 鉴权 | 315 万+ 文件串行翻页耗时不可控 |
| **v2** | 一级目录 12 线程并发 + 前缀剪枝 | 跳过目标端独有 52 个增量分区（减少 ~29% 无效扫描） | 12 并发压垮源端 MinIO 深目录 I/O 导致 `Read timeout`；单日 1.2 万+ 文件大目录引发长尾倾斜 |
| **v3** | 二级小时分片 + JSONL 断点续跑 | 将 128 个一级目录拆为 3,305 个小时级子任务，零失败完成 28.18 TB 盘点 | 代码复盘发现 `old_pool(4)` 线程内部同步调用 `new_fut.result()`，导致 `new_pool(8)` 实际并发被卡死在 4 路并产生队头阻塞 |
| **v4（当前）** | **解耦双线程池 + 有界窗口背压** | 单线程事件协调器异步汇合，释放真 4/8 并发、消除 HOL 阻塞、锁死内存峰值、补齐并发观测与混合目录直属文件比对 | — |

### v3 耦合版 vs v4 解耦背压版对比

| 维度 | v3：耦合式双池（伪 4/8 并发） | v4：解耦协调器 + 有界窗口背压（真 4/8 并发） |
| --- | --- | --- |
| **任务提交方式** | `old_pool(4)` 内部提交 `new_pool` 并立刻 `result()` 阻塞等待 | 主线程协调器独立向 `old_pool(4)` 与 `new_pool(8)` 派发，完成后经 `event_q` 异步回传汇合 |
| **实际目标端并发上限** | `min(4, 8) = 4`（另外 4 线程永久闲置） | **真实打满 8 路并发**（与源端完全解耦） |
| **队头阻塞（HOL）** | 目标端单次抖动直接卡死稀缺的源端工作线程 | 两端互不阻塞，慢请求仅占用 1 个在途窗口槽位 |
| **内存与背压控制** | 靠 4 个线程槽位被动限制 | 通过 `--window-size`（默认 `max(old, new) * 3 = 24`）显式控制最大在途任务数；双端齐活立刻 `pop` 释放内存 |
| **优雅退出** | 等待当前 `as_completed` 结束 | `stop_event` 在分页循环中秒级中断，并主动取消未启动的 `Future` |

---

## 系统架构与调度流图

```mermaid
flowchart TD
    subgraph P1["Phase 1: 预检、前缀剪枝与分片"]
        A["HeadBucket 双端连通性预检"] --> B["ListObjectsV2 (Delimiter='/') 获取一级目录"]
        B --> C{"是否启用 --include-new-only"}
        C -- "否（默认剪枝）" --> D["仅保留源端一级目录并应用 --exclude"]
        C -- "是" --> E["取双端一级目录并集并应用 --exclude"]
        D --> F["expand_to_subtasks 展开二级小时级子任务"]
        E --> F
        F --> G["保留混合目录直属对象 (direct_level_objs)"]
        F --> H["加载 --resume 断点过滤已完成子任务"]
    end

    subgraph P2["Phase 2: 解耦双池 + 有界滑动窗口背压调度"]
        H --> I["主线程事件协调器 (admit_tasks)"]
        I -- "len(inflight) < window_size" --> J["old_pool (源端 N 线程, 如 4)"]
        I -- "len(inflight) < window_size" --> K["new_pool (目标端 M 线程, 如 8)"]
        I -. "达窗口上限触发背压" .-> BP["backpressure_hits += 1"]
        J --> L["threading.local() HTTP 连接池复用"]
        K --> M["threading.local() HTTP 连接池复用"]
        L --> Q["event_q (queue.Queue 异步回传)"]
        M --> Q
        Q --> R{"双端是否齐活 (is_finished)"}
        R -- "否（记录提前缓存峰值）" --> I
        R -- "是（立刻 pop 释放内存）" --> S["compute_diff (Key + Size 纯 CPU 差集比对)"]
        S --> T["追加写入 checkpoint.jsonl 并实时 flush"]
        T --> I
    end

    subgraph P3["Phase 3: 混合目录补齐与全量报告聚合"]
        T --> U["合并根目录零散对象 + 混合目录直属对象 + 断点全集"]
        U --> V["导出 missing_*.csv (缺失/不一致明细)"]
        U --> W["导出 summary_*.csv (一级目录聚合报表)"]
        U --> X["打印峰值并发、窗口占用与背压观测摘要"]
    end
```

---

## 关键设计决策（Design Deep Dive）

### 1. 真非对称解耦并发（Breaking the `min(old, new)` Cap）
异构集群的 I/O 承受能力往往极不对称（例如老 MinIO 深目录抗压弱、只适合 4 并发；新 Ceph RGW 元数据吞吐强、可以跑 8 并发）。v3 中源端线程同步等待目标端 `Future.result()`，导致高并发池一半线程空转且慢端抖动直接引发队头阻塞（HOL）。v4 将两端完全拆离为独立 `ThreadPoolExecutor`，由主线程协调器通过 `queue.Queue` 单线程汇合：
- 无锁状态机：所有 `inflight` 字典与窗口计数仅在主线程读写，零锁竞争、无死锁风险；
- 故障快释放：若任一端失败，立刻把另一端已完成的对象引用置 `None`，避免无效内存驻留；
- 可验证性：离线单测使用 `threading.Barrier(6)` 栅栏证明 `old_workers=2` 全部挂起时，`new_pool(6)` 仍可同时进入 6 路并发。

### 2. 有界在途窗口背压（Bounded In-Flight Window）
完全解耦的常见副作用是快端（Ceph）无限制领跑，在内存中堆积海量 `new_index` 字典最终触发 OOM。v4 引入滑动窗口上限 `--window-size`（默认自动取 `max(workers, new_workers) * 3`，例如 `4/8` 时为 `24`）：
- 当 `len(inflight) >= window_size` 时暂停向双池派发新任务并递增 `backpressure_hits`；
- 每完成一对子任务立刻 `inflight.pop()` 释放原始列表与索引引用，再调用 `admit_tasks()` 补齐空位；
- 运行时同步记录 `peak_inflight`、`peak_new_ahead`（目标端提前完成待配对峰值）与 `peak_old_ahead`，让内存边界可观测、可调优。

### 3. 只读黑盒 `Key + Size` 口径与连接池复用
- **规避跨集群 ETag 假阳性**：MinIO 与 Ceph RGW 对 Multipart 上传对象的 ETag 计算分片策略可能不同，因此终态一致性主口径采用 `Key + Size`（ETag 仅作为附加信息写入 CSV 供人工复核）。
- **线程安全连接复用**：`boto3` client 本身非线程安全。工具通过 `_thread_local = threading.local()` 为每个工作线程维护独立客户端实例，既保证线程安全又复用底层 urllib3 HTTP 连接池。
- **s3v4 + path-style + 代理绕过**：默认启用 `signature_version="s3v4"` 与 `addressing_style="path"` 适配私有化对象存储，并提供 `--no-proxy` / `S3_NO_PROXY` 避免内网请求误走本机代理。

### 4. 混合目录边界修复与伪目录过滤
当某一级目录（如 `2026-01-01/`）**同时**包含小时级子目录（`2026-01-01/00/`）和直属对象（`2026-01-01/manifest.json`）时，仅调度子目录会导致直属文件静默漏扫。v4 在 `expand_to_subtasks` 中保留 `direct_level_objs`，在汇总阶段补拉目标端对应层级直属对象并统一纳入差集比对；同时通过 `IGNORE_DIR_MARKERS = True` 自动过滤以 `/` 结尾且大小为 `0` 的 S3 伪目录标记。

### 5. 任务身份指纹校验（Checkpoint Identity & Run ID）
仅凭 `task_prefix` 判断子任务已完成存在工程隐患：如果运维人员修改了 `--bucket`、源/目标 Endpoint、分片规则（`--no-sub-split`）、迁移数据批次或 `--before` 水位线后直接加 `--resume`，不仅会漏扫新配置，切换分片粒度时还会因父子前缀混用导致汇总**重复计数（Double Counting）**。为此断点文件采用双层校验：
- 首行写入 `record_type="meta"` 元数据头，并在每条 `record_type="task"` 记录中携带 `run_id`、`config_fingerprint`、`bucket`、`source`、`target`；
- `--resume` 启动时严格比对当前配置指纹及显式 `--run-id`（用于区分多次割接批次），任何不匹配立即报错退出（若仅切换等价 VIP/域名，可显式传入 `--force-resume` 放行）；
- 最终汇总仅聚合当前活跃 `all_tasks` 范围内的子任务，确保续跑时新增 `--exclude` 也能生效。

---

## 分布式一致性语义与终态验收规范（Consistency Semantics & Acceptance Protocol）

在分布式对象存储中，`ListObjectsV2` **不提供跨分页或跨集群的时间点快照隔离（Point-in-Time Snapshot Isolation）**。例如 `10:00` 扫描源端前缀、`10:05` 业务向源端写入新对象、`10:06` 扫描目标端对应前缀，双端看到的数据并非严格同一时刻的快照。

为保证终态对账结论的工程可靠性，需结合**时间水位线**与**标准割接验收流程**：

1. **只追加工作负载（Append-Only，如日志、归档、数仓分区）**：
   - 可通过 `--before <ISO-8601>`（如 `--before 2026-12-31T00:00:00Z`）锚定迁移截止水位线，工具会自动忽略双端 `LastModified` 晚于该时刻的新增对象，无需停写即可排除增量上传引起的时间窗口假阳性。
2. **存在原地覆盖或删除的工作负载（In-Place Overwrite / Delete）**：
   - 由于覆盖写会推进旧 Key 的 `LastModified`，单靠客户端 `LastModified` 过滤无法还原历史版本快照。正式终态验收应遵循以下 **5 步验收 SOP**：
     1. **冻结或切流**：在割接窗口暂停源端写入（或将新流量切至目标集群），记录冻结时间戳；
     2. **排空同步队列**：等待迁移工具（如 `rclone` / 异步复制链路）消费完在途队列；
     3. **首轮全量对账**：指定 `--run-id <批次号>`（必要时配合 `--before`）执行全量对账；
     4. **失败分片清零**：若个别子任务因网络抖动失败，使用 `--resume` 增量补扫直至失败数为 `0`；
     5. **差异集二次复核**：对 `missing_*.csv` 中检出的少量差异项做针对性二次校验或补传后复扫，彻底排除传输在途延迟带来的瞬态差异。

---

## 快速开始（Quick Start）

### 环境要求
- Python `>= 3.9`
- 唯一运行时依赖：`boto3 >= 1.28.0`

### 方式一：使用 `uv`（推荐，免手动管理虚拟环境）

```bash
git clone https://github.com/Wind-ljh/s3-cross-cluster-reconciler.git
cd s3-cross-cluster-reconciler

# 同步独立环境（含 pytest）
uv sync --extra dev

# 或直接零安装运行主脚本
uv run --with boto3 python -u diff_sync_data.py --help
```

### 方式二：使用 `pip`

```bash
python -m venv .venv
# Linux / macOS: source .venv/bin/activate
# Windows PowerShell: .venv\Scripts\Activate.ps1
pip install -e ".[dev]"
s3-reconcile --help
```

### 配置环境变量并运行

#### PowerShell（Windows）

```powershell
$env:S3_BUCKET         = "your-bucket"
$env:OLD_S3_ENDPOINT   = "http://source-s3.example.com:9000"
$env:OLD_S3_ACCESS_KEY = "<old_ak>"
$env:OLD_S3_SECRET_KEY = "<old_sk>"
$env:NEW_S3_ENDPOINT   = "http://target-s3.example.com:80"
$env:NEW_S3_ACCESS_KEY = "<new_ak>"
$env:NEW_S3_SECRET_KEY = "<new_sk>"
$env:S3_NO_PROXY       = "source-s3.example.com,target-s3.example.com"

uv run --with boto3 python -u diff_sync_data.py `
  --workers 4 --new-workers 8 --window-size 24 --include-mismatch
```

#### Bash（Linux / macOS）

```bash
cp .env.example .env
# 编辑 .env 填入脱敏/测试集群信息后加载
set -a && source .env && set +a

python -u diff_sync_data.py \
  --workers 4 --new-workers 8 --window-size 24 --include-mismatch
```

### 常用运行场景

```bash
# 1. 中断或部分子任务失败后断点续扫（自动校验配置指纹与 run_id）
python -u diff_sync_data.py --workers 4 --new-workers 8 --resume

# 2. 锚定迁移截止水位线并绑定割接批次号（忽略晚于该时刻的新增写入）
python -u diff_sync_data.py --before 2026-12-31T00:00:00Z --run-id cutover-20261231-v1

# 3. 排除临时目录
python -u diff_sync_data.py --exclude staging,tmp

# 4. 退回一级目录粒度（关闭二级子目录拆分）
python -u diff_sync_data.py --no-sub-split

# 5. 连同目标端独有一级目录一并统计
python -u diff_sync_data.py --include-new-only
```

---

## 运行时可观测性与产物说明

### 终端日志示例（格式示意）

运行过程中逐子任务打印实时并发与窗口状态：

```text
[  12/3305] 2026-01-01/11/   | 老:1,024 新:1,022 缺:    2 (  14.20 MB) | 并发:4/8 窗:24/24 | 已用 0m18s 预计剩余 82m15s
```

任务结束或中断后输出完整汇总与背压观测面板：

```text
============================================================================
对账汇总完成 | 桶: your-bucket | 子任务完成: 3305/3305
============================================================================
源集群(Old)      : 3,150,000 个文件 | 28.18 TB
目标集群(对应目录) : ...
----------------------------------------------------------------------------
未迁移总计       : ... 个文件 | ... (... GB)
  其中 staging/  : ... 个文件 | ...
  剔除 staging/  : ... 个文件 | ...
----------------------------------------------------------------------------
并发与背压观测   : 源端峰值并发 4/4 | 目标端峰值并发 8/8
在途窗口状态     : 峰值占用 24/24 | 目标端提前缓存峰值 16 | 源端提前缓存峰值 0 | 背压限流触发 3281 次
----------------------------------------------------------------------------
断点进度文件     : .../checkpoint_your-bucket.jsonl
缺失明细 CSV     : .../missing_your-bucket_YYYYMMDD_HHMMSS.csv
目录聚合 CSV     : .../summary_your-bucket_YYYYMMDD_HHMMSS.csv
============================================================================
```

> 以上数字结构仅展示日志格式与观测字段语义；仓库内置的 `pytest` 离线单测会在每次 CI 中自动断言 `peak_active_new > old_workers`、`peak_inflight <= window_size` 与 `backpressure_hits > 0`。

### 输出文件说明

| 文件 | 默认命名 | 字段 / 用途 |
| --- | --- | --- |
| 断点进度（JSONL） | `checkpoint_<bucket>.jsonl` | 首行为 `record_type="meta"`（含 `run_id`、`config_fingerprint`、桶/端点/水位线配置），后续每行为已完成子任务记录，支持身份校验、`--resume` 增量续扫与坏行跳过 |
| 缺失明细（CSV） | `missing_<bucket>_<ts>.csv` | `key, size_bytes, size_human, last_modified, etag, diff_type`（`missing` 或 `size_mismatch(new=...)`） |
| 目录聚合（CSV） | `summary_<bucket>_<ts>.csv` | `prefix, status, old_files, old_size_bytes, old_size_gb, new_files, new_size_bytes, new_size_gb, missing_files, missing_size_bytes, missing_size_gb, missing_size_human, mismatch_files, mismatch_size_bytes` |

---

## CLI 参数与环境变量参考

命令行参数优先级高于环境变量。

### 端点与认证

| CLI 参数 | 环境变量 | 默认值 | 必填 | 说明 |
| --- | --- | --- | --- | --- |
| `--bucket` | `S3_BUCKET` | `""` | 是 | 目标桶名 |
| `--old-endpoint` | `OLD_S3_ENDPOINT` | `""` | 是 | 源端 Endpoint URL |
| `--old-ak` | `OLD_S3_ACCESS_KEY` | `""` | 是 | 源端 Access Key |
| `--old-sk` | `OLD_S3_SECRET_KEY` | `""` | 是 | 源端 Secret Key |
| `--old-region` | `OLD_S3_REGION` | `us-east-1` | 否 | 源端 Region |
| `--new-endpoint` | `NEW_S3_ENDPOINT` | `""` | 是 | 目标端 Endpoint URL |
| `--new-ak` | `NEW_S3_ACCESS_KEY` | `""` | 是 | 目标端 Access Key |
| `--new-sk` | `NEW_S3_SECRET_KEY` | `""` | 是 | 目标端 Secret Key |
| `--new-region` | `NEW_S3_REGION` | `us-east-1` | 否 | 目标端 Region |
| `--no-proxy` | `S3_NO_PROXY` | `""` | 否 | 跳过本机代理的域名/IP（英文逗号分隔） |

### 并发、分片与背压调优

| CLI 参数 | 默认值 | 说明 |
| --- | --- | --- |
| `--workers` | `4` | 源端（老集群）并发线程数 |
| `--new-workers` | `8` | 目标端（新集群）并发线程数 |
| `--window-size` | `0`（自动） | 有界在途窗口上限；`0` 表示自动设为 `max(workers, new_workers) * 3` |
| `--old-page-size` | `800` | 源端 `ListObjectsV2` 单页条数 |
| `--new-page-size` | `1000` | 目标端 `ListObjectsV2` 单页条数 |
| `--no-sub-split` | `False` | 关闭二级子目录拆分，退回一级目录调度 |

### 过滤、一致性水位线、断点与输出

| CLI 参数 | 环境变量 | 默认值 | 说明 |
| --- | --- | --- | --- |
| `--exclude` | — | `""` | 排除的一级目录，英文逗号分隔，如 `staging,tmp` |
| `--before` | `S3_CUTOFF_BEFORE` | `""` | 迁移截止时间水位线（带时区 ISO-8601，如 `2026-12-31T00:00:00Z`），忽略双端晚于该时刻写入的对象 |
| `--include-mismatch` | — | `False` | 将同名但大小不一致的文件一并写入明细 CSV |
| `--include-new-only` | — | `False` | 一并扫描目标端独有的一级目录 |
| `--resume` | — | `False` | 开启断点续跑，校验配置指纹并跳过已完成子任务 |
| `--run-id` | `S3_RUN_ID` | 自动生成 | 对账批次/迁移版本标识；`--resume` 时若显式指定则强制校验批次一致性 |
| `--force-resume` | — | `False` | 强制复用旧断点文件（跳过桶/端点/分片粒度/时间水位线/`run-id` 一致性校验） |
| `--checkpoint` | — | `checkpoint_<bucket>.jsonl` | 自定义断点 JSONL 路径 |
| `--output` | — | `missing_<bucket>_<ts>.csv` | 自定义缺失明细 CSV 路径 |
| `--summary-output` | — | `summary_<bucket>_<ts>.csv` | 自定义一级目录聚合 CSV 路径 |

---

## 本地离线验证（Testing）

无需连接任何真实 MinIO/Ceph 集群，运行自带的并发与边界测试套件：

```bash
uv run pytest -v
```

核心验证用例覆盖（详见 [tests/test_reconciler.py](tests/test_reconciler.py)）：
1. **真非对称并发突破源端上限**：使用 `threading.Barrier(6)` 断言当 `old_workers=2` 全部阻塞未返回时，`new_pool(6)` 仍可同时进入 6 路并发（v3 耦合架构在此测试下必然死锁超时）。
2. **有界窗口背压生效**：快目标端 + 慢源端场景下断言 `peak_inflight <= window_size`、`backpressure_hits > 0`、`peak_new_ahead > 0`。
3. **差集与大小不一致统计口径**：验证 `include_mismatch` 开关及字节累加准确性。
4. **混合目录直属文件防漏扫**：验证同层级同时存在子目录、直属文件及 0 字节伪目录标记时的精准处理。
5. **断点续跑与坏行容错**：验证截断 JSON 行跳过、非 `ok` 状态重跑与仅增量扫描剩余任务。
6. **断点任务身份指纹与批次防串扰**：验证桶名、Endpoint、分片粒度、截止水位线或 `--run-id` 变更时自动拒绝脏断点，以及 `--force-resume` 显式放行。
7. **截止时间水位线（`--before`）与时区校验**：验证无时区时间戳拦截，以及扫描窗口期内新上传对象被精准过滤、不触发假阳性缺失报警。
8. **单端故障隔离与端到端 CLI**：验证单子任务失败不拖垮全局，并端到端校验 `missing.csv`、`summary.csv`、`staging/` 拆分与观测输出。

GitHub Actions CI 在 Python `3.11` / `3.12` / `3.13` 矩阵上自动执行语法检查与上述离线测试（源码通过 `from __future__ import annotations` 保持 Python 3.9+ 兼容）。

---

## 安全与合规声明

- **最小权限原则**：工具仅调用 `s3:ListBucket`（`HeadBucket` / `ListObjectsV2`），绝不发起 `PutObject` / `DeleteObject` / `CopyObject` 等写操作，建议绑定只读 AK/SK 使用。
- **凭据防泄漏**：`.gitignore` 默认忽略 `.env`、`checkpoint_*.jsonl`、`missing_*.csv`、`summary_*.csv`，防止运行时敏感清单误提交。

---

## License

[MIT License](LICENSE) © 2026 Wind-ljh
