#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
Heterogeneous S3-Compatible Object Storage Reconciler (Read-Only)
异构 S3 对象存储跨集群只读终态对账工具（如 MinIO -> Ceph RGW）

核心特性：
1. 目录级前缀剪枝：默认仅扫描源端一级目录，跳过目标端独有增量分区
2. 二级子目录分片：利用 Delimiter='/' 将大目录打散为小时级子任务，消除长尾倾斜
3. 真非对称解耦并发 + 有界窗口背压：
   - 源端与目标端使用两个完全解耦的独立线程池（如源 4 / 目标 8）
   - 主线程事件协调器通过有界在途窗口（--window-size）控制最大超前缓存量，防 OOM
4. 带任务身份指纹的 JSONL 断点续跑：记录 run_id 与配置指纹（桶/端点/分片粒度/时间水位线），防止跨批次或改参误复用旧断点
5. 截止时间水位线（--before）与运行时可观测性：支持按 LastModified 锚定对账时间窗口，并输出实际峰值并发、窗口占用峰值与背压触发次数
"""

from __future__ import annotations

import argparse
import csv
import hashlib
import json
import os
import queue
import sys
import threading
import time
from collections import defaultdict
from concurrent.futures import Future, ThreadPoolExecutor
from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import Any

import boto3
from botocore.config import Config
from botocore.exceptions import ClientError

IGNORE_DIR_MARKERS = True  # 忽略以 "/" 结尾且大小为 0 的 S3 伪目录标记
GB = 1024 ** 3
_thread_local = threading.local()


class CheckpointMismatchError(ValueError):
    """断点文件的任务身份或配置指纹与当前运行参数不一致"""


def normalize_endpoint(url: str) -> str:
    return url.strip().rstrip("/").lower()


@dataclass(frozen=True)
class CheckpointIdentity:
    bucket: str
    source_endpoint: str
    target_endpoint: str
    split_sub: bool
    include_mismatch: bool
    cutoff_before: str = ""

    def to_config_dict(self) -> dict[str, Any]:
        return {
            "bucket": self.bucket,
            "source": normalize_endpoint(self.source_endpoint),
            "target": normalize_endpoint(self.target_endpoint),
            "split_sub": self.split_sub,
            "include_mismatch": self.include_mismatch,
            "cutoff_before": self.cutoff_before,
        }

    @property
    def fingerprint(self) -> str:
        canonical = json.dumps(self.to_config_dict(), sort_keys=True, separators=(",", ":"))
        return hashlib.sha256(canonical.encode("utf-8")).hexdigest()[:16]


def parse_cutoff_time(raw: str) -> datetime | None:
    val = raw.strip()
    if not val:
        return None
    iso_str = val[:-1] + "+00:00" if val.endswith(("Z", "z")) else val
    try:
        dt = datetime.fromisoformat(iso_str)
    except ValueError as exc:
        raise ValueError(
            f"无效的 --before 时间格式 '{raw}'，请使用带时区的 ISO-8601 格式（如 2026-12-31T00:00:00Z 或 2026-12-31T08:00:00+08:00）"
        ) from exc
    if dt.tzinfo is None:
        raise ValueError(
            f"--before 时间 '{raw}' 缺少时区信息，请显式指定 Z 或时区偏移（如 +08:00）以避免跨时区歧义"
        )
    return dt.astimezone(timezone.utc)


def _is_after_cutoff(last_modified: Any, cutoff_dt: datetime | None) -> bool:
    if cutoff_dt is None or not last_modified:
        return False
    if isinstance(last_modified, datetime):
        obj_dt = last_modified if last_modified.tzinfo else last_modified.replace(tzinfo=timezone.utc)
        return obj_dt > cutoff_dt
    return False


@dataclass(frozen=True)
class S3EndpointConfig:
    endpoint_url: str
    access_key: str
    secret_key: str
    region_name: str = "us-east-1"


@dataclass
class InFlightTask:
    task_prefix: str
    top_prefix: str
    old_done: bool = False
    new_done: bool = False
    old_objs: list[tuple[str, int, str, str]] | None = None
    new_index: dict[str, int] | None = None
    new_size: int = 0
    errors: list[str] = field(default_factory=list)
    old_future: Future | None = None
    new_future: Future | None = None

    @property
    def is_finished(self) -> bool:
        return self.old_done and self.new_done


class RuntimeMetrics:
    """线程安全的运行时并发与背压观测器"""

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self.active_old = 0
        self.active_new = 0
        self.peak_active_old = 0
        self.peak_active_new = 0
        self.peak_inflight = 0
        self.peak_new_ahead = 0
        self.peak_old_ahead = 0
        self.backpressure_hits = 0

    def enter(self, side: str) -> None:
        with self._lock:
            if side == "old":
                self.active_old += 1
                if self.active_old > self.peak_active_old:
                    self.peak_active_old = self.active_old
            else:
                self.active_new += 1
                if self.active_new > self.peak_active_new:
                    self.peak_active_new = self.active_new

    def leave(self, side: str) -> None:
        with self._lock:
            if side == "old":
                self.active_old = max(0, self.active_old - 1)
            else:
                self.active_new = max(0, self.active_new - 1)

    def snapshot_active(self) -> tuple[int, int]:
        with self._lock:
            return self.active_old, self.active_new

    def record_window(self, inflight: dict[str, InFlightTask]) -> None:
        inflight_cnt = len(inflight)
        new_ahead = sum(1 for st in inflight.values() if st.new_done and not st.old_done)
        old_ahead = sum(1 for st in inflight.values() if st.old_done and not st.new_done)
        if inflight_cnt > self.peak_inflight:
            self.peak_inflight = inflight_cnt
        if new_ahead > self.peak_new_ahead:
            self.peak_new_ahead = new_ahead
        if old_ahead > self.peak_old_ahead:
            self.peak_old_ahead = old_ahead


def format_size(num_bytes: int) -> str:
    size = float(num_bytes)
    for unit in ("B", "KB", "MB", "GB", "TB", "PB"):
        if size < 1024.0 or unit == "PB":
            return f"{size:.2f} {unit}"
        size /= 1024.0
    return f"{num_bytes} B"


def fmt_eta(seconds: float) -> str:
    sec = max(0, int(seconds))
    m, s = divmod(sec, 60)
    h, m = divmod(m, 60)
    return f"{h}h{m:02d}m{s:02d}s" if h else f"{m}m{s:02d}s"


def inject_no_proxy(hosts: str) -> None:
    if not hosts:
        return
    for env_key in ("NO_PROXY", "no_proxy"):
        cur = os.environ.get(env_key, "")
        os.environ[env_key] = f"{cur},{hosts}" if cur else hosts


def _build_s3_config(read_timeout: int = 120) -> Config:
    return Config(
        signature_version="s3v4",
        s3={"addressing_style": "path"},
        connect_timeout=20,
        read_timeout=read_timeout,
        retries={"max_attempts": 5, "mode": "standard"},
    )


def create_s3_client(conf: S3EndpointConfig, read_timeout: int = 120):
    session = boto3.session.Session()
    return session.client(
        "s3",
        endpoint_url=conf.endpoint_url,
        aws_access_key_id=conf.access_key,
        aws_secret_access_key=conf.secret_key,
        region_name=conf.region_name,
        config=_build_s3_config(read_timeout=read_timeout),
    )


def get_thread_client(attr_name: str, conf: S3EndpointConfig, read_timeout: int = 120):
    """线程局部客户端：保证 boto3 线程安全并复用底层 HTTP 连接池"""
    client = getattr(_thread_local, attr_name, None)
    if client is None:
        client = create_s3_client(conf, read_timeout=read_timeout)
        setattr(_thread_local, attr_name, client)
    return client


def check_bucket(client, bucket: str, label: str) -> None:
    try:
        client.head_bucket(Bucket=bucket)
        print(f"[OK] {label} 连接成功，桶 '{bucket}' 可访问", flush=True)
    except ClientError as e:
        code = e.response.get("Error", {}).get("Code", "Unknown")
        msg = e.response.get("Error", {}).get("Message", str(e))
        print(f"[ERROR] {label} 访问桶 '{bucket}' 失败 ({code}): {msg}", flush=True)
        sys.exit(1)
    except Exception as e:
        print(f"[ERROR] {label} 连接异常: {e}", flush=True)
        sys.exit(1)


def list_one_level(
    client,
    bucket: str,
    prefix: str = "",
    cutoff_dt: datetime | None = None,
) -> tuple[list[str], list[dict]]:
    """按 Delimiter='/' 列出当前层级的子目录前缀与直属文件"""
    paginator = client.get_paginator("list_objects_v2")
    prefixes: list[str] = []
    direct_objs: list[dict] = []
    kwargs: dict[str, Any] = {"Bucket": bucket, "Delimiter": "/"}
    if prefix:
        kwargs["Prefix"] = prefix
    for page in paginator.paginate(**kwargs):
        for cp in page.get("CommonPrefixes", []):
            prefixes.append(cp["Prefix"])
        for obj in page.get("Contents", []):
            key = obj["Key"]
            size = int(obj["Size"])
            if IGNORE_DIR_MARKERS and key.endswith("/") and size == 0:
                continue
            if _is_after_cutoff(obj.get("LastModified"), cutoff_dt):
                continue
            direct_objs.append(obj)
    return prefixes, direct_objs


def expand_to_subtasks(
    old_conf: S3EndpointConfig,
    bucket: str,
    top_prefixes: list[str],
    workers: int,
    split_sub: bool,
    cutoff_dt: datetime | None = None,
) -> tuple[list[tuple[str, str]], list[tuple[str, list[dict]]]]:
    """将一级目录展开为二级目录子任务；保留同时存在子目录与直属文件时的直属对象"""
    if not split_sub:
        return [(p, p) for p in top_prefixes], []

    tasks: list[tuple[str, str]] = []
    direct_level_objs: list[tuple[str, list[dict]]] = []

    def _expand_one(top_p: str):
        old_c = get_thread_client("expand_old_client", old_conf)
        sub_p, d_objs = list_one_level(old_c, bucket, prefix=top_p, cutoff_dt=cutoff_dt)
        return top_p, sub_p, d_objs

    with ThreadPoolExecutor(max_workers=workers) as pool:
        for top_p, sub_p, d_objs in pool.map(_expand_one, top_prefixes):
            if sub_p:
                for sp in sub_p:
                    tasks.append((sp, top_p))
                if d_objs:
                    direct_level_objs.append((top_p, d_objs))
            else:
                tasks.append((top_p, top_p))

    tasks.sort(key=lambda x: x[0])
    return tasks, direct_level_objs


def _list_old_prefix(
    old_conf: S3EndpointConfig,
    bucket: str,
    prefix: str,
    old_page_size: int,
    stop_event: threading.Event,
    cutoff_dt: datetime | None = None,
) -> list[tuple[str, int, str, str]]:
    """源端（如 MinIO）拉取指定前缀的对象列表"""
    old_c = get_thread_client("old_client", old_conf)
    objs: list[tuple[str, int, str, str]] = []
    paginator = old_c.get_paginator("list_objects_v2")
    for page in paginator.paginate(
        Bucket=bucket,
        Prefix=prefix,
        PaginationConfig={"PageSize": old_page_size},
    ):
        if stop_event.is_set():
            raise InterruptedError("cancelled")
        for obj in page.get("Contents", []):
            key = obj["Key"]
            size = int(obj["Size"])
            if IGNORE_DIR_MARKERS and key.endswith("/") and size == 0:
                continue
            if _is_after_cutoff(obj.get("LastModified"), cutoff_dt):
                continue
            last_mod = obj["LastModified"].isoformat() if obj.get("LastModified") else ""
            etag = obj.get("ETag", "").strip('"')
            objs.append((key, size, last_mod, etag))
    return objs


def _list_new_prefix(
    new_conf: S3EndpointConfig,
    bucket: str,
    prefix: str,
    new_page_size: int,
    stop_event: threading.Event,
    cutoff_dt: datetime | None = None,
) -> tuple[dict[str, int], int]:
    """目标端（如 Ceph）拉取指定前缀的 Key -> Size 索引"""
    new_c = get_thread_client("new_client", new_conf)
    new_index: dict[str, int] = {}
    new_size = 0
    paginator = new_c.get_paginator("list_objects_v2")
    for page in paginator.paginate(
        Bucket=bucket,
        Prefix=prefix,
        PaginationConfig={"PageSize": new_page_size},
    ):
        if stop_event.is_set():
            raise InterruptedError("cancelled")
        for obj in page.get("Contents", []):
            key = obj["Key"]
            size = int(obj["Size"])
            if IGNORE_DIR_MARKERS and key.endswith("/") and size == 0:
                continue
            if _is_after_cutoff(obj.get("LastModified"), cutoff_dt):
                continue
            new_index[key] = size
            new_size += size
    return new_index, new_size


def _run_side(
    side: str,
    task_prefix: str,
    fn,
    fn_args: tuple[Any, ...],
    metrics: RuntimeMetrics,
    event_q: queue.Queue,
) -> None:
    """独立工作线程包装器：记录真实活跃并发并将结果投递至协调器事件队列"""
    metrics.enter(side)
    try:
        payload = fn(*fn_args)
        event_q.put((task_prefix, side, True, payload))
    except Exception as exc:
        event_q.put((task_prefix, side, False, exc))
    finally:
        metrics.leave(side)


def compute_diff(
    task_prefix: str,
    top_prefix: str,
    old_objs: list[tuple[str, int, str, str]],
    new_index: dict[str, int],
    new_size: int,
    include_mismatch: bool,
) -> dict[str, Any]:
    """双端数据齐活后，在内存中完成纯 CPU 差集比对"""
    old_count = len(old_objs)
    old_size = 0
    missing_count = 0
    missing_size = 0
    mismatch_count = 0
    mismatch_size = 0
    rows: list[list[Any]] = []

    for key, size, last_mod, etag in old_objs:
        old_size += size
        if key not in new_index:
            missing_count += 1
            missing_size += size
            rows.append([key, size, format_size(size), last_mod, etag, "missing"])
        elif new_index[key] != size:
            mismatch_count += 1
            mismatch_size += size
            if include_mismatch:
                rows.append([
                    key,
                    size,
                    format_size(size),
                    last_mod,
                    etag,
                    f"size_mismatch(new={new_index[key]})",
                ])

    return {
        "task_prefix": task_prefix,
        "top_prefix": top_prefix,
        "status": "ok",
        "old_count": old_count,
        "old_size": old_size,
        "new_count": len(new_index),
        "new_size": new_size,
        "missing_count": missing_count,
        "missing_size": missing_size,
        "mismatch_count": mismatch_count,
        "mismatch_size": mismatch_size,
        "rows": rows,
    }


def run_decoupled_scan(
    old_conf: S3EndpointConfig,
    new_conf: S3EndpointConfig,
    bucket: str,
    pending_tasks: list[tuple[str, str]],
    old_workers: int,
    new_workers: int,
    window_size: int,
    old_page_size: int,
    new_page_size: int,
    include_mismatch: bool,
    ckpt_path: str,
    completed_map: dict[str, dict],
    run_id: str = "",
    identity: CheckpointIdentity | None = None,
    cutoff_dt: datetime | None = None,
) -> tuple[list[tuple[str, str, str]], RuntimeMetrics, bool]:
    """
    核心调度器：解耦双线程池 + 有界滑动窗口背压
    - 独立向 old_pool(old_workers) 与 new_pool(new_workers) 派发任务，互不阻塞
    - 通过 len(inflight) < window_size 施加背压，限制快端超前缓存上限
    - 双端结果在主线程单线程汇合，零锁竞争、无死锁风险，完成后立即释放内存并落盘断点
    """
    metrics = RuntimeMetrics()
    failed_tasks: list[tuple[str, str, str]] = []
    interrupted = False
    total_pending = len(pending_tasks)
    if total_pending == 0:
        return failed_tasks, metrics, interrupted

    stop_event = threading.Event()
    event_q: queue.Queue = queue.Queue()
    inflight: dict[str, InFlightTask] = {}
    next_idx = 0
    done_now = 0
    scan_start = time.time()

    with open(ckpt_path, mode="a", encoding="utf-8") as ckpt_f:
        old_pool = ThreadPoolExecutor(max_workers=old_workers, thread_name_prefix="src-s3")
        new_pool = ThreadPoolExecutor(max_workers=new_workers, thread_name_prefix="dst-s3")

        def admit_tasks() -> None:
            nonlocal next_idx
            while (
                next_idx < total_pending
                and len(inflight) < window_size
                and not stop_event.is_set()
            ):
                tp, top = pending_tasks[next_idx]
                next_idx += 1
                st = InFlightTask(task_prefix=tp, top_prefix=top)
                old_args: tuple[Any, ...] = (
                    (old_conf, bucket, tp, old_page_size, stop_event)
                    if cutoff_dt is None
                    else (old_conf, bucket, tp, old_page_size, stop_event, cutoff_dt)
                )
                new_args: tuple[Any, ...] = (
                    (new_conf, bucket, tp, new_page_size, stop_event)
                    if cutoff_dt is None
                    else (new_conf, bucket, tp, new_page_size, stop_event, cutoff_dt)
                )
                st.old_future = old_pool.submit(
                    _run_side,
                    "old",
                    tp,
                    _list_old_prefix,
                    old_args,
                    metrics,
                    event_q,
                )
                st.new_future = new_pool.submit(
                    _run_side,
                    "new",
                    tp,
                    _list_new_prefix,
                    new_args,
                    metrics,
                    event_q,
                )
                inflight[tp] = st

            if next_idx < total_pending and len(inflight) >= window_size:
                metrics.backpressure_hits += 1
            metrics.record_window(inflight)

        try:
            admit_tasks()

            while inflight:
                try:
                    tp, side, ok, payload = event_q.get(timeout=0.5)
                except queue.Empty:
                    continue

                st = inflight.get(tp)
                if st is None:
                    continue

                if side == "old":
                    st.old_done = True
                    if ok:
                        st.old_objs = payload
                    else:
                        st.errors.append(f"src:{payload}")
                        # 另一端即便已完成也立即释放其索引内存
                        st.new_index = None
                else:
                    st.new_done = True
                    if ok:
                        st.new_index, st.new_size = payload
                    else:
                        st.errors.append(f"dst:{payload}")
                        st.old_objs = None

                # 记录快端提前完成但仍在等待慢端的窗口状态
                metrics.record_window(inflight)

                if not st.is_finished:
                    continue

                # 双端均完成：立刻弹出窗口槽位并释放原始对象引用
                inflight.pop(tp, None)
                done_now += 1

                if st.errors:
                    err_msg = " | ".join(st.errors)
                    failed_tasks.append((tp, st.top_prefix, err_msg))
                    print(f"[{done_now:>4}/{total_pending}] [FAILED] {tp} -> {err_msg}", flush=True)
                else:
                    assert st.old_objs is not None and st.new_index is not None
                    res = compute_diff(
                        task_prefix=tp,
                        top_prefix=st.top_prefix,
                        old_objs=st.old_objs,
                        new_index=st.new_index,
                        new_size=st.new_size,
                        include_mismatch=include_mismatch,
                    )
                    if run_id:
                        res["run_id"] = run_id
                    if identity is not None:
                        res["record_type"] = "task"
                        res["config_fingerprint"] = identity.fingerprint
                        res["bucket"] = identity.bucket
                        res["source"] = normalize_endpoint(identity.source_endpoint)
                        res["target"] = normalize_endpoint(identity.target_endpoint)
                    completed_map[tp] = res
                    ckpt_f.write(json.dumps(res, ensure_ascii=False) + "\n")
                    ckpt_f.flush()

                    elapsed_now = time.time() - scan_start
                    eta = (elapsed_now / done_now) * (total_pending - done_now)
                    act_old, act_new = metrics.snapshot_active()
                    print(
                        f"[{done_now:>4}/{total_pending}] {tp:<16} | "
                        f"老:{res['old_count']:>5,} 新:{res['new_count']:>5,} "
                        f"缺:{res['missing_count']:>5,} ({format_size(res['missing_size']):>10}) | "
                        f"并发:{act_old}/{act_new} 窗:{len(inflight)}/{window_size} | "
                        f"已用 {fmt_eta(elapsed_now)} 预计剩余 {fmt_eta(eta)}",
                        flush=True,
                    )

                # 及时补齐空出的窗口槽位，保持双池吞吐饱和
                admit_tasks()

        except KeyboardInterrupt:
            interrupted = True
            print("\n[INFO] 收到 Ctrl+C，正在通知工作线程停止并取消排队任务 ...", flush=True)
            stop_event.set()
            for st in inflight.values():
                if st.old_future is not None:
                    st.old_future.cancel()
                if st.new_future is not None:
                    st.new_future.cancel()
        finally:
            old_pool.shutdown(wait=not interrupted, cancel_futures=True)
            new_pool.shutdown(wait=not interrupted, cancel_futures=True)

    return failed_tasks, metrics, interrupted


def build_run_id(identity: CheckpointIdentity, explicit_run_id: str = "") -> str:
    if explicit_run_id.strip():
        return explicit_run_id.strip()
    ts = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
    return f"{ts}-{identity.fingerprint[:8]}"


def write_checkpoint_meta(ckpt_path: str, run_id: str, identity: CheckpointIdentity) -> None:
    meta = {
        "record_type": "meta",
        "run_id": run_id,
        "config_fingerprint": identity.fingerprint,
        **identity.to_config_dict(),
        "created_at": datetime.now(timezone.utc).isoformat(),
    }
    with open(ckpt_path, mode="a", encoding="utf-8") as f:
        f.write(json.dumps(meta, ensure_ascii=False) + "\n")


def _validate_checkpoint_record(
    rec: dict[str, Any],
    expected_identity: CheckpointIdentity,
    explicit_run_id: str,
) -> None:
    mismatches: list[str] = []
    expected_cfg = expected_identity.to_config_dict()

    for key in ("bucket", "source", "target", "split_sub", "include_mismatch", "cutoff_before"):
        if key in rec and rec[key] != expected_cfg[key]:
            mismatches.append(f"{key}: checkpoint={rec[key]!r} != current={expected_cfg[key]!r}")

    rec_fp = rec.get("config_fingerprint")
    if rec_fp and rec_fp != expected_identity.fingerprint and not mismatches:
        mismatches.append(
            f"config_fingerprint: checkpoint={rec_fp!r} != current={expected_identity.fingerprint!r}"
        )

    if explicit_run_id:
        rec_run_id = rec.get("run_id", "")
        if rec_run_id != explicit_run_id:
            mismatches.append(
                f"run_id: checkpoint={rec_run_id or '<legacy-missing>'!r} != current={explicit_run_id!r}"
            )

    if mismatches:
        raise CheckpointMismatchError(
            "断点文件任务身份与当前配置不一致（防止跨桶/跨集群/改分片或跨迁移批次误复用旧结果）：\n  - "
            + "\n  - ".join(mismatches)
        )


def resolve_checkpoint_run_id(
    ckpt_path: str,
    identity: CheckpointIdentity,
    explicit_run_id: str = "",
) -> str:
    if explicit_run_id.strip():
        return explicit_run_id.strip()
    if os.path.exists(ckpt_path):
        with open(ckpt_path, mode="r", encoding="utf-8") as f:
            for line in f:
                line = line.strip()
                if not line:
                    continue
                try:
                    rec = json.loads(line)
                except json.JSONDecodeError:
                    continue
                if isinstance(rec, dict) and rec.get("run_id"):
                    return str(rec["run_id"])
    return build_run_id(identity)


def load_checkpoint(
    ckpt_path: str,
    expected_identity: CheckpointIdentity | None = None,
    explicit_run_id: str = "",
    force_resume: bool = False,
) -> dict[str, dict]:
    completed: dict[str, dict] = {}
    if not os.path.exists(ckpt_path):
        return completed

    exp_run_id = explicit_run_id.strip()
    saw_fingerprint = False

    with open(ckpt_path, mode="r", encoding="utf-8") as f:
        for line in f:
            line = line.strip()
            if not line:
                continue
            try:
                rec = json.loads(line)
            except json.JSONDecodeError:
                continue
            if not isinstance(rec, dict):
                continue

            if rec.get("record_type") == "meta":
                saw_fingerprint = True
                if expected_identity is not None and not force_resume:
                    _validate_checkpoint_record(rec, expected_identity, exp_run_id)
                continue

            if rec.get("status") == "ok" and rec.get("task_prefix"):
                if any(k in rec for k in ("config_fingerprint", "bucket", "source", "target", "run_id")):
                    saw_fingerprint = True
                if expected_identity is not None and not force_resume:
                    _validate_checkpoint_record(rec, expected_identity, exp_run_id)
                completed[rec["task_prefix"]] = rec

    if expected_identity is not None and completed and not saw_fingerprint and not force_resume:
        print("[WARN] 断点文件缺少任务身份元数据（旧版格式），已按兼容模式加载。", flush=True)

    return completed


def _diff_direct_objects(
    top_label: str,
    old_objs: list[dict],
    new_objs: list[dict],
    include_mismatch: bool,
    writer: csv.writer,
    totals: defaultdict,
    top_agg: defaultdict,
) -> None:
    new_idx = {o["Key"]: int(o["Size"]) for o in new_objs}
    new_sz = sum(new_idx.values())
    top_agg[top_label]["new_count"] += len(new_idx)
    top_agg[top_label]["new_size"] += new_sz
    totals["new_count"] += len(new_idx)
    totals["new_size"] += new_sz

    for obj in old_objs:
        k, sz = obj["Key"], int(obj["Size"])
        lm = obj["LastModified"].isoformat() if obj.get("LastModified") else ""
        et = obj.get("ETag", "").strip('"')
        top_agg[top_label]["old_count"] += 1
        top_agg[top_label]["old_size"] += sz
        totals["old_count"] += 1
        totals["old_size"] += sz
        if k not in new_idx:
            top_agg[top_label]["missing_count"] += 1
            top_agg[top_label]["missing_size"] += sz
            totals["missing_count"] += 1
            totals["missing_size"] += sz
            writer.writerow([k, sz, format_size(sz), lm, et, "missing"])
        elif new_idx[k] != sz:
            top_agg[top_label]["mismatch_count"] += 1
            top_agg[top_label]["mismatch_size"] += sz
            totals["mismatch_count"] += 1
            totals["mismatch_size"] += sz
            if include_mismatch:
                writer.writerow([k, sz, format_size(sz), lm, et, f"size_mismatch(new={new_idx[k]})"])


def write_summary_csv(summary_csv: str, top_records: list[dict]) -> None:
    with open(summary_csv, mode="w", newline="", encoding="utf-8-sig") as f:
        writer = csv.writer(f)
        writer.writerow([
            "prefix",
            "status",
            "old_files",
            "old_size_bytes",
            "old_size_gb",
            "new_files",
            "new_size_bytes",
            "new_size_gb",
            "missing_files",
            "missing_size_bytes",
            "missing_size_gb",
            "missing_size_human",
            "mismatch_files",
            "mismatch_size_bytes",
        ])
        for r in sorted(top_records, key=lambda x: x["prefix"]):
            writer.writerow([
                r["prefix"],
                r["status"],
                r["old_count"],
                r["old_size"],
                f"{r['old_size'] / GB:.4f}",
                r["new_count"],
                r["new_size"],
                f"{r['new_size'] / GB:.4f}",
                r["missing_count"],
                r["missing_size"],
                f"{r['missing_size'] / GB:.4f}",
                format_size(r["missing_size"]),
                r["mismatch_count"],
                r["mismatch_size"],
            ])


def build_arg_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description="异构 S3 对象存储只读对账工具（解耦双线程池 + 有界窗口背压 + 断点续跑）"
    )
    # 端点与认证（优先 CLI，缺省回退环境变量，杜绝源码硬编码密钥）
    parser.add_argument("--bucket", default=os.getenv("S3_BUCKET", ""), help="目标桶名（或环境变量 S3_BUCKET）")
    parser.add_argument("--old-endpoint", default=os.getenv("OLD_S3_ENDPOINT", ""), help="源端 Endpoint URL")
    parser.add_argument("--old-ak", default=os.getenv("OLD_S3_ACCESS_KEY", ""), help="源端 Access Key")
    parser.add_argument("--old-sk", default=os.getenv("OLD_S3_SECRET_KEY", ""), help="源端 Secret Key")
    parser.add_argument("--old-region", default=os.getenv("OLD_S3_REGION", "us-east-1"), help="源端 Region")
    parser.add_argument("--new-endpoint", default=os.getenv("NEW_S3_ENDPOINT", ""), help="目标端 Endpoint URL")
    parser.add_argument("--new-ak", default=os.getenv("NEW_S3_ACCESS_KEY", ""), help="目标端 Access Key")
    parser.add_argument("--new-sk", default=os.getenv("NEW_S3_SECRET_KEY", ""), help="目标端 Secret Key")
    parser.add_argument("--new-region", default=os.getenv("NEW_S3_REGION", "us-east-1"), help="目标端 Region")
    parser.add_argument("--no-proxy", default=os.getenv("S3_NO_PROXY", ""), help="跳过本机代理的域名/IP，逗号分隔")

    # 并发、分片与背压调优
    parser.add_argument("--workers", type=int, default=4, help="源端（老集群）并发线程数（默认 4）")
    parser.add_argument("--new-workers", type=int, default=8, help="目标端（新集群）并发线程数（默认 8）")
    parser.add_argument(
        "--window-size",
        type=int,
        default=0,
        help="有界在途窗口上限（默认 0 自动设为 max(workers, new-workers) * 3，防止快端超前导致内存堆积）",
    )
    parser.add_argument("--old-page-size", type=int, default=800, help="源端单页列举条数（默认 800）")
    parser.add_argument("--new-page-size", type=int, default=1000, help="目标端单页列举条数（默认 1000）")
    parser.add_argument("--no-sub-split", action="store_true", help="关闭二级子目录拆分，退回一级目录调度")

    # 过滤、一致性水位线、断点与输出
    parser.add_argument("--exclude", default="", help="排除的一级目录，英文逗号分隔，如 staging,tmp")
    parser.add_argument(
        "--before",
        default=os.getenv("S3_CUTOFF_BEFORE", ""),
        help="迁移截止时间水位线（带时区 ISO-8601，如 2026-12-31T00:00:00Z），忽略双端晚于该时刻写入的对象",
    )
    parser.add_argument("--include-mismatch", action="store_true", help="将同名但大小不一致的文件一并写入明细 CSV")
    parser.add_argument("--include-new-only", action="store_true", help="一并扫描目标端独有的一级目录")
    parser.add_argument("--resume", action="store_true", help="开启断点续跑，校验任务指纹并跳过已完成子任务")
    parser.add_argument(
        "--run-id",
        default=os.getenv("S3_RUN_ID", ""),
        help="对账批次/迁移版本标识（默认自动生成；--resume 时若显式指定则强制校验批次一致性）",
    )
    parser.add_argument(
        "--force-resume",
        action="store_true",
        help="强制复用断点文件（跳过 bucket/endpoint/分片粒度/时间水位线/run-id 一致性校验）",
    )
    parser.add_argument("--checkpoint", default="", help="断点文件路径（默认 checkpoint_<bucket>.jsonl）")
    parser.add_argument("--output", default="", help="自定义缺失明细 CSV 路径")
    parser.add_argument("--summary-output", default="", help="自定义按一级目录聚合 CSV 路径")
    return parser


def main() -> None:
    parser = build_arg_parser()
    args = parser.parse_args()

    inject_no_proxy(args.no_proxy)

    required_fields = [
        ("bucket (--bucket / S3_BUCKET)", args.bucket),
        ("old-endpoint (--old-endpoint / OLD_S3_ENDPOINT)", args.old_endpoint),
        ("old-ak (--old-ak / OLD_S3_ACCESS_KEY)", args.old_ak),
        ("old-sk (--old-sk / OLD_S3_SECRET_KEY)", args.old_sk),
        ("new-endpoint (--new-endpoint / NEW_S3_ENDPOINT)", args.new_endpoint),
        ("new-ak (--new-ak / NEW_S3_ACCESS_KEY)", args.new_ak),
        ("new-sk (--new-sk / NEW_S3_SECRET_KEY)", args.new_sk),
    ]
    missing = [name for name, val in required_fields if not str(val).strip()]
    if missing:
        print("[ERROR] 缺少必填配置项:\n  - " + "\n  - ".join(missing))
        sys.exit(1)

    if args.workers <= 0 or args.new_workers <= 0:
        print("[ERROR] --workers 和 --new-workers 必须大于 0")
        sys.exit(1)

    try:
        cutoff_dt = parse_cutoff_time(args.before)
    except ValueError as exc:
        print(f"[ERROR] {exc}", flush=True)
        sys.exit(1)
    cutoff_iso = cutoff_dt.isoformat() if cutoff_dt is not None else ""

    min_window = max(args.workers, args.new_workers)
    window_size = args.window_size if args.window_size > 0 else min_window * 3
    if window_size < min_window:
        print(f"[WARN] --window-size ({window_size}) 小于最大单端并发 ({min_window})，已自动调整为 {min_window}")
        window_size = min_window

    old_conf = S3EndpointConfig(
        endpoint_url=args.old_endpoint.strip(),
        access_key=args.old_ak.strip(),
        secret_key=args.old_sk.strip(),
        region_name=args.old_region.strip(),
    )
    new_conf = S3EndpointConfig(
        endpoint_url=args.new_endpoint.strip(),
        access_key=args.new_ak.strip(),
        secret_key=args.new_sk.strip(),
        region_name=args.new_region.strip(),
    )

    start = time.time()
    bucket = args.bucket.strip()
    split_sub = not args.no_sub_split
    ckpt_path = args.checkpoint or f"checkpoint_{bucket}.jsonl"
    exclude_set = {x.strip().strip("/") for x in args.exclude.split(",") if x.strip()}

    identity = CheckpointIdentity(
        bucket=bucket,
        source_endpoint=old_conf.endpoint_url,
        target_endpoint=new_conf.endpoint_url,
        split_sub=split_sub,
        include_mismatch=args.include_mismatch,
        cutoff_before=cutoff_iso,
    )

    if args.resume:
        try:
            completed_map = load_checkpoint(
                ckpt_path,
                expected_identity=identity,
                explicit_run_id=args.run_id,
                force_resume=args.force_resume,
            )
        except CheckpointMismatchError as exc:
            print(
                f"[ERROR] {exc}\n"
                f"提示: 若本次为新批次/新配置对账，请去掉 --resume（或指定新的 --checkpoint）；"
                f"若确认底层数据等价（如仅切换 VIP/域名），可加 --force-resume 强制复用。",
                flush=True,
            )
            sys.exit(1)
        had_ckpt = os.path.exists(ckpt_path)
        run_id = resolve_checkpoint_run_id(ckpt_path, identity, explicit_run_id=args.run_id)
        if not had_ckpt:
            write_checkpoint_meta(ckpt_path, run_id, identity)
        print(
            f"[断点续跑] run_id={run_id} (指纹 {identity.fingerprint}) | "
            f"从 {ckpt_path} 加载了 {len(completed_map)} 个已完成子任务",
            flush=True,
        )
    else:
        completed_map = {}
        if os.path.exists(ckpt_path):
            os.remove(ckpt_path)
        run_id = build_run_id(identity, explicit_run_id=args.run_id)
        write_checkpoint_meta(ckpt_path, run_id, identity)

    old_c = create_s3_client(old_conf)
    new_c = create_s3_client(new_conf)
    check_bucket(old_c, bucket, "源集群(Old)")
    check_bucket(new_c, bucket, "目标集群(New)")
    if cutoff_dt is not None:
        print(f"[水位线] 已启用截止时间过滤: LastModified <= {cutoff_iso}", flush=True)

    print("正在获取一级目录列表 ...", flush=True)
    old_prefixes, old_root = list_one_level(old_c, bucket, cutoff_dt=cutoff_dt)
    new_prefixes, new_root = list_one_level(new_c, bucket, cutoff_dt=cutoff_dt)

    raw_targets = sorted(set(old_prefixes) | set(new_prefixes)) if args.include_new_only else sorted(old_prefixes)
    target_top = [p for p in raw_targets if p.rstrip("/") not in exclude_set]
    excluded_hit = len(raw_targets) - len(target_top)

    print(
        f"源桶 {len(old_prefixes)} / 目标桶 {len(new_prefixes)} 个一级目录"
        f"（本次目标 {len(target_top)} 个，排除 {excluded_hit} 个）。正在展开二级子目录 ...",
        flush=True,
    )
    all_tasks, direct_level_objs = expand_to_subtasks(
        old_conf,
        bucket,
        target_top,
        workers=args.workers,
        split_sub=split_sub,
        cutoff_dt=cutoff_dt,
    )

    active_task_prefixes = {tp for tp, _ in all_tasks}
    done_in_scope = sum(1 for tp in active_task_prefixes if tp in completed_map)
    pending_tasks = [(tp, top) for tp, top in all_tasks if tp not in completed_map]
    print(
        f"批次 {run_id} | 共 {len(all_tasks)} 个子任务（已完成 {done_in_scope}，待扫描 {len(pending_tasks)}），\n"
        f"启动解耦双池: 源端 {args.workers} 线程(分页 {args.old_page_size}) + "
        f"目标端 {args.new_workers} 线程(分页 {args.new_page_size}) | "
        f"有界在途窗口: {window_size}\n",
        flush=True,
    )

    failed_tasks, metrics, interrupted = run_decoupled_scan(
        old_conf=old_conf,
        new_conf=new_conf,
        bucket=bucket,
        pending_tasks=pending_tasks,
        old_workers=args.workers,
        new_workers=args.new_workers,
        window_size=window_size,
        old_page_size=args.old_page_size,
        new_page_size=args.new_page_size,
        include_mismatch=args.include_mismatch,
        ckpt_path=ckpt_path,
        completed_map=completed_map,
        run_id=run_id,
        identity=identity,
        cutoff_dt=cutoff_dt,
    )

    # 汇总所有已完成子任务，导出最终明细 CSV 与聚合 CSV
    ts = datetime.now().strftime("%Y%m%d_%H%M%S")
    output_csv = args.output or f"missing_{bucket}_{ts}.csv"
    summary_csv = args.summary_output or f"summary_{bucket}_{ts}.csv"

    totals: defaultdict[str, int] = defaultdict(int)
    top_agg: defaultdict[str, dict[str, int]] = defaultdict(
        lambda: {
            "old_count": 0, "old_size": 0,
            "new_count": 0, "new_size": 0,
            "missing_count": 0, "missing_size": 0,
            "mismatch_count": 0, "mismatch_size": 0,
            "failed_subs": 0,
        }
    )

    for _, top, _ in failed_tasks:
        top_agg[top]["failed_subs"] += 1

    with open(output_csv, mode="w", newline="", encoding="utf-8-sig") as f:
        writer = csv.writer(f)
        writer.writerow(["key", "size_bytes", "size_human", "last_modified", "etag", "diff_type"])

        # 1. 处理桶根目录零散文件
        if old_root or (args.include_new_only and new_root):
            _diff_direct_objects(
                "(root)", old_root, new_root, args.include_mismatch, writer, totals, top_agg
            )

        # 2. 处理混合层级中一级目录直属文件（避免展开二级目录时遗漏）
        for top_p, d_objs in direct_level_objs:
            _, new_d_objs = list_one_level(new_c, bucket, prefix=top_p, cutoff_dt=cutoff_dt)
            _diff_direct_objects(
                top_p, d_objs, new_d_objs, args.include_mismatch, writer, totals, top_agg
            )

        # 3. 写入当前活跃范围内已完成子任务的明细并按一级目录聚合
        for tp in sorted(active_task_prefixes):
            res = completed_map.get(tp)
            if res is None:
                continue
            top = res["top_prefix"]
            if res.get("rows"):
                writer.writerows(res["rows"])
            for field_name in (
                "old_count", "old_size", "new_count", "new_size",
                "missing_count", "missing_size", "mismatch_count", "mismatch_size",
            ):
                totals[field_name] += res[field_name]
                top_agg[top][field_name] += res[field_name]

    top_records = [
        {"prefix": top, "status": "ok" if d["failed_subs"] == 0 else f"partial_failed({d['failed_subs']})", **d}
        for top, d in sorted(top_agg.items())
    ]
    write_summary_csv(summary_csv, top_records)

    staging_recs = [r for r in top_records if r["prefix"].rstrip("/") == "staging"]
    staging_miss_cnt = sum(r["missing_count"] for r in staging_recs)
    staging_miss_sz = sum(r["missing_size"] for r in staging_recs)

    completed_in_scope = sum(1 for tp in active_task_prefixes if tp in completed_map)
    new_label = "目标集群(全量目录)" if args.include_new_only else "目标集群(对应目录)"
    elapsed = time.time() - start
    print("\n" + "=" * 76)
    print(
        f"对账{'中断已保存' if interrupted else '汇总完成'} | "
        f"桶: {bucket} | 批次: {run_id} | 子任务完成: {completed_in_scope}/{len(all_tasks)}"
    )
    print("=" * 76)
    if cutoff_dt is not None:
        print(f"截止时间水位线   : <= {cutoff_iso}")
    print(f"源集群(Old)      : {totals['old_count']:,} 个文件 | {format_size(totals['old_size'])}")
    print(f"{new_label} : {totals['new_count']:,} 个文件 | {format_size(totals['new_size'])}")
    print("-" * 76)
    print(
        f"未迁移总计       : {totals['missing_count']:,} 个文件 | "
        f"{format_size(totals['missing_size'])} ({totals['missing_size'] / GB:.2f} GB)"
    )
    if staging_miss_cnt > 0:
        net_cnt = totals["missing_count"] - staging_miss_cnt
        net_sz = totals["missing_size"] - staging_miss_sz
        print(f"  其中 staging/  : {staging_miss_cnt:,} 个文件 | {format_size(staging_miss_sz)}")
        print(f"  剔除 staging/  : {net_cnt:,} 个文件 | {format_size(net_sz)}")
    if totals["mismatch_count"] > 0:
        status = "已写入明细 CSV" if args.include_mismatch else "未写入明细 CSV"
        print(f"[注意] 大小不一致: {totals['mismatch_count']:,} 个文件 ({format_size(totals['mismatch_size'])}) - {status}")
    if failed_tasks or interrupted:
        print(f"[提示] 存在未完成或失败子任务（失败 {len(failed_tasks)} 个），可直接加 --resume 断点续扫。")
    print("-" * 76)
    print(
        f"并发与背压观测   : 源端峰值并发 {metrics.peak_active_old}/{args.workers} | "
        f"目标端峰值并发 {metrics.peak_active_new}/{args.new_workers}"
    )
    print(
        f"在途窗口状态     : 峰值占用 {metrics.peak_inflight}/{window_size} | "
        f"目标端提前缓存峰值 {metrics.peak_new_ahead} | "
        f"源端提前缓存峰值 {metrics.peak_old_ahead} | "
        f"背压限流触发 {metrics.backpressure_hits} 次"
    )
    print("-" * 76)
    print(f"断点进度文件     : {os.path.abspath(ckpt_path)}")
    print(f"缺失明细 CSV     : {os.path.abspath(output_csv)}")
    print(f"目录聚合 CSV     : {os.path.abspath(summary_csv)}")
    print(f"本次耗时         : {fmt_eta(elapsed)} ({elapsed:.1f} 秒)")
    print("=" * 76)


if __name__ == "__main__":
    main()
