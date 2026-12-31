from __future__ import annotations

import csv
import io
import json
import sys
import threading
import time
from collections import defaultdict
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import pytest

import diff_sync_data as dsd


def _make_conf(url: str) -> dsd.S3EndpointConfig:
    return dsd.S3EndpointConfig(
        endpoint_url=url,
        access_key="test-ak",
        secret_key="test-sk",
        region_name="us-east-1",
    )


class FakePaginator:
    def __init__(self, pages: list[dict[str, Any]]) -> None:
        self._pages = pages

    def paginate(self, **kwargs: Any):
        yield from self._pages


class FakeS3Client:
    """Minimal in-memory S3 client supporting head_bucket and list_objects_v2 pagination."""

    def __init__(self, objects: list[dict[str, Any]]) -> None:
        self._objects = sorted(objects, key=lambda o: o["Key"])

    def head_bucket(self, Bucket: str) -> dict[str, Any]:
        return {"Bucket": Bucket}

    def get_paginator(self, operation_name: str) -> FakePaginator:
        assert operation_name == "list_objects_v2"
        return _DynamicPaginator(self._objects)


class _DynamicPaginator:
    def __init__(self, objects: list[dict[str, Any]]) -> None:
        self._objects = objects

    def paginate(
        self,
        Bucket: str,
        Prefix: str = "",
        Delimiter: str = "",
        PaginationConfig: dict[str, Any] | None = None,
        **kwargs: Any,
    ):
        page_size = (PaginationConfig or {}).get("PageSize", 1000)
        matched = [o for o in self._objects if o["Key"].startswith(Prefix)]

        if not Delimiter:
            if not matched:
                yield {}
                return
            for i in range(0, len(matched), page_size):
                yield {"Contents": matched[i : i + page_size]}
            return

        common_prefixes: set[str] = set()
        contents: list[dict[str, Any]] = []
        prefix_len = len(Prefix)
        for obj in matched:
            rest = obj["Key"][prefix_len:]
            idx = rest.find(Delimiter)
            if idx >= 0:
                common_prefixes.add(Prefix + rest[: idx + len(Delimiter)])
            else:
                contents.append(obj)

        yield {
            "CommonPrefixes": [{"Prefix": p} for p in sorted(common_prefixes)],
            "Contents": contents,
        }


def _s3_obj(key: str, size: int, etag: str = "etag123") -> dict[str, Any]:
    return {
        "Key": key,
        "Size": size,
        "LastModified": datetime(2026, 1, 1, 0, 0, 0, tzinfo=timezone.utc),
        "ETag": f'"{etag}"',
    }


def test_true_asymmetric_concurrency_breaks_old_worker_cap(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    """Target pool(6) must reach 6 concurrent workers even while source pool(2) has 0 completions."""
    old_workers = 2
    new_workers = 6
    window_size = 12
    tasks = [(f"2026-01-01/{h:02d}/", "2026-01-01/") for h in range(18)]

    barrier = threading.Barrier(new_workers, timeout=5.0)
    barrier_passed = threading.Event()
    counter_lock = threading.Lock()
    new_calls = 0

    def fake_list_old(conf, bucket, prefix, page_size, stop_event):
        # Hold source workers until target pool proves all 6 workers entered simultaneously.
        assert barrier_passed.wait(timeout=5.0), "Target pool failed to break old_workers cap"
        return [(f"{prefix}a.bin", 10, "2026-01-01T00:00:00+00:00", "e1")]

    def fake_list_new(conf, bucket, prefix, page_size, stop_event):
        nonlocal new_calls
        with counter_lock:
            new_calls += 1
            should_wait = new_calls <= new_workers
        if should_wait:
            idx = barrier.wait()
            if idx == 0:
                barrier_passed.set()
        return {f"{prefix}a.bin": 10}, 10

    monkeypatch.setattr(dsd, "_list_old_prefix", fake_list_old)
    monkeypatch.setattr(dsd, "_list_new_prefix", fake_list_new)

    completed: dict[str, dict] = {}
    ckpt = tmp_path / "ckpt.jsonl"
    failed, metrics, interrupted = dsd.run_decoupled_scan(
        old_conf=_make_conf("http://old.local"),
        new_conf=_make_conf("http://new.local"),
        bucket="sync-data",
        pending_tasks=tasks,
        old_workers=old_workers,
        new_workers=new_workers,
        window_size=window_size,
        old_page_size=800,
        new_page_size=1000,
        include_mismatch=False,
        ckpt_path=str(ckpt),
        completed_map=completed,
    )

    assert not interrupted
    assert failed == []
    assert len(completed) == 18
    assert metrics.peak_active_new == new_workers
    assert metrics.peak_active_new > old_workers
    assert metrics.peak_active_old <= old_workers


def test_bounded_window_backpressure_caps_inflight_and_memory(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    """Fast target must be capped by window_size and trigger backpressure hits."""
    window_size = 6
    tasks = [(f"2026-01-02/{h:02d}/", "2026-01-02/") for h in range(20)]

    def fake_list_old(conf, bucket, prefix, page_size, stop_event):
        time.sleep(0.03)
        return [(f"{prefix}f.bin", 100, "2026-01-02T00:00:00+00:00", "e1")]

    def fake_list_new(conf, bucket, prefix, page_size, stop_event):
        time.sleep(0.002)
        return {f"{prefix}f.bin": 100}, 100

    monkeypatch.setattr(dsd, "_list_old_prefix", fake_list_old)
    monkeypatch.setattr(dsd, "_list_new_prefix", fake_list_new)

    completed: dict[str, dict] = {}
    ckpt = tmp_path / "ckpt.jsonl"
    failed, metrics, interrupted = dsd.run_decoupled_scan(
        old_conf=_make_conf("http://old.local"),
        new_conf=_make_conf("http://new.local"),
        bucket="sync-data",
        pending_tasks=tasks,
        old_workers=2,
        new_workers=6,
        window_size=window_size,
        old_page_size=800,
        new_page_size=1000,
        include_mismatch=False,
        ckpt_path=str(ckpt),
        completed_map=completed,
    )

    assert not interrupted
    assert failed == []
    assert len(completed) == 20
    assert metrics.peak_inflight <= window_size
    assert metrics.backpressure_hits > 0
    assert metrics.peak_new_ahead > 0


def test_compute_diff_missing_and_size_mismatch() -> None:
    old_objs = [
        ("p/ok.bin", 100, "2026-01-01T00:00:00+00:00", "e1"),
        ("p/missing.bin", 200, "2026-01-01T00:01:00+00:00", "e2"),
        ("p/diff.bin", 300, "2026-01-01T00:02:00+00:00", "e3"),
    ]
    new_index = {"p/ok.bin": 100, "p/diff.bin": 250}

    res_no_mm = dsd.compute_diff("p/", "p/", old_objs, new_index, 350, include_mismatch=False)
    assert res_no_mm["old_count"] == 3
    assert res_no_mm["old_size"] == 600
    assert res_no_mm["new_count"] == 2
    assert res_no_mm["new_size"] == 350
    assert res_no_mm["missing_count"] == 1
    assert res_no_mm["missing_size"] == 200
    assert res_no_mm["mismatch_count"] == 1
    assert res_no_mm["mismatch_size"] == 300
    assert len(res_no_mm["rows"]) == 1
    assert res_no_mm["rows"][0][0] == "p/missing.bin"
    assert res_no_mm["rows"][0][5] == "missing"

    res_with_mm = dsd.compute_diff("p/", "p/", old_objs, new_index, 350, include_mismatch=True)
    assert len(res_with_mm["rows"]) == 2
    assert res_with_mm["rows"][1][0] == "p/diff.bin"
    assert res_with_mm["rows"][1][5] == "size_mismatch(new=250)"


def test_mixed_directory_direct_files_not_missed(monkeypatch: pytest.MonkeyPatch) -> None:
    """Mixed prefix with both hourly subdirs and direct files must retain direct files."""
    old_client = FakeS3Client([
        _s3_obj("2026-01-01/", 0),  # pseudo dir marker (must be ignored)
        _s3_obj("2026-01-01/manifest.json", 512),
        _s3_obj("2026-01-01/00/part1.parquet", 1024),
        _s3_obj("2026-01-01/01/part2.parquet", 2048),
    ])
    new_client = FakeS3Client([
        _s3_obj("2026-01-01/00/part1.parquet", 1024),
        _s3_obj("2026-01-01/01/part2.parquet", 2048),
    ])

    monkeypatch.setattr(dsd, "get_thread_client", lambda attr, conf, read_timeout=120: old_client)

    tasks, direct_level_objs = dsd.expand_to_subtasks(
        _make_conf("http://old.local"),
        "sync-data",
        ["2026-01-01/"],
        workers=2,
        split_sub=True,
    )

    assert tasks == [("2026-01-01/00/", "2026-01-01/"), ("2026-01-01/01/", "2026-01-01/")]
    assert len(direct_level_objs) == 1
    top_p, d_objs = direct_level_objs[0]
    assert top_p == "2026-01-01/"
    assert [o["Key"] for o in d_objs] == ["2026-01-01/manifest.json"]

    _, new_d_objs = dsd.list_one_level(new_client, "sync-data", prefix=top_p)
    buf = io.StringIO()
    writer = csv.writer(buf)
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

    dsd._diff_direct_objects(top_p, d_objs, new_d_objs, False, writer, totals, top_agg)
    assert totals["missing_count"] == 1
    assert totals["missing_size"] == 512
    assert "2026-01-01/manifest.json" in buf.getvalue()


def test_checkpoint_resume_and_corrupted_line_tolerance(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    ckpt = tmp_path / "checkpoint.jsonl"
    valid_rec_1 = {
        "task_prefix": "2026-01-01/00/",
        "top_prefix": "2026-01-01/",
        "status": "ok",
        "old_count": 1, "old_size": 10,
        "new_count": 1, "new_size": 10,
        "missing_count": 0, "missing_size": 0,
        "mismatch_count": 0, "mismatch_size": 0,
        "rows": [],
    }
    valid_rec_2 = {
        **valid_rec_1,
        "task_prefix": "2026-01-01/01/",
    }
    non_ok_rec = {
        **valid_rec_1,
        "task_prefix": "2026-01-01/02/",
        "status": "failed",
    }

    ckpt.write_text(
        "\n".join([
            json.dumps(valid_rec_1),
            "",
            '{"task_prefix": "truncated_crash_line',
            json.dumps(non_ok_rec),
            json.dumps(valid_rec_2),
        ]) + "\n",
        encoding="utf-8",
    )

    loaded = dsd.load_checkpoint(str(ckpt))
    assert sorted(loaded.keys()) == ["2026-01-01/00/", "2026-01-01/01/"]

    all_tasks = [
        ("2026-01-01/00/", "2026-01-01/"),
        ("2026-01-01/01/", "2026-01-01/"),
        ("2026-01-01/02/", "2026-01-01/"),
        ("2026-01-01/03/", "2026-01-01/"),
    ]
    pending = [(tp, top) for tp, top in all_tasks if tp not in loaded]
    assert [tp for tp, _ in pending] == ["2026-01-01/02/", "2026-01-01/03/"]

    scanned_old: list[str] = []

    def fake_old(conf, bucket, prefix, page_size, stop_event):
        scanned_old.append(prefix)
        return [(f"{prefix}x.bin", 20, "2026-01-01T00:00:00+00:00", "ex")]

    def fake_new(conf, bucket, prefix, page_size, stop_event):
        return {f"{prefix}x.bin": 20}, 20

    monkeypatch.setattr(dsd, "_list_old_prefix", fake_old)
    monkeypatch.setattr(dsd, "_list_new_prefix", fake_new)

    failed, _, _ = dsd.run_decoupled_scan(
        old_conf=_make_conf("http://old.local"),
        new_conf=_make_conf("http://new.local"),
        bucket="sync-data",
        pending_tasks=pending,
        old_workers=2,
        new_workers=2,
        window_size=4,
        old_page_size=800,
        new_page_size=1000,
        include_mismatch=False,
        ckpt_path=str(ckpt),
        completed_map=loaded,
    )

    assert failed == []
    assert sorted(scanned_old) == ["2026-01-01/02/", "2026-01-01/03/"]
    assert len(dsd.load_checkpoint(str(ckpt))) == 4


def test_single_side_failure_isolation(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    tasks = [
        ("2026-01-01/00/", "2026-01-01/"),
        ("2026-01-01/01/", "2026-01-01/"),
        ("2026-01-01/02/", "2026-01-01/"),
    ]

    def fake_old(conf, bucket, prefix, page_size, stop_event):
        return [(f"{prefix}ok.bin", 50, "2026-01-01T00:00:00+00:00", "e1")]

    def fake_new(conf, bucket, prefix, page_size, stop_event):
        if prefix == "2026-01-01/01/":
            raise RuntimeError("ceph read timeout")
        return {f"{prefix}ok.bin": 50}, 50

    monkeypatch.setattr(dsd, "_list_old_prefix", fake_old)
    monkeypatch.setattr(dsd, "_list_new_prefix", fake_new)

    completed: dict[str, dict] = {}
    ckpt = tmp_path / "ckpt.jsonl"
    failed, _, interrupted = dsd.run_decoupled_scan(
        old_conf=_make_conf("http://old.local"),
        new_conf=_make_conf("http://new.local"),
        bucket="sync-data",
        pending_tasks=tasks,
        old_workers=2,
        new_workers=2,
        window_size=6,
        old_page_size=800,
        new_page_size=1000,
        include_mismatch=False,
        ckpt_path=str(ckpt),
        completed_map=completed,
    )

    assert not interrupted
    assert len(failed) == 1
    assert failed[0][0] == "2026-01-01/01/"
    assert "dst:ceph read timeout" in failed[0][2]
    assert sorted(completed.keys()) == ["2026-01-01/00/", "2026-01-01/02/"]
    assert sorted(dsd.load_checkpoint(str(ckpt)).keys()) == ["2026-01-01/00/", "2026-01-01/02/"]


def test_e2e_cli_outputs_and_staging_breakdown(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    old_client = FakeS3Client([
        _s3_obj("README.txt", 128),
        _s3_obj("2026-01-01/", 0),
        _s3_obj("2026-01-01/manifest.json", 512),
        _s3_obj("2026-01-01/00/match.bin", 100),
        _s3_obj("2026-01-01/00/miss.bin", 200),
        _s3_obj("2026-01-01/00/mismatch.bin", 300),
        _s3_obj("2026-01-01/01/ok.bin", 400),
        _s3_obj("staging/tmp.bin", 1024),
    ])
    new_client = FakeS3Client([
        _s3_obj("2026-01-01/00/match.bin", 100),
        _s3_obj("2026-01-01/00/mismatch.bin", 299),
        _s3_obj("2026-01-01/01/ok.bin", 400),
        _s3_obj("2026-02-01/00/new_only.bin", 9999),
    ])

    def fake_create(conf, read_timeout=120):
        return old_client if "old" in conf.endpoint_url else new_client

    monkeypatch.setattr(dsd, "create_s3_client", fake_create)
    monkeypatch.setattr(
        dsd,
        "get_thread_client",
        lambda attr, conf, read_timeout=120: old_client if "old" in conf.endpoint_url else new_client,
    )

    monkeypatch.setenv("S3_BUCKET", "sync-data")
    monkeypatch.setenv("OLD_S3_ENDPOINT", "http://old-minio.example.local")
    monkeypatch.setenv("OLD_S3_ACCESS_KEY", "dummy-old-ak")
    monkeypatch.setenv("OLD_S3_SECRET_KEY", "dummy-old-sk")
    monkeypatch.setenv("NEW_S3_ENDPOINT", "http://new-ceph.example.local")
    monkeypatch.setenv("NEW_S3_ACCESS_KEY", "dummy-new-ak")
    monkeypatch.setenv("NEW_S3_SECRET_KEY", "dummy-new-sk")

    ckpt = tmp_path / "checkpoint.jsonl"
    out_csv = tmp_path / "missing.csv"
    sum_csv = tmp_path / "summary.csv"

    monkeypatch.setattr(
        sys,
        "argv",
        [
            "diff_sync_data.py",
            "--workers", "2",
            "--new-workers", "4",
            "--window-size", "8",
            "--include-mismatch",
            "--checkpoint", str(ckpt),
            "--output", str(out_csv),
            "--summary-output", str(sum_csv),
        ],
    )

    dsd.main()

    stdout = capsys.readouterr().out
    assert "其中 staging/" in stdout
    assert "剔除 staging/" in stdout
    assert "并发与背压观测" in stdout
    assert "在途窗口状态" in stdout

    assert ckpt.exists()
    assert out_csv.exists()
    assert sum_csv.exists()

    with out_csv.open(encoding="utf-8-sig", newline="") as f:
        rows = list(csv.DictReader(f))
    keys = {r["key"]: r["diff_type"] for r in rows}
    assert keys == {
        "README.txt": "missing",
        "2026-01-01/manifest.json": "missing",
        "2026-01-01/00/miss.bin": "missing",
        "2026-01-01/00/mismatch.bin": "size_mismatch(new=299)",
        "staging/tmp.bin": "missing",
    }

    with sum_csv.open(encoding="utf-8-sig", newline="") as f:
        summary_rows = {r["prefix"]: r for r in csv.DictReader(f)}
    # Target-only top prefix 2026-02-01/ must be pruned by default.
    assert "2026-02-01/" not in summary_rows
    assert set(summary_rows.keys()) == {"(root)", "2026-01-01/", "staging/"}
    assert summary_rows["2026-01-01/"]["missing_files"] == "2"
    assert summary_rows["2026-01-01/"]["mismatch_files"] == "1"
    assert summary_rows["staging/"]["missing_files"] == "1"


def test_checkpoint_identity_rejects_mismatched_config_or_run_id(tmp_path: Path) -> None:
    """Resuming must reject bucket/endpoint/split_sub/cutoff/run_id mismatches unless forced."""
    ckpt = tmp_path / "checkpoint.jsonl"
    base_id = dsd.CheckpointIdentity(
        bucket="sync-data",
        source_endpoint="http://old-minio.local:9000/",
        target_endpoint="http://new-ceph.local:80/",
        split_sub=True,
        include_mismatch=False,
        cutoff_before="2026-01-01T10:00:00+00:00",
    )
    dsd.write_checkpoint_meta(str(ckpt), run_id="20260101-wave1", identity=base_id)
    task_rec = {
        "record_type": "task",
        "run_id": "20260101-wave1",
        "config_fingerprint": base_id.fingerprint,
        "bucket": "sync-data",
        "source": "http://old-minio.local:9000",
        "target": "http://new-ceph.local:80",
        "task_prefix": "2026-01-01/00/",
        "top_prefix": "2026-01-01/",
        "status": "ok",
        "old_count": 1, "old_size": 10,
        "new_count": 1, "new_size": 10,
        "missing_count": 0, "missing_size": 0,
        "mismatch_count": 0, "mismatch_size": 0,
        "rows": [],
    }
    with ckpt.open("a", encoding="utf-8") as f:
        f.write(json.dumps(task_rec) + "\n")

    # Matching config (even with normalized case / trailing slash differences) succeeds.
    equiv_id = dsd.CheckpointIdentity(
        bucket="sync-data",
        source_endpoint="HTTP://OLD-MINIO.LOCAL:9000",
        target_endpoint="http://new-ceph.local:80",
        split_sub=True,
        include_mismatch=False,
        cutoff_before="2026-01-01T10:00:00+00:00",
    )
    loaded = dsd.load_checkpoint(str(ckpt), expected_identity=equiv_id)
    assert list(loaded.keys()) == ["2026-01-01/00/"]
    assert dsd.resolve_checkpoint_run_id(str(ckpt), equiv_id) == "20260101-wave1"

    # Changing bucket, endpoint, split_sub, or cutoff_before must raise CheckpointMismatchError.
    for bad_id in (
        dsd.CheckpointIdentity("other-bkt", equiv_id.source_endpoint, equiv_id.target_endpoint, True, False, equiv_id.cutoff_before),
        dsd.CheckpointIdentity("sync-data", "http://other-minio:9000", equiv_id.target_endpoint, True, False, equiv_id.cutoff_before),
        dsd.CheckpointIdentity("sync-data", equiv_id.source_endpoint, equiv_id.target_endpoint, False, False, equiv_id.cutoff_before),
        dsd.CheckpointIdentity("sync-data", equiv_id.source_endpoint, equiv_id.target_endpoint, True, False, ""),
    ):
        with pytest.raises(dsd.CheckpointMismatchError):
            dsd.load_checkpoint(str(ckpt), expected_identity=bad_id)

    # Explicit migration version / run_id mismatch must also be rejected.
    with pytest.raises(dsd.CheckpointMismatchError):
        dsd.load_checkpoint(str(ckpt), expected_identity=equiv_id, explicit_run_id="20260102-wave2")

    # force_resume=True explicitly overrides validation when operator confirms equivalence.
    forced = dsd.load_checkpoint(
        str(ckpt),
        expected_identity=dsd.CheckpointIdentity("sync-data", "http://vip-minio:9000", equiv_id.target_endpoint, True, False, equiv_id.cutoff_before),
        force_resume=True,
    )
    assert list(forced.keys()) == ["2026-01-01/00/"]


def test_parse_cutoff_time_requires_timezone() -> None:
    assert dsd.parse_cutoff_time("") is None
    dt_z = dsd.parse_cutoff_time("2026-12-31T00:00:00Z")
    dt_cn = dsd.parse_cutoff_time("2026-12-31T08:00:00+08:00")
    assert dt_z == dt_cn == datetime(2026, 12, 31, 0, 0, 0, tzinfo=timezone.utc)

    with pytest.raises(ValueError, match="缺少时区信息"):
        dsd.parse_cutoff_time("2026-12-31T00:00:00")
    with pytest.raises(ValueError, match="无效的 --before"):
        dsd.parse_cutoff_time("not-a-date")


def test_cutoff_before_filters_post_watermark_writes_e2e(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    """Objects written after --before cutoff must not cause false-positive missing diffs."""
    t_before = datetime(2026, 1, 1, 10, 0, 0, tzinfo=timezone.utc)
    t_after = datetime(2026, 1, 1, 10, 5, 0, tzinfo=timezone.utc)

    def _obj_at(key: str, size: int, ts: datetime) -> dict[str, Any]:
        return {"Key": key, "Size": size, "LastModified": ts, "ETag": '"e1"'}

    old_client = FakeS3Client([
        _obj_at("root_early_miss.txt", 64, t_before),
        _obj_at("root_late_new.txt", 64, t_after),
        _obj_at("2026-01-01/direct_late.json", 128, t_after),
        _obj_at("2026-01-01/00/synced.bin", 100, t_before),
        _obj_at("2026-01-01/00/real_miss.bin", 200, t_before),
        _obj_at("2026-01-01/00/in_flight_upload.bin", 999, t_after),
    ])
    new_client = FakeS3Client([
        _obj_at("2026-01-01/00/synced.bin", 100, t_before),
        _obj_at("2026-01-01/00/target_late_extra.bin", 888, t_after),
    ])

    monkeypatch.setattr(
        dsd,
        "create_s3_client",
        lambda conf, read_timeout=120: old_client if "old" in conf.endpoint_url else new_client,
    )
    monkeypatch.setattr(
        dsd,
        "get_thread_client",
        lambda attr, conf, read_timeout=120: old_client if "old" in conf.endpoint_url else new_client,
    )

    monkeypatch.setenv("S3_BUCKET", "sync-data")
    monkeypatch.setenv("OLD_S3_ENDPOINT", "http://old-minio.example.local")
    monkeypatch.setenv("OLD_S3_ACCESS_KEY", "dummy-old-ak")
    monkeypatch.setenv("OLD_S3_SECRET_KEY", "dummy-old-sk")
    monkeypatch.setenv("NEW_S3_ENDPOINT", "http://new-ceph.example.local")
    monkeypatch.setenv("NEW_S3_ACCESS_KEY", "dummy-new-ak")
    monkeypatch.setenv("NEW_S3_SECRET_KEY", "dummy-new-sk")

    ckpt = tmp_path / "checkpoint.jsonl"
    out_csv = tmp_path / "missing.csv"
    sum_csv = tmp_path / "summary.csv"

    monkeypatch.setattr(
        sys,
        "argv",
        [
            "diff_sync_data.py",
            "--workers", "2",
            "--new-workers", "4",
            "--before", "2026-01-01T10:02:00Z",
            "--run-id", "20260101-cutover-01",
            "--checkpoint", str(ckpt),
            "--output", str(out_csv),
            "--summary-output", str(sum_csv),
        ],
    )

    dsd.main()
    stdout = capsys.readouterr().out
    assert "20260101-cutover-01" in stdout
    assert "截止时间水位线" in stdout

    with out_csv.open(encoding="utf-8-sig", newline="") as f:
        missing_keys = [r["key"] for r in csv.DictReader(f)]
    assert sorted(missing_keys) == ["2026-01-01/00/real_miss.bin", "root_early_miss.txt"]

    ckpt_records = [json.loads(line) for line in ckpt.read_text(encoding="utf-8").splitlines() if line.strip()]
    assert ckpt_records[0]["record_type"] == "meta"
    assert ckpt_records[0]["run_id"] == "20260101-cutover-01"
    assert ckpt_records[0]["cutoff_before"] == "2026-01-01T10:02:00+00:00"
    assert ckpt_records[1]["record_type"] == "task"
    assert ckpt_records[1]["run_id"] == "20260101-cutover-01"
    assert ckpt_records[1]["bucket"] == "sync-data"

