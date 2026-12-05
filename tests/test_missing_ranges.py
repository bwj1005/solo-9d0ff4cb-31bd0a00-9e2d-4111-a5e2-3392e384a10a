"""稀疏行号大缺口与缺行续查的端到端测试。

覆盖任务要求：
* 缺行 <= 128：``missing_lines`` 逐行照常返回、不给出续查入口（边界 128/129）
* 缺行 > 128：快照只给 ``missing_count`` 与自描述续查入口，绝不逐行展开
* 续查按行号游标分页列出"缺行连续区间"的起止行
* 补交后待补项消失 / 缺行有变：旧入口返回 409 + refresh_required，
  即使期间没有人调用过 /snapshot（续查接口直接用当前原文重算比对）
* 其他启动的写入（含并发）不影响目标续查
"""

import concurrent.futures
import time

from conftest import traceback_lines

HEADER = "Traceback (most recent call last):"
FRAME = '  File "/srv/sparse.py", line 7, in job'


def _post(client, batch_id, mapping):
    return client.post(
        "/logs/batches",
        json={
            "batch_id": batch_id,
            "lines": [
                {"run_id": run, "line_no": no, "content": text}
                for (run, no), text in mapping.items()
            ],
        },
    )


def _pending(client, run_id, start_line=1):
    snap = client.get("/snapshot", params={"run_id": run_id}).json()
    items = [p for p in snap["pending"] if p["start_line"] == start_line]
    assert len(items) == 1, snap["pending"]
    return snap, items[0]


def _sparse_terminal_mapping(run_id, terminal_no, frame_text=FRAME):
    """只收到 3 行：头 L1、帧 L2、异常末行 L terminal_no；中间全缺。"""
    return {
        (run_id, 1): HEADER,
        (run_id, 2): frame_text,
        (run_id, terminal_no): "ValueError: sparse boom",
    }


def _fill_interval_mapping(run_id, lo, hi, indent="    "):
    """模拟采集端按区间补传：区间内每行给一条缩进上下文（不闭合候选）。"""
    return {
        (run_id, no): f"{indent}context line {no}" for no in range(lo, hi + 1)
    }


# ---------------------------------------------------------------------------
# 解析器纯函数层
# ---------------------------------------------------------------------------


def test_parser_threshold_boundary_128_vs_129():
    from app.parser import parse_lines

    # 缺行恰为 128：[3, 130]，末行在 131
    lines_128 = {
        1: HEADER,
        2: FRAME,
        131: "ValueError: at-128",
    }
    p128 = parse_lines(lines_128)["pending"][0]
    assert p128["missing_count"] == 128
    assert p128["missing_lines"] == list(range(3, 131))
    assert p128["missing_ranges"] == [{"start_line": 3, "end_line": 130}]

    # 缺行 129：[3, 131]，末行在 132 -> 不展开逐行列表
    lines_129 = {
        1: HEADER,
        2: FRAME,
        132: "ValueError: at-129",
    }
    p129 = parse_lines(lines_129)["pending"][0]
    assert p129["missing_count"] == 129
    assert p129["missing_lines"] is None
    assert p129["missing_ranges"] == [{"start_line": 3, "end_line": 131}]


def test_parser_huge_gap_does_not_walk_the_gap():
    """十亿级跨度、只收 3 行：瞬间得到一个紧凑区间，不分配十亿个 int。"""
    from app.parser import parse_lines

    huge = 1_000_000_000
    lines = {1: HEADER, 2: FRAME, huge: "ValueError: huge"}
    t0 = time.perf_counter()
    result = parse_lines(lines)
    elapsed = time.perf_counter() - t0
    pending = result["pending"][0]
    assert elapsed < 1.0, elapsed
    assert pending["missing_count"] == huge - 3
    assert pending["missing_lines"] is None
    assert pending["missing_ranges"] == [
        {"start_line": 3, "end_line": huge - 1}
    ]


# ---------------------------------------------------------------------------
# 快照契约：小缺口照旧，大缺口给总数 + 入口
# ---------------------------------------------------------------------------


def test_snapshot_small_gap_still_returns_missing_lines(client):
    mapping = _sparse_terminal_mapping("run-small", terminal_no=131)
    assert _post(client, "b", mapping).json()["inserted"] == 3

    snap, p = _pending(client, "run-small")
    assert p["missing_count"] == 128
    assert p["missing_lines"] == list(range(3, 131))
    assert p["missing_continuation"] is None
    assert snap["snapshot"]["missing_lines_threshold"] == 128


def test_snapshot_large_sparse_gap_is_compact_and_self_describing(client):
    terminal = 400  # 缺 397 行，一个区间 [3, 399]
    _post(client, "b", _sparse_terminal_mapping("run-big", terminal))

    resp = client.get("/snapshot")
    assert resp.status_code == 200
    # 旧实现这里会是 ~3KB/千行 的巨大 JSON；397 缺行的新快照应只有数百字节
    assert len(resp.content) < 6_000
    snap = resp.json()
    assert snap["snapshot"]["total_pending"] == 1
    p = snap["pending"][0]
    assert p["run_id"] == "run-big"
    assert p["reason"] == "missing_lines"
    assert p["missing_lines"] is None
    assert p["missing_count"] == 397
    assert p["missing_interval_count"] == 1
    entry = p["missing_continuation"]
    assert entry["method"] == "GET"
    assert entry["cursor_param"] == "after_line"
    assert entry["path"] == "/pending/run-big/1/missing-ranges"
    assert entry["url"].startswith(entry["path"] + "?")
    assert entry["default_limit"] == 100 and entry["max_limit"] == 500

    # 直接跟随入口首页
    page_resp = client.get(entry["url"])
    assert page_resp.status_code == 200
    page = page_resp.json()
    assert page["missing_count"] == 397
    assert page["ranges"] == [
        {"start_line": 3, "end_line": 399, "missing_line_count": 397}
    ]
    assert page["page"]["has_more"] is False
    assert page["page"]["next_after_line"] is None


def test_snapshot_two_million_gap_response_stays_tiny(client):
    """回归基线 OOM 场景：200 万跨度的快照/续查响应都必须是 KB 级。"""
    huge = 2_000_000
    _post(client, "b", _sparse_terminal_mapping("run-huge2m", huge))

    t0 = time.perf_counter()
    resp = client.get("/snapshot")
    snap_dt = time.perf_counter() - t0
    assert resp.status_code == 200
    assert len(resp.content) < 20_000  # 修复前为 14.9 MiB
    assert snap_dt < 2.0

    p = resp.json()["pending"][0]
    assert p["missing_count"] == huge - 3
    entry_path = p["missing_continuation"]["path"]

    t0 = time.perf_counter()
    pr = client.get(entry_path)
    page_dt = time.perf_counter() - t0
    assert pr.status_code == 200
    assert len(pr.content) < 5_000
    assert page_dt < 1.0
    assert pr.json()["ranges"] == [
        {"start_line": 3, "end_line": huge - 1, "missing_line_count": huge - 3}
    ]


def test_awaiting_terminal_huge_gap_also_compact(client):
    """等末行场景同样可能因最后已收行号巨大而炸开。"""
    run = "run-await-huge"
    _post(client, "b", {
        (run, 1): HEADER,
        (run, 1_000_000): '  File "/srv/wait.py", line 1, in wait',
    })
    _, p = _pending(client, run)
    assert p["awaiting_terminal"] is True
    assert p["reason"] == "awaiting_terminal"
    assert p["missing_count"] == 999_998
    assert p["missing_lines"] is None
    page = client.get(p["missing_continuation"]["path"]).json()
    assert page["ranges"] == [
        {"start_line": 2, "end_line": 999_999, "missing_line_count": 999_998}
    ]

    # 补交合法末行后，候选转为 missing_lines 原因且区间不变 -> 旧入口过期
    _post(client, "b2", {(run, 1_000_001): "RuntimeError: late"})
    stale = client.get(p["missing_continuation"]["path"])
    assert stale.status_code == 409
    body = stale.json()
    assert body["refresh_required"] is True
    assert body["code"] == "missing_changed"


# ---------------------------------------------------------------------------
# 续查分页：按行号游标列出区间起止
# ---------------------------------------------------------------------------


def _many_intervals_mapping(run_id, intervals=250):
    """250 个长度为 1 的缺号区间：缺奇数行 3..501，已收偶数行 2..500。"""
    mapping = {(run_id, 1): HEADER, (run_id, 2): FRAME}
    missing_odds = []
    for k in range(1, intervals + 1):
        even = 2 * k
        odd = 2 * k + 1
        missing_odds.append(odd)
        if even >= 4:
            mapping[(run_id, even)] = f"    context line {even}"
    terminal = 2 * intervals + 2  # 502
    mapping[(run_id, terminal)] = "ValueError: paged"
    return mapping, missing_odds, terminal


def test_continuation_paginates_intervals_by_line_cursor(client):
    run = "run-paged"
    mapping, odds, terminal = _many_intervals_mapping(run, 250)
    _post(client, "b", mapping)
    _, p = _pending(client, run)
    assert p["missing_count"] == 250
    assert p["missing_interval_count"] == 250
    path = p["missing_continuation"]["path"]

    collected: list[tuple[int, int]] = []
    cursor = 0
    pages = 0
    while True:
        resp = client.get(path, params={"after_line": cursor, "limit": 50})
        assert resp.status_code == 200
        page = resp.json()
        pages += 1
        assert page["page"]["limit"] == 50
        assert len(page["ranges"]) <= 50
        for r in page["ranges"]:
            assert r["start_line"] == r["end_line"]
            assert r["missing_line_count"] == 1
            collected.append((r["start_line"], r["end_line"]))
        if page["page"]["has_more"]:
            assert page["page"]["next_after_line"] == page["ranges"][-1]["end_line"]
            cursor = page["page"]["next_after_line"]
        else:
            assert page["page"]["next_after_line"] is None
            break

    assert pages == 5
    assert collected == [(o, o) for o in odds]
    # 翻完后再用末尾游标查：空页但总数不变
    tail = client.get(path, params={"after_line": odds[-1], "limit": 50}).json()
    assert tail["ranges"] == []
    assert tail["page"]["has_more"] is False
    assert tail["missing_count"] == 250


def test_continuation_rejects_bad_pagination_params_and_unknown_run(client):
    _post(client, "b", _sparse_terminal_mapping("run-valid", 400))
    _, p = _pending(client, "run-valid")
    path = p["missing_continuation"]["path"]

    assert client.get(path, params={"limit": 0}).status_code == 422
    assert client.get(path, params={"limit": 501}).status_code == 422
    assert client.get(path, params={"after_line": -1}).status_code == 422
    assert client.get("/pending/ghost/1/missing-ranges").status_code == 404
    assert client.get("/pending/run-valid/0/missing-ranges").status_code == 422


# ---------------------------------------------------------------------------
# 补交后的旧入口时效：消失 / 有变 -> 提示重查快照（无需先查快照）
# ---------------------------------------------------------------------------


def test_old_entry_after_full_retransmission_signals_resnapshot(client):
    run = "run-refill-all"
    _post(client, "b", _sparse_terminal_mapping(run, 400))  # 缺 [3,399]
    _, p = _pending(client, run)
    path = p["missing_continuation"]["path"]

    page = client.get(path).json()
    assert page["ranges"] == [
        {"start_line": 3, "end_line": 399, "missing_line_count": 397}
    ]

    # 采集端按区间补传全部缺行（此时还没有人再调 /snapshot）
    refill = _fill_interval_mapping(run, 3, 399)
    r = _post(client, "refill-batch", refill)
    assert r.json()["inserted"] == 397

    stale_resp = client.get(path)
    assert stale_resp.status_code == 409
    stale = stale_resp.json()
    assert stale["refresh_required"] is True
    assert stale["stale"] is True
    assert stale["code"] == "pending_gone"
    assert stale["reason"] == "pending_gone"
    assert stale["snapshot_path"] == f"/snapshot?run_id={run}"
    assert "/snapshot" in stale["message"]

    # 重查快照：待补项消失，堆栈自动成组
    snap = client.get("/snapshot", params={"run_id": run}).json()
    assert snap["snapshot"]["total_pending"] == 0
    assert snap["snapshot"]["total_stacks"] == 1
    key = ("ValueError", "/srv/sparse.py", 7)
    assert {
        (g["exception_type"], g["last_file"], g["last_line"]): g
        for g in snap["groups"]
    }[key]["stack_count"] == 1

    # 快照重建后旧入口仍然明确提示（此时 pending 行已被快照删除）
    again = client.get(path)
    assert again.status_code == 409
    assert again.json()["code"] == "pending_gone"


def test_old_entry_after_partial_retransmission_shows_changed_then_new_entry(client):
    run = "run-refill-part"
    _post(client, "b", _sparse_terminal_mapping(run, 400))
    _, p = _pending(client, run)
    path = p["missing_continuation"]["path"]

    # 只补交 [3,100] 共 98 行；剩余 [101,399] = 299 行，待补项仍在
    _post(client, "refill-part", _fill_interval_mapping(run, 3, 100))

    stale_resp = client.get(path)
    assert stale_resp.status_code == 409
    stale = stale_resp.json()
    assert stale["refresh_required"] is True
    assert stale["code"] == "missing_changed"
    assert stale["current"]["missing_count"] == 299
    assert stale["current"]["ranges"] == [
        {"start_line": 101, "end_line": 399}
    ]

    # 值班员按提示重查快照：拿到新总数（入口路径不变，但服务端视图已刷新）
    snap = client.get("/snapshot", params={"run_id": run}).json()
    new_p = snap["pending"][0]
    assert new_p["missing_count"] == 299
    assert new_p["missing_continuation"]["path"] == path

    page = client.get(path).json()
    assert page["missing_count"] == 299
    assert page["ranges"] == [
        {"start_line": 101, "end_line": 399, "missing_line_count": 299}
    ]

    # 补齐剩余区间 -> 旧（当前）入口再次提示消失 -> 成组
    _post(client, "refill-rest", _fill_interval_mapping(run, 101, 399))
    assert client.get(path).status_code == 409
    snap = client.get("/snapshot", params={"run_id": run}).json()
    assert snap["snapshot"]["total_pending"] == 0
    assert snap["snapshot"]["total_stacks"] == 1


# ---------------------------------------------------------------------------
# 其他启动的写入不影响续查
# ---------------------------------------------------------------------------


def test_other_runs_writes_do_not_affect_continuation(client):
    target = "run-target-iso"
    _post(client, "b", _sparse_terminal_mapping(target, 400))
    _, p = _pending(client, target)
    path = p["missing_continuation"]["path"]
    assert client.get(path).json()["ranges"][0]["end_line"] == 399

    # 其他启动各提交完整堆栈（置 dirty 但不查快照），目标入口结果不变
    for n in range(5):
        lines = traceback_lines(1, "ValueError", f"other-{n}",
                                 f"/srv/other-{n}.py", n + 1)
        mapping = {
            (f"run-other-{n}", no): text for no, text in lines.items()
        }
        assert _post(client, f"other-b-{n}", mapping).json()["inserted"] == 4

    page = client.get(path, params={"after_line": 0, "limit": 10}).json()
    assert page["ranges"] == [
        {"start_line": 3, "end_line": 399, "missing_line_count": 397}
    ]

    # 并发：其他启动持续写入 + 多个线程反复翻目标入口，不应有 500/串页
    def writer(n):
        lines = traceback_lines(1, "RuntimeError", f"cw-{n}",
                                f"/srv/cw-{n}.py", 100 + n)
        mapping = {
            (f"run-cw-{n}", no): text for no, text in lines.items()
        }
        return _post(client, f"cw-b-{n}", mapping).status_code

    def reader(_):
        for _ in range(6):
            r = client.get(path, params={"after_line": 0, "limit": 50})
            assert r.status_code == 200
            body = r.json()
            assert body["run_id"] == target
            assert body["ranges"] == [
                {"start_line": 3, "end_line": 399, "missing_line_count": 397}
            ]
        return True

    with concurrent.futures.ThreadPoolExecutor(max_workers=10) as pool:
        wf = [pool.submit(writer, n) for n in range(6)]
        rf = [pool.submit(reader, i) for i in range(4)]
        assert [f.result() for f in wf] == [200] * 6
        assert all(f.result() for f in rf)

    # 最终快照：目标仍是待补（无人补它的缺行），其他启动全部成组
    snap = client.get("/snapshot").json()
    target_pending = [x for x in snap["pending"] if x["run_id"] == target]
    assert len(target_pending) == 1
    assert target_pending[0]["missing_count"] == 397
    assert snap["snapshot"]["total_stacks"] == 11  # 5 个 other + 6 个 cw
