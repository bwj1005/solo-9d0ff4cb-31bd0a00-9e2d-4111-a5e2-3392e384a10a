"""交付前自测脚本：对运行中的服务验证"稀疏日志 + 补交后的续查"。

用法：
    python scripts/verify_sparse.py [base_url]

默认打 http://127.0.0.1:8000（与 Docker Compose / uvicorn 启动端口一致）。
全部断言通过时退出码 0，并打印实测的响应体积/耗时；任一失败退出码 1。

覆盖：
  A. 200 万跨度、只收 3 行的稀疏日志：/snapshot 不再逐行展开，
     只给 missing_count + 续查入口；续查返回单个区间 [3, H-1]，响应 KB 级。
  B. 397 缺行（>128）：续查拿到区间 [3,399] -> 采集端按区间全额补交 ->
     旧入口（期间未重查快照）返回 409 refresh_required/pending_gone ->
     重查 /snapshot 后待补消失、自动成组。
  C. 部分补交 [3,100] -> 旧入口 409 missing_changed 且 current 给出
     新区间 [101,399] -> 重查快照后同一路径返回新分页。
"""

from __future__ import annotations

import json
import sys
import time
import urllib.error
import urllib.request

BASE = sys.argv[1] if len(sys.argv) > 1 else "http://127.0.0.1:8000"
TAG = str(int(time.time()))


def request(method: str, path: str, payload=None):
    data = json.dumps(payload).encode() if payload is not None else None
    req = urllib.request.Request(
        BASE + path, data=data, method=method,
        headers={"Content-Type": "application/json"},
    )
    t0 = time.perf_counter()
    try:
        with urllib.request.urlopen(req, timeout=60) as resp:
            raw = resp.read()
            status = resp.status
    except urllib.error.HTTPError as exc:
        raw = exc.read()
        status = exc.code
    dt = time.perf_counter() - t0
    return status, raw, dt, json.loads(raw.decode()) if raw else None


def post_batch(batch_id: str, lines: list[dict]) -> dict:
    status, _, _, body = request("POST", "/logs/batches",
                                 {"batch_id": batch_id, "lines": lines})
    assert status == 200, (status, body)
    return body


def line(run_id: str, no: int, content: str) -> dict:
    return {"run_id": run_id, "line_no": no, "content": content}


HEADER = "Traceback (most recent call last):"
FRAME = '  File "/srv/verify-sparse.py", line 7, in job'

failures: list[str] = []


def check(name: str, condition: bool, detail: str = "") -> None:
    mark = "PASS" if condition else "FAIL"
    print(f"[{mark}] {name}" + (f" -- {detail}" if detail else ""))
    if not condition:
        failures.append(name)


def case_a_huge_gap() -> None:
    print("\n=== A. 稀疏大缺口（2,000,000 跨度，仅 3 行已收）===")
    run = f"verify-huge-{TAG}"
    huge = 2_000_000
    post_batch(f"a-batch-{TAG}", [
        line(run, 1, HEADER),
        line(run, 2, FRAME),
        line(run, huge, "ValueError: huge sparse boom"),
    ])

    status, raw, dt, snap = request("GET", "/snapshot")
    p = next(x for x in snap["pending"] if x["run_id"] == run)
    print(f"  /snapshot: HTTP {status} {dt*1000:.1f}ms "
          f"body={len(raw):,} bytes ({len(raw)/1024:.1f} KiB)")
    check("A1 快照 200 且响应 < 20 KiB（修复前约 14.9 MiB）",
          status == 200 and len(raw) < 20_000, f"{len(raw)} bytes")
    check("A2 missing_lines 不展开(null)", p["missing_lines"] is None)
    check("A3 missing_count=1,999,997", p["missing_count"] == huge - 3,
          str(p["missing_count"]))
    check("A4 区间数=1 且给出续查入口",
          p["missing_interval_count"] == 1 and p["missing_continuation"])

    entry_url = p["missing_continuation"]["url"]
    status, raw, dt, page = request("GET", entry_url)
    print(f"  续查: HTTP {status} {dt*1000:.1f}ms "
          f"body={len(raw):,} bytes")
    check("A5 续查 200 且响应 < 5 KiB", status == 200 and len(raw) < 5_000,
          f"{len(raw)} bytes")
    check("A6 续查区间=[3, 1999999]",
          page["ranges"] == [
              {"start_line": 3, "end_line": huge - 1,
               "missing_line_count": huge - 3}
          ], json.dumps(page["ranges"], ensure_ascii=False))


def case_b_full_refill() -> None:
    print("\n=== B. 397 缺行续查 + 全额补交后旧入口提示重查 ===")
    run = f"verify-refill-all-{TAG}"
    terminal = 400
    post_batch(f"b1-{TAG}", [
        line(run, 1, HEADER),
        line(run, 2, FRAME),
        line(run, terminal, "ValueError: refill all"),
    ])
    _, _, _, snap = request("GET", f"/snapshot?run_id={run}")
    p = snap["pending"][0]
    path = p["missing_continuation"]["path"]
    check("B0 初始缺 397 行且 >128 走续查",
          p["missing_count"] == 397 and path == f"/pending/{run}/1/missing-ranges")

    _, _, _, page = request("GET", path)
    check("B1 首页区间 [3,399]",
          page["ranges"] == [
              {"start_line": 3, "end_line": 399, "missing_line_count": 397}
          ])

    # 采集端按区间补传 3..399（服务端没有这些原文，由采集端重发）
    refill = [line(run, no, f"    recovered context {no}")
              for no in range(3, terminal)]
    res = post_batch(f"b-refill-{TAG}", refill)
    check("B2 补交 397 行全部 inserted", res["inserted"] == 397,
          str(res["inserted"]))

    status, _, _, stale = request("GET", path)
    print(f"  旧入口补交后: HTTP {status} code={stale.get('code')}")
    check("B3 旧入口返回 409", status == 409, str(status))
    check("B4 提示 refresh_required 且 code=pending_gone",
          stale.get("refresh_required") is True
          and stale.get("code") == "pending_gone"
          and stale.get("snapshot_path") == f"/snapshot?run_id={run}",
          json.dumps({k: stale.get(k) for k in
                      ("refresh_required", "code", "snapshot_path")},
                     ensure_ascii=False))

    status, _, _, snap2 = request("GET", f"/snapshot?run_id={run}")
    check("B5 重查快照后待补=0、完整堆栈=1",
          snap2["snapshot"]["total_pending"] == 0
          and snap2["snapshot"]["total_stacks"] == 1,
          f"pending={snap2['snapshot']['total_pending']} "
          f"stacks={snap2['snapshot']['total_stacks']}")
    groups = {(g["exception_type"], g["last_file"], g["last_line"]): g
              for g in snap2["groups"]}
    check("B6 补交后自动归入 ValueError /srv/verify-sparse.py:7",
          ("ValueError", "/srv/verify-sparse.py", 7) in groups)


def case_c_partial_refill() -> None:
    print("\n=== C. 部分补交后旧入口提示缺行有变，重查后按新区间续查 ===")
    run = f"verify-refill-part-{TAG}"
    terminal = 400
    post_batch(f"c1-{TAG}", [
        line(run, 1, HEADER),
        line(run, 2, FRAME),
        line(run, terminal, "ValueError: refill part"),
    ])
    _, _, _, snap = request("GET", f"/snapshot?run_id={run}")
    path = snap["pending"][0]["missing_continuation"]["path"]

    post_batch(f"c-refill-{TAG}",
               [line(run, no, f"    partial context {no}")
                for no in range(3, 101)])  # 补 [3,100]，98 行

    status, _, _, stale = request("GET", path)
    check("C1 旧入口 409 missing_changed",
          status == 409 and stale.get("code") == "missing_changed",
          f"status={status} code={stale.get('code')}")
    cur = stale.get("current") or {}
    check("C2 过期响应直接给出新总数 299 与新区间 [101,399]",
          cur.get("missing_count") == 299
          and cur.get("ranges") == [{"start_line": 101, "end_line": 399}],
          json.dumps(cur, ensure_ascii=False))

    _, _, _, snap2 = request("GET", f"/snapshot?run_id={run}")
    new_p = snap2["pending"][0]
    check("C3 重查快照后 missing_count=299", new_p["missing_count"] == 299)

    status, _, _, page = request("GET", path)
    check("C4 同一续查路径现在返回新区间 [101,399]",
          status == 200 and page["ranges"] == [
              {"start_line": 101, "end_line": 399, "missing_line_count": 299}
          ], f"status={status}")


def main() -> int:
    status, _, _, health = request("GET", "/health")
    if status != 200 or health.get("status") != "ok":
        print(f"服务不可用：{BASE}/health -> {status} {health}")
        return 2
    print(f"目标服务 {BASE} 健康检查通过（db={health.get('db')}）")
    case_a_huge_gap()
    case_b_full_refill()
    case_c_partial_refill()

    print("\n" + "=" * 60)
    if failures:
        print(f"自测失败 {len(failures)} 项：{failures}")
        return 1
    print("全部自测通过：稀疏日志不膨胀，补交后续查与过期提示符合预期。")
    return 0


if __name__ == "__main__":
    sys.exit(main())
