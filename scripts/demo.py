"""端到端手工演示脚本（不依赖 pytest）。

场景：
  副本 A/B/C 先后报错，值班员判断它们是否崩在同一处（原有归组流程）：
  1. A 的堆栈分两批、乱序、跨批缺行补交 -> 先待补后成组
  2. B 的堆栈一次性提交，与 A 归到同一组（计数=2）
  3. C 提交另一种异常 -> 另一组
  4. 更正 B 的末行异常类型 -> 换组，旧组计数回落、新组计数上升
  5. 更正 A 的帧行使堆栈变不完整 -> 回到待补、组计数再更新
  6. 再更正恢复 -> 重新成组
  7. 无变动查询 -> recalculated_runs 为空
  8. 原文查看（含更正标记）
  9. 稀疏行号大缺口：只收到 3 行、行号隔 397 -> 快照只给总数与续查入口；
     续查分页列出缺行区间；模拟采集端按区间补传后，旧入口返回 409 提示
     重查快照；重查后待补消失、自动成组
  10. 250 个离散缺号区间：按行号游标翻页，全程不逐行展开

用法：python scripts/demo.py [base_url]
"""

import json
import sys
import time
import urllib.error
import urllib.request

BASE = sys.argv[1] if len(sys.argv) > 1 else "http://127.0.0.1:8000"
# 稀疏场景使用唯一启动编号，使脚本可对同一服务重复运行
RUN_TAG = str(int(time.time()))


def call(method: str, path: str, payload=None) -> dict:
    status, body = call_any(method, path, payload)
    if status >= 400:
        raise RuntimeError(f"{method} {path} -> {status}: {body}")
    return body


def call_any(method: str, path: str, payload=None) -> tuple[int, dict]:
    data = json.dumps(payload).encode() if payload is not None else None
    req = urllib.request.Request(
        BASE + path, data=data, method=method,
        headers={"Content-Type": "application/json"},
    )
    try:
        with urllib.request.urlopen(req, timeout=30) as resp:
            return resp.status, json.loads(resp.read())
    except urllib.error.HTTPError as exc:
        return exc.code, json.loads(exc.read())


def post_lines(batch_id: str, run_id: str, lines: dict[int, str]) -> dict:
    return call("POST", "/logs/batches", {
        "batch_id": batch_id,
        "lines": [
            {"run_id": run_id, "line_no": no, "content": text}
            for no, text in sorted(lines.items())
        ],
    })


def show(title: str, snap: dict) -> None:
    meta = snap["snapshot"]
    print(f"\n=== {title} ===")
    print(f"快照 seq={meta['snapshot_seq']} 本次重算={meta['recalculated_runs']} "
          f"组数={meta['total_groups']} 完整堆栈={meta['total_stacks']} "
          f"待补={meta['total_pending']}")
    for g in snap["groups"]:
        members = ", ".join(f"{s['run_id']}@L{s['start_line']}" for s in g["stacks"])
        print(f"  [组{g['group_id']}] {g['exception_type']} "
              f"{g['last_file']}:{g['last_line']} 计数={g['stack_count']} -> {members}")
    for p in snap["pending"]:
        flag = {"awaiting_terminal": "等末行",
                "missing_lines": "缺行",
                "malformed_frames": "结构损坏"}.get(p["reason"], p["reason"])
        if p["missing_lines"] is not None:
            detail = f"缺号={p['missing_lines']}"
        else:
            detail = (f"缺行总数={p['missing_count']} "
                      f"区间数={p['missing_interval_count']} "
                      f"续查入口={p['missing_continuation']['path']}")
        print(f"  [待补] {p['run_id']} 起始L{p['start_line']} {flag} {detail}")


def demo_sparse_gap_and_refill() -> None:
    """场景 9：稀疏大缺口 -> 续查区间 -> 按区间补交 -> 旧入口过期 -> 重查成组。"""
    run = f"replica-sparse-{RUN_TAG}"
    terminal_no = 400  # 头 L1 / 帧 L2 / 末行 L400：缺 [3,399] 共 397 行 (>128)
    sparse = {
        1: "Traceback (most recent call last):",
        2: '  File "/app/sparse-worker.py", line 7, in run_job',
        terminal_no: "ValueError: sparse gap boom",
    }
    post_lines("batch-sparse-1", run, {1: sparse[1], 2: sparse[2],
                                       terminal_no: sparse[terminal_no]})
    snap = call("GET", "/snapshot")
    show("9a) 稀疏行号（只收 3 行、隔到 L400）-> 大缺口待补", snap)
    p = next(p for p in snap["pending"] if p["run_id"] == run)
    assert p["missing_lines"] is None and p["missing_count"] == 397
    entry = p["missing_continuation"]

    # 值班员按续查入口翻第一页（默认 100 个区间/页；这里只有 1 个区间）
    status, page = call_any("GET", entry["url"])
    print(f"\n--- 9b) 续查 GET {entry['url']} -> {status} ---")
    print("  分页:", json.dumps(page["page"], ensure_ascii=False))
    print("  缺行区间:", json.dumps(page["ranges"], ensure_ascii=False))
    assert status == 200 and page["ranges"] == [
        {"start_line": 3, "end_line": 399, "missing_line_count": 397}
    ]

    # 采集端按区间起止行补传（演示中用缩进上下文行填满 3..399）
    refill = {no: f"    recovered context at line {no}"
              for no in range(3, terminal_no)}
    r = post_lines("batch-sparse-refill", run, refill)
    print(f"\n--- 9c) 采集端按区间补传 {len(refill)} 行："
          f"inserted={r['inserted']}（此时尚未重查 /snapshot）---")

    # 旧入口再次访问：必须提示重查快照（409 + refresh_required）
    status, stale = call_any("GET", entry["url"])
    print(f"--- 9d) 旧入口 GET {entry['url']} -> HTTP {status} ---")
    print("  ", json.dumps({k: stale.get(k) for k in
                            ("refresh_required", "code", "snapshot_path",
                             "message")}, ensure_ascii=False))
    assert status == 409 and stale["refresh_required"] is True
    assert stale["code"] == "pending_gone"

    # 值班员按提示重查快照 -> 待补消失、自动归组
    snap = call("GET", f"/snapshot?run_id={run}")
    show("9e) 重查快照 -> 缺行补齐、自动成组", snap)
    assert snap["snapshot"]["total_pending"] == 0
    key = ("ValueError", "/app/sparse-worker.py", 7)
    groups = {(g["exception_type"], g["last_file"], g["last_line"]): g
             for g in snap["groups"]}
    assert key in groups and groups[key]["stack_count"] == 1


def demo_paged_intervals() -> None:
    """场景 10：250 个离散缺号区间，limit=50 游标翻 5 页。"""
    run = "replica-paged"
    interval_total = 250
    lines = {1: "Traceback (most recent call last):",
             2: '  File "/app/paged.py", line 3, in page'}
    missing_odds = []
    for k in range(1, interval_total + 1):
        even = 2 * k
        odd = 2 * k + 1
        missing_odds.append(odd)
        if even >= 4:
            lines[even] = f"    context line {even}"
    terminal = 2 * interval_total + 2
    lines[terminal] = "ValueError: paged gaps"
    post_lines("batch-paged-1", run, lines)

    snap = call("GET", "/snapshot?run_id=" + run)
    p = snap["pending"][0]
    print(f"\n=== 10) 多区间分页：{p['missing_count']} 个缺行 / "
          f"{p['missing_interval_count']} 个区间，每页 50 ===")
    path = p["missing_continuation"]["path"]

    collected = []
    cursor = 0
    page_no = 0
    while True:
        status, page = call_any(
            "GET", f"{path}?after_line={cursor}&limit=50")
        assert status == 200
        page_no += 1
        ranges = page["ranges"]
        print(f"  第{page_no}页 after_line={cursor} 返回{len(ranges)}区间 "
              f"首={ranges[0]['start_line']} 末={ranges[-1]['end_line']} "
              f"has_more={page['page']['has_more']} "
              f"next={page['page']['next_after_line']}")
        collected.extend((r["start_line"], r["end_line"]) for r in ranges)
        if not page["page"]["has_more"]:
            break
        cursor = page["page"]["next_after_line"]
    assert collected == [(o, o) for o in missing_odds]
    print(f"  共翻 {page_no} 页，收集区间 {len(collected)} 个；"
          f"快照与续查响应均未逐行展开任何缺口。")


def main() -> None:
    # 副本 A：与 B 同组的堆栈（行 1-4）
    stack_a = {
        1: "Traceback (most recent call last):",
        2: '  File "/app/worker.py", line 88, in handle_job',
        3: "    parse(payload)",
        4: "ValueError: invalid payload",
    }
    stack_b = dict(stack_a)  # 同异常类型、同末帧文件/行号 -> 同组
    stack_c = {
        1: "Traceback (most recent call last):",
        2: '  File "/app/scheduler.py", line 15, in tick',
        3: "    conn.acquire()",
        4: "TimeoutError: lock wait timeout",
    }

    # 1) A 第一批：乱序提交 4、1、2，缺第 3 行
    r = post_lines("batch-A-1", "replica-A",
                   {4: stack_a[4], 1: stack_a[1], 2: stack_a[2]})
    print("批次 A-1:", {k: r[k] for k in ("inserted", "touched_runs")})
    show("A 缺第 3 行 -> 待补", call("GET", "/snapshot"))

    # 1b) 跨批补交缺行
    post_lines("batch-A-2", "replica-A", {3: stack_a[3]})
    show("A 补齐 -> 成组", call("GET", "/snapshot"))

    # 2) B 一次提交，与 A 同组；3) C 另一组，放同一批
    post_lines("batch-BC-1", "replica-B", stack_b)
    post_lines("batch-BC-2", "replica-C", stack_c)
    show("B 并入同组(计数2)，C 独立成组", call("GET", "/snapshot"))

    # 4) 更正 B 的末行：ValueError -> RuntimeError，换组
    call("PUT", "/runs/replica-B/lines/4",
         {"content": "RuntimeError: invalid payload"})
    show("更正 B 异常类型 -> 换组，旧组计数回落", call("GET", "/snapshot"))

    # 5) 更正 A 的帧行为普通日志 -> 堆栈不完整，回待补
    call("PUT", "/runs/replica-A/lines/2",
         {"content": "INFO heartbeat ok"})
    show("更正 A 帧行 -> 堆栈不完整、回待补", call("GET", "/snapshot"))

    # 6) 更正恢复 -> 重新成组
    call("PUT", "/runs/replica-A/lines/2", {"content": stack_a[2]})
    show("更正恢复 -> 重新成组", call("GET", "/snapshot"))

    # 7) 无变动再查：不重算任何启动
    show("无变动查询 -> 重算列表为空", call("GET", "/snapshot"))

    # 8) 原文查看（含更正标记）
    lines = call("GET", "/runs/replica-A/lines")
    print("\nreplica-A 当前原文:")
    for line in lines["lines"]:
        tag = " [已更正]" if line["corrected"] else ""
        print(f"  L{line['line_no']}{tag}: {line['content']}")

    # 9) 稀疏大缺口 + 续查 + 补交后旧入口过期
    demo_sparse_gap_and_refill()

    # 10) 多区间游标分页
    demo_paged_intervals()

    print("\n演示完成：可打开", BASE + "/docs",
          "在 Swagger UI 中查看 /pending/.../missing-ranges 的参数与响应。")


if __name__ == "__main__":
    main()
