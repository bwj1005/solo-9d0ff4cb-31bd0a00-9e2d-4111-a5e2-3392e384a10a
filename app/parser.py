"""普通 Python 堆栈解析。

只处理形态固定的普通堆栈：

* 第 1 行固定为列 0 的 ``Traceback (most recent call last):``
* 中间是若干帧（``  File "...", line N, in func``）与可选的代码上下文行
* 末行为列 0 的单行异常名和消息，如 ``ValueError: boom``

日志按 (启动编号, 行号) 收集后可乱序到达，解析器只面对某个启动编号下
"当前已收到的行号集合"，输出完整堆栈与待补项。

边界约定：

* 候选只被下一条 Traceback 头或合法异常末行闭合；列 0 的普通日志行
  （如 ``INFO ...``、全大写的 ``ERROR ...``）视为堆栈外噪声并跳过，
  这样异常末行跨批补交后仍能闭合同一候选。
* 完整堆栈要求头行到末行之间每个整数行号都已收到（行号连续），
  缺号一律列入待补。

稀疏行号与大缺口
----------------

容器分批交回 stderr 时，可能只收到寥寥几行、但行号相隔上百万
（例如头在 L1、异常末行在 L2_000_000）。旧实现用
``[no for no in range(...) if no not in present]`` 把缺号逐个物化成
Python int 列表再 JSON 序列化，百万级缺口会让解析、落库、快照序列化
同时放大内存，最终把 ``/snapshot`` 拖到 OOM。

现在缺行一律先归并成**连续缺号区间** ``[start_line, end_line]``：
区间数量只取决于已收到的行数，与缺口跨度无关，计算过程绝不遍历缺口
本身。只有缺行总数不超过 :data:`MISSING_LINES_EXPAND_LIMIT`（128）时，
才把区间展开成逐行的 ``missing_lines``（保持旧响应不变）；更大的缺口
只返回 ``missing_count`` + 紧凑 ``missing_ranges``，由续查接口按行号
游标分页列出区间。
"""

from __future__ import annotations

import hashlib
import json
import re
from typing import Any

TRACEBACK_HEADER = "Traceback (most recent call last):"

#: 缺行总数 <= 该阈值时，快照照常返回逐行 ``missing_lines``；
#: 超过则只给总数、紧凑区间与续查入口。
MISSING_LINES_EXPAND_LIMIT = 128

#: 续查接口每页默认 / 最大返回的缺行区间数。
MISSING_RANGES_PAGE_DEFAULT = 100
MISSING_RANGES_PAGE_MAX = 500

# 帧行：两空格缩进，文件路径 + 行号（函数名可缺省）
_FRAME_RE = re.compile(
    r'^  File "(?P<file>.*?)", line (?P<line>\d+)(?:, in (?P<func>.+))?$'
)
# 末行异常：点分标识符开头，冒号后为消息（消息可缺省）
_EXC_RE = re.compile(
    r"^(?P<name>[A-Za-z_][A-Za-z0-9_]*(?:\.[A-Za-z_][A-Za-z0-9_]*)*)"
    r"(?:: ?(?P<message>.*))?$"
)


def _is_exception_name(name: str) -> bool:
    """排除 INFO/WARNING 之类全大写日志级别，异常名至少含一个小写字母。"""
    return any(ch.islower() for ch in name)


def missing_intervals(
    present_sorted: list[int], lo: int, hi: int
) -> list[tuple[int, int]]:
    """返回闭区间 ``[lo, hi]`` 内所有**连续缺号段** ``(start, end)``。

    只沿已收到的行号（``present_sorted`` 须升序）扫描，不遍历
    ``lo..hi`` 的整数空间，因此即使 ``hi - lo`` 达到十亿、实际只收到
    几行，代价也是 O(已收到行数)。
    """
    intervals: list[tuple[int, int]] = []
    cursor = lo
    for no in present_sorted:
        if no < lo:
            continue
        if no > hi:
            break
        if no > cursor:
            # [cursor, no-1] 这一段没有任何已收到行
            intervals.append((cursor, no - 1))
        cursor = no + 1
    if cursor <= hi:
        intervals.append((cursor, hi))
    return intervals


def summarize_missing(
    present_sorted: list[int], lo: int, hi: int
) -> tuple[int, list[dict[str, int]], list[int] | None]:
    """把候选跨度内的缺号整理成 ``(总数, 紧凑区间, 逐行列表|None)``。

    缺行总数 <= :data:`MISSING_LINES_EXPAND_LIMIT` 时 ``flat`` 为完整
    逐行列表（旧行为）；否则 ``flat`` 为 ``None``，调用方不得展开大缺口。
    """
    intervals = missing_intervals(present_sorted, lo, hi)
    count = sum(end - start + 1 for start, end in intervals)
    ranges = [
        {"start_line": start, "end_line": end} for start, end in intervals
    ]
    if count <= MISSING_LINES_EXPAND_LIMIT:
        flat = [
            no
            for start, end in intervals
            for no in range(start, end + 1)
        ]
    else:
        flat = None
    return count, ranges, flat


def pending_fingerprint(pending: dict[str, Any]) -> str:
    """待补项缺行结构的稳定指纹（只覆盖该 ``(run_id, start_line)`` 自身）。

    续查入口据此判断"快照时看到的缺行"与"当前原文重算结果"是否一致；
    其他启动的写入不在指纹内，因此不会让目标入口误判过期。
    """
    canonical = {
        "reason": pending.get("reason"),
        "awaiting_terminal": bool(pending.get("awaiting_terminal")),
        "through_line": pending.get("through_line"),
        "ranges": [
            [range_item["start_line"], range_item["end_line"]]
            for range_item in pending.get("missing_ranges", [])
        ],
    }
    blob = json.dumps(
        canonical, sort_keys=True, separators=(",", ":"), ensure_ascii=False
    )
    return hashlib.sha256(blob.encode("utf-8")).hexdigest()


def parse_lines(lines: dict[int, str]) -> dict[str, list[dict[str, Any]]]:
    """解析单个启动编号下已收到的全部行。

    :param lines: 行号 -> 原文（不含行尾换行）
    :return: ``{"stacks": [...], "pending": [...]}``

    完整堆栈判定：有头、至少一帧、有合法异常末行，且头行到末行之间每个
    整数行号都已收到（行号连续）。其余候选一律进待补，并给出缺行总数、
    紧凑区间以及（小缺口时）逐行 ``missing_lines``。
    """
    ordered = sorted(lines)
    present = set(ordered)
    stacks: list[dict[str, Any]] = []
    pending: list[dict[str, Any]] = []

    i = 0
    n = len(ordered)
    while i < n:
        start = ordered[i]
        if lines[start] != TRACEBACK_HEADER:
            i += 1
            continue

        frames: list[dict[str, Any]] = []
        terminal: tuple[int, str, str] | None = None
        scan_end = ordered[-1]
        j = i + 1
        next_i = n  # 候选结束后从哪里继续扫描
        while j < n:
            cur = ordered[j]
            text = lines[cur]
            if text == TRACEBACK_HEADER:
                # 下一条堆栈头：本候选终止，头行留给下一轮处理
                scan_end = cur - 1
                next_i = j
                break
            if not text.startswith(" "):
                # 列 0 的合法异常末行闭合堆栈；其他列 0 行（INFO/ERROR
                # 日志等）视为堆栈外噪声，不终止候选——乱序补交来的异常末行
                # 仍可在之后闭合它。连续性仍按行号是否齐全严格校验。
                match = _EXC_RE.match(text)
                if match and _is_exception_name(match.group("name")):
                    terminal = (cur, match.group("name"), match.group("message") or "")
                    scan_end = cur - 1
                    next_i = j + 1
                    break
            else:
                frame_match = _FRAME_RE.match(text)
                if frame_match:
                    frames.append(
                        {
                            "file": frame_match.group("file"),
                            "line": int(frame_match.group("line")),
                            "function": frame_match.group("func") or "",
                            "frame_line": cur,
                        }
                    )
            j += 1

        if terminal is not None:
            terminal_line, exc_name, exc_message = terminal
            # 连续性跨度为头行之后到异常末行之前：[start+1, terminal_line-1]
            missing_count, missing_ranges, missing_flat = summarize_missing(
                ordered, start + 1, terminal_line - 1
            )
            if frames and missing_count == 0:
                last_frame = frames[-1]
                stacks.append(
                    {
                        "start_line": start,
                        "terminal_line": terminal_line,
                        "exception_type": exc_name,
                        "exception_message": exc_message,
                        "frames": frames,
                        "last_file": last_frame["file"],
                        "last_line": last_frame["line"],
                    }
                )
            else:
                pending.append(
                    {
                        "start_line": start,
                        "through_line": terminal_line,
                        "missing_lines": missing_flat,
                        "missing_count": missing_count,
                        "missing_ranges": missing_ranges,
                        "awaiting_terminal": False,
                        "reason": "missing_lines" if missing_count else "malformed_frames",
                        "frames": frames,
                    }
                )
        else:
            # 尚无合法异常末行：候选跨度到扫描终点（下一头前一行或当前
            # 最大已收行号），闭区间 [start+1, scan_end]。
            missing_count, missing_ranges, missing_flat = summarize_missing(
                ordered, start + 1, scan_end
            )
            pending.append(
                {
                    "start_line": start,
                    "through_line": scan_end,
                    "missing_lines": missing_flat,
                    "missing_count": missing_count,
                    "missing_ranges": missing_ranges,
                    "awaiting_terminal": True,
                    "reason": "awaiting_terminal",
                    "frames": frames,
                }
            )
        i = next_i

    return {"stacks": stacks, "pending": pending}
