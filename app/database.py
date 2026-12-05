"""SQLite 存储层：建表、连接、摄入、更正、增量重算、快照查询。

写入模型
--------
* ``raw_lines``  保存每个启动编号下行号的最新原文（更正直接覆盖）。
* ``runs``        每个启动编号一行，dirty=1 表示行内容有变动、尚未重算。
* ``stacks``      重算产物；(run_id, start_line) 唯一，同次启动同一起始行只记一次。
* ``pending_items`` 重算产物：不完整堆栈的缺行/等末行待补项。
* ``groups``      归组维度表（异常类型 + 最后一帧文件 + 最后一帧行号）。

每次写入只把相关启动编号标记为 dirty，不在写路径上归组；查询时在一个
BEGIN IMMEDIATE 事务里只重算 dirty 启动，再读取全部结果，因此一次响应里的
分组计数、组内堆栈、待补项必然取自同一时点，且响应会列出本次实际重算的
启动编号。
"""

from __future__ import annotations

import json
import os
import sqlite3
from datetime import datetime, timezone
from typing import Any
from urllib.parse import quote

from .parser import (
    MISSING_LINES_EXPAND_LIMIT,
    MISSING_RANGES_PAGE_DEFAULT,
    MISSING_RANGES_PAGE_MAX,
    parse_lines,
    pending_fingerprint,
)

SCHEMA = """
CREATE TABLE IF NOT EXISTS runs (
    run_id            TEXT PRIMARY KEY,
    dirty             INTEGER NOT NULL DEFAULT 1,
    created_at        TEXT NOT NULL,
    updated_at        TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS raw_lines (
    run_id            TEXT NOT NULL,
    line_no           INTEGER NOT NULL,
    content           TEXT NOT NULL,
    received_batch    TEXT,
    corrected         INTEGER NOT NULL DEFAULT 0,
    created_at        TEXT NOT NULL,
    updated_at        TEXT NOT NULL,
    PRIMARY KEY (run_id, line_no),
    FOREIGN KEY (run_id) REFERENCES runs(run_id)
);

CREATE TABLE IF NOT EXISTS groups (
    group_id          INTEGER PRIMARY KEY AUTOINCREMENT,
    exception_type    TEXT NOT NULL,
    last_file         TEXT NOT NULL,
    last_line         INTEGER NOT NULL,
    UNIQUE (exception_type, last_file, last_line)
);

CREATE TABLE IF NOT EXISTS stacks (
    run_id            TEXT NOT NULL,
    start_line        INTEGER NOT NULL,
    terminal_line     INTEGER NOT NULL,
    group_id          INTEGER,
    exception_type    TEXT NOT NULL,
    exception_message TEXT NOT NULL,
    last_file         TEXT NOT NULL,
    last_line         INTEGER NOT NULL,
    frames_json       TEXT NOT NULL,
    PRIMARY KEY (run_id, start_line),
    FOREIGN KEY (run_id) REFERENCES runs(run_id),
    FOREIGN KEY (group_id) REFERENCES groups(group_id)
);

CREATE TABLE IF NOT EXISTS pending_items (
    run_id            TEXT NOT NULL,
    start_line        INTEGER NOT NULL,
    through_line      INTEGER NOT NULL,
    missing_lines     TEXT NOT NULL,
    missing_count     INTEGER NOT NULL DEFAULT 0,
    missing_ranges    TEXT NOT NULL DEFAULT '[]',
    awaiting_terminal INTEGER NOT NULL,
    reason            TEXT NOT NULL,
    frames_json       TEXT NOT NULL,
    PRIMARY KEY (run_id, start_line),
    FOREIGN KEY (run_id) REFERENCES runs(run_id)
);

CREATE TABLE IF NOT EXISTS meta (
    key               TEXT PRIMARY KEY,
    value             TEXT NOT NULL
);
"""


def _now() -> str:
    return datetime.now(timezone.utc).isoformat()


def connect(db_path: str | None = None) -> sqlite3.Connection:
    path = db_path or os.environ.get("GROUPER_DB", "/data/grouper.db")
    parent = os.path.dirname(os.path.abspath(path))
    os.makedirs(parent, exist_ok=True)
    conn = sqlite3.connect(path, timeout=30, check_same_thread=False)
    conn.row_factory = sqlite3.Row
    conn.execute("PRAGMA foreign_keys = ON")
    conn.execute("PRAGMA journal_mode = WAL")
    conn.execute("PRAGMA busy_timeout = 30000")
    return conn


def init_db(conn: sqlite3.Connection) -> None:
    conn.executescript(SCHEMA)
    # 轻量迁移：旧库的 pending_items 没有紧凑缺行字段。
    # 新列对旧行取默认值；若确实补过列（说明是旧库升级），把所有启动
    # 标记 dirty，让首次 /snapshot 用新解析逻辑紧凑重建待补项，
    # 避免旧的巨型 missing_lines JSON 继续被读回/序列化。
    columns = {
        row["name"]
        for row in conn.execute("PRAGMA table_info(pending_items)").fetchall()
    }
    schema_upgraded = False
    if "missing_count" not in columns:
        conn.execute(
            "ALTER TABLE pending_items ADD COLUMN missing_count"
            " INTEGER NOT NULL DEFAULT 0"
        )
        schema_upgraded = True
    if "missing_ranges" not in columns:
        conn.execute(
            "ALTER TABLE pending_items ADD COLUMN missing_ranges"
            " TEXT NOT NULL DEFAULT '[]'"
        )
        schema_upgraded = True
    if schema_upgraded:
        conn.execute("UPDATE runs SET dirty = 1")
    conn.execute(
        "INSERT OR IGNORE INTO meta(key, value) VALUES('snapshot_seq', '0')"
    )
    conn.commit()


def _mark_dirty(conn: sqlite3.Connection, run_id: str) -> None:
    now = _now()
    conn.execute(
        """
        INSERT INTO runs(run_id, dirty, created_at, updated_at)
        VALUES (?, 1, ?, ?)
        ON CONFLICT(run_id) DO UPDATE SET dirty = 1, updated_at = excluded.updated_at
        """,
        (run_id, now, now),
    )


def ingest_batch(
    conn: sqlite3.Connection, batch_id: str, items: list[dict[str, Any]]
) -> dict[str, Any]:
    """分批接收 stderr 行；同批重复行不写入，已存在行需走更正接口。"""
    seen: set[tuple[str, int]] = set()
    inserted = 0
    unchanged = 0
    conflicts: list[dict[str, Any]] = []
    duplicates: list[dict[str, Any]] = []
    touched_runs: set[str] = set()
    now = _now()

    conn.execute("BEGIN IMMEDIATE")
    try:
        for item in items:
            run_id = str(item["run_id"])
            line_no = int(item["line_no"])
            content = item["content"]
            key = (run_id, line_no)
            if key in seen:
                duplicates.append(
                    {"run_id": run_id, "line_no": line_no, "reason": "duplicate_in_batch"}
                )
                continue
            seen.add(key)

            row = conn.execute(
                "SELECT content FROM raw_lines WHERE run_id = ? AND line_no = ?",
                (run_id, line_no),
            ).fetchone()
            if row is not None:
                if row["content"] == content:
                    unchanged += 1
                    continue
                conflicts.append(
                    {
                        "run_id": run_id,
                        "line_no": line_no,
                        "reason": "line_exists",
                        "stored_content": row["content"],
                    }
                )
                continue

            _mark_dirty(conn, run_id)
            touched_runs.add(run_id)
            conn.execute(
                """
                INSERT INTO raw_lines(run_id, line_no, content, received_batch,
                                      corrected, created_at, updated_at)
                VALUES (?, ?, ?, ?, 0, ?, ?)
                """,
                (run_id, line_no, content, batch_id, now, now),
            )
            inserted += 1
        conn.commit()
    except Exception:
        conn.rollback()
        raise

    return {
        "batch_id": batch_id,
        "received": len(items),
        "inserted": inserted,
        "unchanged": unchanged,
        "conflicts": conflicts,
        "duplicates": duplicates,
        "touched_runs": sorted(touched_runs),
    }


def correct_line(
    conn: sqlite3.Connection, run_id: str, line_no: int, new_content: str
) -> dict[str, Any] | None:
    """按启动编号 + 行号更正原文。内容不变视为无效更正。"""
    conn.execute("BEGIN IMMEDIATE")
    try:
        row = conn.execute(
            "SELECT content FROM raw_lines WHERE run_id = ? AND line_no = ?",
            (run_id, line_no),
        ).fetchone()
        if row is None:
            conn.rollback()
            return None

        old_content = row["content"]
        now = _now()
        if old_content == new_content:
            conn.rollback()
            return {
                "run_id": run_id,
                "line_no": line_no,
                "old_content": old_content,
                "new_content": new_content,
                "changed": False,
            }

        conn.execute(
            """
            UPDATE raw_lines
               SET content = ?, corrected = 1, updated_at = ?
             WHERE run_id = ? AND line_no = ?
            """,
            (new_content, now, run_id, line_no),
        )
        _mark_dirty(conn, run_id)
        conn.commit()
        return {
            "run_id": run_id,
            "line_no": line_no,
            "old_content": old_content,
            "new_content": new_content,
            "changed": True,
        }
    except Exception:
        conn.rollback()
        raise


def _recompute_dirty(conn: sqlite3.Connection) -> list[str]:
    """只重算 dirty 启动，保留仍被引用的组，组计数随堆栈插入/删除自动更新。"""
    dirty_rows = conn.execute(
        "SELECT run_id FROM runs WHERE dirty = 1 ORDER BY run_id"
    ).fetchall()
    recalculated = [r["run_id"] for r in dirty_rows]

    for run_id in recalculated:
        line_rows = conn.execute(
            "SELECT line_no, content FROM raw_lines WHERE run_id = ? ORDER BY line_no",
            (run_id,),
        ).fetchall()
        lines = {r["line_no"]: r["content"] for r in line_rows}
        parsed = parse_lines(lines)

        conn.execute("DELETE FROM stacks WHERE run_id = ?", (run_id,))
        conn.execute("DELETE FROM pending_items WHERE run_id = ?", (run_id,))

        for stack in parsed["stacks"]:
            group_row = conn.execute(
                "SELECT group_id FROM groups WHERE exception_type = ?"
                " AND last_file = ? AND last_line = ?",
                (stack["exception_type"], stack["last_file"], stack["last_line"]),
            ).fetchone()
            if group_row is None:
                cur = conn.execute(
                    "INSERT INTO groups(exception_type, last_file, last_line)"
                    " VALUES (?, ?, ?)",
                    (stack["exception_type"], stack["last_file"], stack["last_line"]),
                )
                group_id = cur.lastrowid
            else:
                group_id = group_row["group_id"]

            conn.execute(
                """
                INSERT INTO stacks(run_id, start_line, terminal_line, group_id,
                                   exception_type, exception_message,
                                   last_file, last_line, frames_json)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    run_id,
                    stack["start_line"],
                    stack["terminal_line"],
                    group_id,
                    stack["exception_type"],
                    stack["exception_message"],
                    stack["last_file"],
                    stack["last_line"],
                    json.dumps(stack["frames"], ensure_ascii=False),
                ),
            )

        for item in parsed["pending"]:
            # 大缺口时 parser 返回 missing_lines=None：落库为空数组占位，
            # 逐行列表绝不落库；紧凑区间与总数是唯一的缺行真相。
            flat_lines = item["missing_lines"]
            conn.execute(
                """
                INSERT INTO pending_items(run_id, start_line, through_line,
                                          missing_lines, missing_count,
                                          missing_ranges, awaiting_terminal,
                                          reason, frames_json)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    run_id,
                    item["start_line"],
                    item["through_line"],
                    json.dumps(flat_lines if flat_lines is not None else [],
                               ensure_ascii=False),
                    item["missing_count"],
                    json.dumps(item["missing_ranges"], ensure_ascii=False),
                    1 if item["awaiting_terminal"] else 0,
                    item["reason"],
                    json.dumps(item["frames"], ensure_ascii=False),
                ),
            )

        conn.execute(
            "UPDATE runs SET dirty = 0, updated_at = ? WHERE run_id = ?",
            (_now(), run_id),
        )

    if recalculated:
        conn.execute("DELETE FROM groups WHERE group_id NOT IN"
                     " (SELECT DISTINCT group_id FROM stacks)")
        conn.execute(
            "UPDATE meta SET value = value + 1 WHERE key = 'snapshot_seq'"
        )
    return recalculated


def get_snapshot(conn: sqlite3.Connection, run_id: str | None = None) -> dict[str, Any]:
    """单事务：重算 dirty 启动 → 读分组计数/组内堆栈/待补项 → 提交。"""
    conn.execute("BEGIN IMMEDIATE")
    try:
        recalculated = _recompute_dirty(conn)
        seq_row = conn.execute(
            "SELECT value FROM meta WHERE key = 'snapshot_seq'"
        ).fetchone()
        snapshot_seq = int(seq_row["value"])

        where_run = " WHERE s.run_id = ?" if run_id else ""
        params: tuple[Any, ...] = (run_id,) if run_id else ()

        group_rows = conn.execute(
            f"""
            SELECT g.group_id, g.exception_type, g.last_file, g.last_line,
                   COUNT(*) AS stack_count
              FROM groups g
              JOIN stacks s ON s.group_id = g.group_id
            {where_run}
             GROUP BY g.group_id
             ORDER BY g.group_id
            """,
            params,
        ).fetchall()

        groups: list[dict[str, Any]] = []
        for grow in group_rows:
            stack_rows = conn.execute(
                """
                SELECT run_id, start_line, terminal_line, exception_type,
                       exception_message, last_file, last_line, frames_json
                  FROM stacks
                 WHERE group_id = ?
                 ORDER BY run_id, start_line
                """,
                (grow["group_id"],),
            ).fetchall()
            groups.append(
                {
                    "group_id": grow["group_id"],
                    "exception_type": grow["exception_type"],
                    "last_file": grow["last_file"],
                    "last_line": grow["last_line"],
                    "stack_count": grow["stack_count"],
                    "stacks": [
                        {
                            "run_id": r["run_id"],
                            "start_line": r["start_line"],
                            "terminal_line": r["terminal_line"],
                            "exception_type": r["exception_type"],
                            "exception_message": r["exception_message"],
                            "last_file": r["last_file"],
                            "last_line": r["last_line"],
                            "frames": json.loads(r["frames_json"]),
                        }
                        for r in stack_rows
                    ],
                }
            )

        pending_rows = conn.execute(
            """
            SELECT run_id, start_line, through_line, missing_lines,
                   missing_count, missing_ranges,
                   awaiting_terminal, reason, frames_json
              FROM pending_items
            WHERE (? IS NULL OR run_id = ?)
             ORDER BY run_id, start_line
            """,
            (run_id, run_id),
        ).fetchall()
        pending = [_pending_to_dict(r) for r in pending_rows]
        conn.commit()
    except Exception:
        conn.rollback()
        raise

    return {
        "snapshot": {
            "snapshot_seq": snapshot_seq,
            "snapshot_at": _now(),
            "recalculated_runs": recalculated,
            "total_groups": len(groups),
            "total_stacks": sum(g["stack_count"] for g in groups),
            "total_pending": len(pending),
            "missing_lines_threshold": MISSING_LINES_EXPAND_LIMIT,
        },
        "groups": groups,
        "pending": pending,
    }


def list_lines(conn: sqlite3.Connection, run_id: str) -> list[dict[str, Any]]:
    """读取某启动编号当前原文（独立只读事务，不触发重算）。"""
    rows = conn.execute(
        """
        SELECT line_no, content, received_batch, corrected, updated_at
          FROM raw_lines
         WHERE run_id = ?
         ORDER BY line_no
        """,
        (run_id,),
    ).fetchall()
    return [dict(r) for r in rows]


def run_exists(conn: sqlite3.Connection, run_id: str) -> bool:
    return conn.execute(
        "SELECT 1 FROM runs WHERE run_id = ?", (run_id,)
    ).fetchone() is not None


# ---------------------------------------------------------------------------
# 缺行续查：按行号游标分页列出"缺行连续区间"，不逐行展开大缺口
# ---------------------------------------------------------------------------


class PendingEntryStale(Exception):
    """旧续查入口对应的待补项已消失或缺行结构已变化。

    携带可直接返回给值班员的结构化提示（含 ``refresh_required=True`` 与
    重查快照的路径），由路由层转成 HTTP 409。
    """

    def __init__(self, payload: dict[str, Any]):
        super().__init__(payload.get("message", "pending entry is stale"))
        self.payload = payload


def missing_ranges_path(run_id: str, start_line: int) -> str:
    return (
        "/pending/"
        f"{quote(str(run_id), safe='')}/{int(start_line)}/missing-ranges"
    )


def snapshot_path_for(run_id: str | None = None) -> str:
    if run_id is None:
        return "/snapshot"
    return f"/snapshot?run_id={quote(str(run_id), safe='')}"


def entry_descriptor(run_id: str, start_line: int) -> dict[str, Any]:
    """快照里给出的续查入口（自描述路径 + 分页约定）。"""
    path = missing_ranges_path(run_id, start_line)
    return {
        "path": path,
        "url": f"{path}?after_line=0&limit={MISSING_RANGES_PAGE_DEFAULT}",
        "method": "GET",
        "cursor_param": "after_line",
        "limit_param": "limit",
        "default_limit": MISSING_RANGES_PAGE_DEFAULT,
        "max_limit": MISSING_RANGES_PAGE_MAX,
    }


def _pending_to_dict(row: sqlite3.Row) -> dict[str, Any]:
    """把 pending_items 行转成快照响应字典；大缺口绝不展开 missing_lines。"""
    count = int(row["missing_count"] or 0)
    ranges = json.loads(row["missing_ranges"] or "[]")
    flat = json.loads(row["missing_lines"] or "[]")
    large_gap = count > MISSING_LINES_EXPAND_LIMIT
    return {
        "run_id": row["run_id"],
        "start_line": row["start_line"],
        "through_line": row["through_line"],
        # <=128：逐行列表照常返回（旧契约）；>128：null，改给总数+入口。
        "missing_lines": None if large_gap else flat,
        "missing_count": count,
        "missing_interval_count": len(ranges),
        "missing_continuation": (
            entry_descriptor(row["run_id"], row["start_line"])
            if large_gap
            else None
        ),
        "awaiting_terminal": bool(row["awaiting_terminal"]),
        "reason": row["reason"],
        "frames": json.loads(row["frames_json"]),
    }


def _stored_pending_view(row: sqlite3.Row) -> dict[str, Any]:
    return {
        "reason": row["reason"],
        "awaiting_terminal": bool(row["awaiting_terminal"]),
        "through_line": row["through_line"],
        "missing_ranges": json.loads(row["missing_ranges"] or "[]"),
    }


def _compact_current(fresh: dict[str, Any]) -> dict[str, Any]:
    return {
        "reason": fresh["reason"],
        "awaiting_terminal": fresh["awaiting_terminal"],
        "through_line": fresh["through_line"],
        "missing_count": fresh["missing_count"],
        "missing_interval_count": len(fresh["missing_ranges"]),
        "ranges": fresh["missing_ranges"],
    }


def query_missing_ranges(
    conn: sqlite3.Connection,
    run_id: str,
    start_line: int,
    after_line: int,
    limit: int,
) -> dict[str, Any]:
    """续查：校验入口时效后，按行号游标分页返回缺行区间。

    与 ``/snapshot`` 不同，这里**不重算、不写库**：在一个只读一致性事务
    里读取该启动的已收原文与快照留下的 ``pending_items`` 行，并用当前原文
    重新解析目标候选。补交成功后即使还没人重查 /snapshot，旧入口也能
    立刻发现"待补项消失 / 缺行有变"并抛出 :class:`PendingEntryStale`。

    全程只访问目标 ``(run_id, start_line)``：其他启动的写入既不在指纹
    内，也不会改变本页结果。
    """
    conn.execute("BEGIN")
    try:
        stored = conn.execute(
            """
            SELECT reason, through_line, missing_count, missing_ranges,
                   awaiting_terminal
              FROM pending_items
             WHERE run_id = ? AND start_line = ?
            """,
            (run_id, start_line),
        ).fetchone()
        line_rows = conn.execute(
            "SELECT line_no, content FROM raw_lines"
            " WHERE run_id = ? ORDER BY line_no",
            (run_id,),
        ).fetchall()
        conn.commit()
    except Exception:
        conn.rollback()
        raise

    lines = {r["line_no"]: r["content"] for r in line_rows}
    parsed = parse_lines(lines)
    fresh = next(
        (p for p in parsed["pending"] if p["start_line"] == start_line),
        None,
    )

    entry = entry_descriptor(run_id, start_line)
    snap_path = snapshot_path_for(run_id)

    if stored is None or fresh is None or (
        pending_fingerprint(_stored_pending_view(stored))
        != pending_fingerprint(fresh)
    ):
        if fresh is None:
            code = "pending_gone"
            message = (
                f"启动 {run_id} 起始行 {start_line} 的待补项已消失"
                "（补交后可能已补齐并成组）。请重新 GET /snapshot"
                " 获取最新状态与新的续查入口。"
            )
            current: dict[str, Any] | None = None
        elif stored is None:
            code = "entry_not_in_snapshot"
            message = (
                f"启动 {run_id} 起始行 {start_line} 的续查入口不在最近一次"
                "快照的待补项中，请重新 GET /snapshot 获取有效入口。"
            )
            current = _compact_current(fresh)
        else:
            code = "missing_changed"
            message = (
                f"启动 {run_id} 起始行 {start_line} 的缺行在补交/更正后已变化，"
                "旧续查入口过期。请重新 GET /snapshot 获取新的总数与续查入口。"
            )
            current = _compact_current(fresh)
        raise PendingEntryStale(
            {
                "refresh_required": True,
                "stale": True,
                "code": code,
                "reason": code,
                "run_id": run_id,
                "start_line": start_line,
                "snapshot_path": snap_path,
                "message": message,
                "current": current,
                "entry": entry,
            }
        )

    ranges = fresh["missing_ranges"]
    # 游标按行号：取结束行在游标之后的区间；用上一页最后一个区间的
    # end_line 作为 next_after_line 即可严格翻页，对手工传入的游标也稳健
    # （跨过游标的区间会整段返回，符合"列出区间起止行"的语义）。
    remaining = [r for r in ranges if r["end_line"] > after_line]
    page_ranges = remaining[:limit]
    has_more = len(remaining) > limit
    next_after_line = page_ranges[-1]["end_line"] if has_more else None

    return {
        "run_id": run_id,
        "start_line": start_line,
        "reason": fresh["reason"],
        "awaiting_terminal": fresh["awaiting_terminal"],
        "missing_count": fresh["missing_count"],
        "missing_interval_count": len(ranges),
        "page": {
            "after_line": after_line,
            "limit": limit,
            "returned_intervals": len(page_ranges),
            "has_more": has_more,
            "next_after_line": next_after_line,
        },
        "ranges": [
            {
                "start_line": r["start_line"],
                "end_line": r["end_line"],
                "missing_line_count": r["end_line"] - r["start_line"] + 1,
            }
            for r in page_ranges
        ],
        "entry": entry,
        "snapshot_path": snap_path,
        "hint": (
            "缺行已归并为连续区间，按区间起止行向采集端申请补传即可；"
            "本接口与 /snapshot 都不逐行展开大缺口。"
        ),
    }
