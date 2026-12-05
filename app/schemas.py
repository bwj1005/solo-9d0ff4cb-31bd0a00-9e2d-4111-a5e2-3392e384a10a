"""Pydantic 请求/响应模型。"""

from __future__ import annotations

from typing import Any

from pydantic import BaseModel, Field


class LogLine(BaseModel):
    run_id: str = Field(..., min_length=1, description="启动编号（容器副本启动序号）")
    line_no: int = Field(..., ge=1, description="stderr 中的行号，从 1 开始")
    content: str = Field(..., description="该行原文，不含行尾换行")


class BatchIngestRequest(BaseModel):
    batch_id: str = Field(..., min_length=1, description="本次提交批次编号")
    lines: list[LogLine] = Field(..., min_length=1)


class CorrectionRequest(BaseModel):
    content: str = Field(..., description="该行更正后的原文")


class HealthResponse(BaseModel):
    status: str
    db: str


class SnapshotMeta(BaseModel):
    snapshot_seq: int
    snapshot_at: str
    recalculated_runs: list[str]
    total_groups: int
    total_stacks: int
    total_pending: int
    missing_lines_threshold: int = Field(
        128,
        description="缺行总数不超过该值时 pending[].missing_lines 逐行返回；"
        "超过则只给 missing_count 与 missing_continuation 续查入口",
    )


class StackOut(BaseModel):
    run_id: str
    start_line: int
    terminal_line: int
    exception_type: str
    exception_message: str
    last_file: str
    last_line: int
    frames: list[dict[str, Any]]


class GroupOut(BaseModel):
    group_id: int
    exception_type: str
    last_file: str
    last_line: int
    stack_count: int
    stacks: list[StackOut]


class MissingContinuationOut(BaseModel):
    """续查入口：值班员按此 URL 分页拉取缺行区间。"""

    path: str = Field(..., description="续查接口路径（不含查询串）")
    url: str = Field(..., description="可直接 GET 的首页 URL（含默认分页参数）")
    method: str = "GET"
    cursor_param: str = Field("after_line", description="行号游标查询参数名")
    limit_param: str = Field("limit", description="每页区间数查询参数名")
    default_limit: int
    max_limit: int


class PendingOut(BaseModel):
    run_id: str
    start_line: int
    through_line: int
    missing_lines: list[int] | None = Field(
        None,
        description="缺行逐行列表；仅当 missing_count <= 128 时返回（与旧版一致）。"
        "大缺口为 null，请改用 missing_count + missing_continuation。",
    )
    missing_count: int = Field(0, description="缺行总数（按整数行号计，不逐行展开）")
    missing_interval_count: int = Field(
        0, description="缺行连续区间数量；区间数只与已收到行数相关"
    )
    missing_continuation: MissingContinuationOut | None = Field(
        None, description="缺行超过 128 行时的续查入口；小缺口为 null"
    )
    awaiting_terminal: bool
    reason: str
    frames: list[dict[str, Any]]


class SnapshotResponse(BaseModel):
    snapshot: SnapshotMeta
    groups: list[GroupOut]
    pending: list[PendingOut]


class MissingRangeOut(BaseModel):
    start_line: int = Field(..., description="缺行区间起始行号（含）")
    end_line: int = Field(..., description="缺行区间结束行号（含）")
    missing_line_count: int = Field(..., description="该区间内缺行数量 = end-start+1")


class MissingRangesPageOut(BaseModel):
    """续查接口单页：按行号游标分页列出缺行区间，不逐行展开大缺口。"""

    run_id: str
    start_line: int
    reason: str
    awaiting_terminal: bool
    missing_count: int
    missing_interval_count: int
    page: dict[str, Any]
    ranges: list[MissingRangeOut]
    entry: MissingContinuationOut
    snapshot_path: str
    hint: str
