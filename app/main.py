"""FastAPI 入口。

端点
----
POST /logs/batches        分批接收 stderr 行（允许乱序、跨批补交）
PUT  /runs/{run_id}/lines/{line_no}  按启动编号+行号更正原文
GET  /snapshot            同事务快照：分组计数、组内堆栈、待补项 + 本次重算的启动编号
GET  /pending/{run_id}/{start_line}/missing-ranges
                          大缺口续查：按行号游标分页列出缺行连续区间的起止行；
                          补交后入口过期时返回 409 + refresh_required，提示重查 /snapshot
GET  /runs/{run_id}/lines 查看某启动编号当前原文
GET  /health              健康检查
GET  /docs                Swagger UI 演示页
"""

from __future__ import annotations

import os
from contextlib import asynccontextmanager

from fastapi import Depends, FastAPI, HTTPException, Query
from fastapi.responses import JSONResponse, RedirectResponse

from . import database
from .schemas import (
    BatchIngestRequest,
    CorrectionRequest,
    HealthResponse,
    MissingRangesPageOut,
    SnapshotResponse,
)


def _db_path() -> str:
    # 每次请求读取，便于测试通过环境变量切换临时库
    return os.environ.get("GROUPER_DB", "/data/grouper.db")


@asynccontextmanager
async def lifespan(app: FastAPI):
    conn = database.connect(_db_path())
    try:
        database.init_db(conn)
    finally:
        conn.close()
    yield


app = FastAPI(
    title="异常归组 API",
    description=(
        "接收容器副本乱序补交的普通 Python 堆栈 stderr，"
        "按异常类型与最后一帧文件/行号归组；缺行列入待补；"
        "支持按 (启动编号, 行号) 更正原文并增量重算。"
    ),
    version="1.0.0",
    lifespan=lifespan,
)


def get_conn():
    conn = database.connect(_db_path())
    try:
        yield conn
    finally:
        conn.close()


@app.get("/", include_in_schema=False)
def root():
    return RedirectResponse(url="/docs")


@app.get("/health", response_model=HealthResponse, tags=["meta"])
def health():
    return {"status": "ok", "db": _db_path()}


@app.post("/logs/batches", tags=["ingest"])
def ingest_batch(request: BatchIngestRequest, conn=Depends(get_conn)):
    result = database.ingest_batch(
        conn,
        request.batch_id,
        [item.model_dump() for item in request.lines],
    )
    return result


@app.put("/runs/{run_id}/lines/{line_no}", tags=["ingest"])
def correct_line(run_id: str, line_no: int, request: CorrectionRequest,
                 conn=Depends(get_conn)):
    if line_no < 1:
        raise HTTPException(status_code=422, detail="line_no 必须 >= 1")
    result = database.correct_line(conn, run_id, line_no, request.content)
    if result is None:
        raise HTTPException(
            status_code=404,
            detail=f"启动 {run_id} 的第 {line_no} 行不存在，无法更正（请先摄入）",
        )
    return result


@app.get("/snapshot", response_model=SnapshotResponse, tags=["query"])
def snapshot(run_id: str | None = None, conn=Depends(get_conn)):
    return database.get_snapshot(conn, run_id)


@app.get(
    "/pending/{run_id}/{start_line}/missing-ranges",
    response_model=MissingRangesPageOut,
    tags=["query"],
    summary="分页列出待补项的缺行区间（大缺口续查入口）",
    responses={
        404: {"description": "启动编号不存在"},
        409: {
            "description": "旧入口已过期：补交后待补项消失或缺行发生变化，"
            "响应体含 refresh_required=true 与 snapshot_path，需重查 /snapshot"
        },
    },
)
def missing_ranges(
    run_id: str,
    start_line: int,
    after_line: int = Query(
        0, ge=0, description="行号游标：只返回结束行在该值之后的区间；"
        "用上一页 page.next_after_line 翻页"
    ),
    limit: int = Query(
        database.MISSING_RANGES_PAGE_DEFAULT,
        ge=1,
        le=database.MISSING_RANGES_PAGE_MAX,
        description="每页最多返回的缺行区间数（不是缺行数）",
    ),
    conn=Depends(get_conn),
):
    if start_line < 1:
        raise HTTPException(status_code=422, detail="start_line 必须 >= 1")
    if not database.run_exists(conn, run_id):
        raise HTTPException(
            status_code=404, detail=f"启动 {run_id} 不存在"
        )
    try:
        return database.query_missing_ranges(
            conn, run_id, start_line, after_line, limit
        )
    except database.PendingEntryStale as stale:
        # 结构化过期提示：顶层字段 refresh_required / code / snapshot_path，
        # 值班员或采集脚本据此重新拉 /snapshot 获取新入口。
        return JSONResponse(status_code=409, content=stale.payload)


@app.get("/runs/{run_id}/lines", tags=["query"])
def get_run_lines(run_id: str, conn=Depends(get_conn)):
    if not database.run_exists(conn, run_id):
        raise HTTPException(status_code=404, detail=f"启动 {run_id} 不存在")
    return {"run_id": run_id, "lines": database.list_lines(conn, run_id)}
