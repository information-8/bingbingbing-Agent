"""冰冰冰-Agent FastAPI 后端（作业 2、3、4、5 的 Web 服务）。

启动方式（使用 .vscode 指定的 Agents 环境）：
    python server.py
然后浏览器打开 http://127.0.0.1:8000
"""

import asyncio
import json
import os
import subprocess
import sys
import time
import uuid
from contextlib import asynccontextmanager

import aiosqlite
import uvicorn
from fastapi import FastAPI, HTTPException
from fastapi.responses import FileResponse, StreamingResponse
from langchain.messages import HumanMessage
from langgraph.types import Command
from pydantic import BaseModel

from bingbing.graph import DEFAULT_DB_PATH, build_graph, create_checkpointer
from bingbing.runner import collect_interrupts, run_graph_stream, snapshot_to_dict
from bingbing.runtime import request_stop

BASE_DIR = os.path.dirname(os.path.abspath(__file__))
STATIC_DIR = os.path.join(BASE_DIR, "static")

# 内存中的运行态：正在执行的 asyncio.Task 与 SSE 订阅队列
RUNNING_TASKS: dict[str, asyncio.Task] = {}
SUBSCRIBERS: dict[str, set[asyncio.Queue]] = {}

STATE = {"graph": None, "saver": None, "meta_db": None}

STOP_KEYWORDS = {"停止", "/stop", "stop"}
CONTINUE_KEYWORDS = {"继续", "/resume", "continue"}


async def update_meta(
    thread_id: str,
    status: str | None = None,
    title: str | None = None,
    workspace: str | None = None,
):
    db = STATE["meta_db"]
    now = time.time()
    async with db.execute("SELECT thread_id FROM sessions WHERE thread_id = ?", (thread_id,)) as cur:
        exists = await cur.fetchone()
    if exists:
        fields, values = [], []
        if status is not None:
            fields.append("status = ?")
            values.append(status)
        if title is not None:
            fields.append("title = ?")
            values.append(title)
        if workspace is not None:
            fields.append("workspace = ?")
            values.append(workspace)
        if fields:
            fields.append("updated_at = ?")
            values.extend([now, thread_id])
            await db.execute(f"UPDATE sessions SET {', '.join(fields)} WHERE thread_id = ?", tuple(values))
    else:
        await db.execute(
            "INSERT INTO sessions (thread_id, title, status, created_at, updated_at, workspace) VALUES (?, ?, ?, ?, ?, ?)",
            (thread_id, title or "新会话", status or "idle", now, now, workspace),
        )
    await db.commit()


async def get_meta(thread_id: str):
    async with STATE["meta_db"].execute(
        "SELECT thread_id, title, status, created_at, updated_at, workspace FROM sessions WHERE thread_id = ?",
        (thread_id,),
    ) as cur:
        row = await cur.fetchone()
    if not row:
        return None
    return {
        "thread_id": row[0], "title": row[1], "status": row[2],
        "created_at": row[3], "updated_at": row[4], "workspace": row[5],
    }


def normalize_workspace(path: str) -> str:
    """校验并规范化工作区路径，必须是真实存在的目录。"""
    p = os.path.normpath(os.path.abspath(os.path.expanduser((path or "").strip().strip('"'))))
    if not os.path.isdir(p):
        raise HTTPException(status_code=400, detail=f"目录不存在或不可访问：{p}")
    return p


def workspace_name(path: str | None) -> str:
    if not path:
        return "未选择"
    p = path.rstrip("/\\")
    return os.path.basename(p) or p


async def get_default_workspace() -> str:
    """默认工作区：最近使用过的工作区优先，否则用项目目录。"""
    async with STATE["meta_db"].execute(
        "SELECT path FROM recent_workspaces ORDER BY last_used DESC LIMIT 1"
    ) as cur:
        row = await cur.fetchone()
    if row and os.path.isdir(row[0]):
        return row[0]
    return BASE_DIR


async def touch_recent_workspace(path: str):
    db = STATE["meta_db"]
    await db.execute(
        "INSERT INTO recent_workspaces (path, name, last_used) VALUES (?, ?, ?) "
        "ON CONFLICT(path) DO UPDATE SET last_used = excluded.last_used",
        (path, workspace_name(path), time.time()),
    )
    # 最多保留 12 个最近工作区
    await db.execute(
        "DELETE FROM recent_workspaces WHERE path NOT IN "
        "(SELECT path FROM recent_workspaces ORDER BY last_used DESC LIMIT 12)"
    )
    await db.commit()


async def get_session_workspace(thread_id: str) -> str:
    meta = await get_meta(thread_id)
    ws = meta.get("workspace") if meta else None
    if ws and os.path.isdir(ws):
        return ws
    return await get_default_workspace()


async def broadcast(thread_id: str, event: dict):
    """把运行事件推送给该会话所有 SSE 订阅者，并同步更新会话元数据状态。"""
    event = {**event, "ts": time.time()}
    status_map = {"approval_required": "approval", "done": "idle", "stopped": "stopped", "error": "error"}
    if event["type"] in status_map:
        await update_meta(thread_id, status=status_map[event["type"]])
    for q in list(SUBSCRIBERS.get(thread_id, ())):
        q.put_nowait(event)


def is_running(thread_id: str) -> bool:
    task = RUNNING_TASKS.get(thread_id)
    return task is not None and not task.done()


def start_background_run(thread_id: str, payload, workspace: str | None = None):
    """启动一个后台图执行任务；事件通过闭包 emit 广播到前端。"""
    graph = STATE["graph"]

    async def emit(event: dict):
        await broadcast(thread_id, event)

    task = asyncio.create_task(run_graph_stream(graph, thread_id, payload, emit, workspace=workspace))
    RUNNING_TASKS[thread_id] = task

    def _cleanup(t: asyncio.Task):
        if RUNNING_TASKS.get(thread_id) is t:
            RUNNING_TASKS.pop(thread_id, None)

    task.add_done_callback(_cleanup)


async def _delayed_cancel(task: asyncio.Task, delay: float = 2.5):
    """宽限期后若任务仍未退出（如卡在 LLM 网络请求），再强制取消。"""
    try:
        await asyncio.sleep(delay)
        if not task.done():
            task.cancel()
    except asyncio.CancelledError:
        pass


async def stop_session(thread_id: str) -> dict:
    """停止指定会话：优先置停止标志让节点与 bash 子进程自行干净中止，必要时兜底取消任务。"""
    was_running = is_running(thread_id)
    request_stop(thread_id)
    task = RUNNING_TASKS.get(thread_id)
    if task and not task.done():
        asyncio.create_task(_delayed_cancel(task, delay=2.5))
    await update_meta(thread_id, status="stopped")
    # 广播 stopped 事件让前端立刻更新按钮；前端对重复 stopped 处理幂等
    for q in list(SUBSCRIBERS.get(thread_id, ())):
        q.put_nowait({"type": "stopped", "thread_id": thread_id, "ts": time.time()})
    return {"thread_id": thread_id, "status": "stopped", "was_running": was_running}


async def resume_session(thread_id: str) -> dict:
    """继续被停止的任务：以 None 作为输入调用图，从 checkpoint 的上次中断处接着执行。"""
    old_task = RUNNING_TASKS.get(thread_id)
    if old_task and not old_task.done():
        # 刚点完「停止」就点「继续」时，等旧任务完成收尾（其 finally 会清理停止标志）
        request_stop(thread_id)
        try:
            await asyncio.wait_for(asyncio.shield(old_task), timeout=4.0)
        except BaseException:
            pass

    graph = STATE["graph"]
    cfg = {"configurable": {"thread_id": thread_id}}
    snapshot = await graph.aget_state(cfg)
    if not snapshot.values or not snapshot.values.get("messages"):
        raise HTTPException(status_code=400, detail="该会话还没有对话内容，无法恢复")

    pending = collect_interrupts(snapshot) if snapshot.next else []
    if pending:
        raise HTTPException(status_code=409, detail="当前有 bash/write 工具正在等待审批，请先点击「批准」或「拒绝」")

    meta = await get_meta(thread_id)
    ws = meta.get("workspace") if meta else None
    ws = ws if ws and os.path.isdir(ws) else await get_default_workspace()
    # 只有上次确实是被停止（而非正常结束或审批挂起）时才允许从断点继续
    if meta and meta["status"] == "stopped":
        await update_meta(thread_id, status="running")
        start_background_run(thread_id, None, workspace=ws)
        return {"thread_id": thread_id, "status": "running", "message": "已从断点继续任务"}

    return {
        "thread_id": thread_id,
        "status": meta["status"] if meta else "idle",
        "message": "当前任务已完成或不在停止状态，可直接输入新指令继续对话",
    }


@asynccontextmanager
async def lifespan(app: FastAPI):
    saver_cm = create_checkpointer(DEFAULT_DB_PATH)
    saver = await saver_cm.__aenter__()
    STATE["saver"] = saver
    STATE["graph"] = build_graph(saver)

    meta_db = await aiosqlite.connect(DEFAULT_DB_PATH)
    await meta_db.execute("PRAGMA journal_mode=WAL")
    await meta_db.execute(
        """CREATE TABLE IF NOT EXISTS sessions (
            thread_id TEXT PRIMARY KEY,
            title TEXT NOT NULL,
            status TEXT NOT NULL DEFAULT 'idle',
            created_at REAL NOT NULL,
            updated_at REAL NOT NULL,
            workspace TEXT
        )"""
    )
    # 兼容旧数据库：没有 workspace 列时补上
    async with meta_db.execute("PRAGMA table_info(sessions)") as cur:
        cols = [r[1] for r in await cur.fetchall()]
    if "workspace" not in cols:
        await meta_db.execute("ALTER TABLE sessions ADD COLUMN workspace TEXT")

    await meta_db.execute(
        """CREATE TABLE IF NOT EXISTS recent_workspaces (
            path TEXT PRIMARY KEY,
            name TEXT NOT NULL,
            last_used REAL NOT NULL
        )"""
    )
    # 首次启动时预置常用目录作为候选工作区（对应 WorkBuddy 下拉列表）
    async with meta_db.execute("SELECT COUNT(*) FROM recent_workspaces") as cur:
        count_row = await cur.fetchone()
    if count_row and count_row[0] == 0:
        now = time.time()
        candidates = [
            BASE_DIR,
            os.path.join(os.path.dirname(BASE_DIR), "Agent"),
            os.path.join(os.path.dirname(BASE_DIR), "Python基础"),
            os.path.dirname(BASE_DIR),
        ]
        for i, cand in enumerate(candidates):
            if os.path.isdir(cand):
                await meta_db.execute(
                    "INSERT OR IGNORE INTO recent_workspaces (path, name, last_used) VALUES (?, ?, ?)",
                    (os.path.normpath(cand), workspace_name(cand), now - i),
                )
    await meta_db.commit()
    STATE["meta_db"] = meta_db

    yield

    for t in list(RUNNING_TASKS.values()):
        if not t.done():
            t.cancel()
    await meta_db.close()
    await saver_cm.__aexit__(None, None, None)


app = FastAPI(title="冰冰冰-Agent", lifespan=lifespan)


class ChatRequest(BaseModel):
    thread_id: str | None = None
    message: str
    workspace: str | None = None


class ApprovalRequest(BaseModel):
    thread_id: str
    action: str  # "approve" or "reject"
    reason: str = ""


class ThreadRequest(BaseModel):
    thread_id: str


class WorkspaceRequest(BaseModel):
    thread_id: str
    path: str


class PickFolderRequest(BaseModel):
    initial_dir: str = ""


@app.get("/")
async def index():
    return FileResponse(os.path.join(STATIC_DIR, "index.html"))


@app.get("/api/sessions")
async def list_sessions():
    async with STATE["meta_db"].execute(
        "SELECT thread_id, title, status, created_at, updated_at, workspace FROM sessions ORDER BY updated_at DESC"
    ) as cur:
        rows = await cur.fetchall()
    result = []
    for r in rows:
        tid = r[0]
        status = "running" if is_running(tid) else r[2]
        result.append({
            "thread_id": tid,
            "title": r[1],
            "status": status,
            "created_at": r[3],
            "updated_at": r[4],
            "workspace": r[5],
            "workspace_name": workspace_name(r[5]) if r[5] else "",
        })
    return {"sessions": result}


@app.get("/api/workspaces")
async def list_workspaces():
    """最近使用的工作区列表（供「选择工作区」下拉菜单展示）。"""
    async with STATE["meta_db"].execute(
        "SELECT path, name, last_used FROM recent_workspaces ORDER BY last_used DESC"
    ) as cur:
        rows = await cur.fetchall()
    items = [
        {"path": r[0], "name": r[1], "last_used": r[2], "exists": os.path.isdir(r[0])}
        for r in rows
    ]
    default_ws = await get_default_workspace()
    return {"workspaces": items, "default": default_ws}


@app.post("/api/workspace")
async def set_workspace(req: WorkspaceRequest):
    """为指定会话设置工作区目录。"""
    ws = normalize_workspace(req.path)
    if is_running(req.thread_id):
        raise HTTPException(status_code=409, detail="任务正在运行中，请先停止任务再切换工作区")
    await update_meta(req.thread_id, workspace=ws)
    await touch_recent_workspace(ws)
    return {
        "thread_id": req.thread_id,
        "workspace": ws,
        "workspace_name": workspace_name(ws),
    }


PICK_LOCK = asyncio.Lock()


@app.post("/api/pick-folder")
async def pick_folder_dialog(req: PickFolderRequest):
    """调用 Windows 原生文件资源管理器对话框让用户选文件夹，返回选中的路径。"""
    if PICK_LOCK.locked():
        raise HTTPException(status_code=409, detail="文件夹选择窗口已经打开，请在弹出的资源管理器窗口中选择")

    initial = req.initial_dir if req.initial_dir and os.path.isdir(req.initial_dir) else BASE_DIR

    def _run():
        return subprocess.run(
            [sys.executable, "-m", "bingbing.picker_win", initial],
            cwd=BASE_DIR,
            capture_output=True,
            timeout=180,
        )

    async with PICK_LOCK:
        try:
            proc = await asyncio.wait_for(asyncio.to_thread(_run), timeout=185)
        except (asyncio.TimeoutError, subprocess.TimeoutExpired):
            raise HTTPException(status_code=408, detail="文件夹选择超时，已关闭窗口")

    if proc.returncode != 0:
        err = (proc.stderr or b"").decode("utf-8", errors="replace").strip()
        raise HTTPException(status_code=500, detail=f"打开文件夹选择器失败：{err[:200]}")

    selected = (proc.stdout or b"").decode("utf-8", errors="replace").strip()
    if not selected:
        return {"path": None, "cancelled": True}
    ws = normalize_workspace(selected)
    return {"path": ws, "cancelled": False}


@app.get("/api/fs/list")
async def list_local_dirs(path: str = ""):
    """浏览本地目录（供「选择本地文件夹」弹窗逐级选择目录）。"""
    if os.name == "nt":
        try:
            drives = os.listdrives()
        except AttributeError:
            drives = [f"{chr(c)}:\\" for c in range(ord("A"), ord("Z") + 1) if os.path.exists(f"{chr(c)}:\\")]
    else:
        drives = ["/"]

    if not path.strip():
        entries = [{"name": d, "path": d} for d in drives]
        return {"path": "", "parent": None, "dirs": entries, "drives": drives}

    target = normalize_workspace(path)
    dirs = []
    try:
        with os.scandir(target) as it:
            for entry in it:
                try:
                    if entry.is_dir(follow_symlinks=False) and not entry.name.startswith("."):
                        dirs.append({"name": entry.name, "path": os.path.normpath(entry.path)})
                except OSError:
                    continue
    except PermissionError:
        raise HTTPException(status_code=403, detail=f"没有权限读取目录：{target}")
    dirs.sort(key=lambda d: d["name"].lower())

    parent = os.path.dirname(target.rstrip("\\/")) or target
    if parent == target.rstrip("\\/") or target.rstrip("\\/") in [d.rstrip("\\/") for d in drives]:
        parent = ""
    return {
        "path": target,
        "parent": parent if parent != target else "",
        "dirs": dirs[:300],
        "drives": drives,
    }


@app.get("/api/sessions/{thread_id}")
async def get_session(thread_id: str):
    graph = STATE["graph"]
    snapshot = await graph.aget_state({"configurable": {"thread_id": thread_id}})
    data = snapshot_to_dict(snapshot, running=is_running(thread_id))

    meta = await get_meta(thread_id)
    # 如果上次运行是被中途停止（next 可能为空），以元数据里持久化的 stopped 状态为准
    if not is_running(thread_id) and meta and meta["status"] == "stopped" and not data["approvals"]:
        data["status"] = "stopped"
    elif not is_running(thread_id) and meta and meta["status"] == "approval" and data["approvals"]:
        data["status"] = "approval"

    ws = meta.get("workspace") if meta else None
    if not ws or not os.path.isdir(ws):
        ws = await get_default_workspace()

    return {
        "thread_id": thread_id,
        "title": meta["title"] if meta else "历史会话",
        "workspace": ws,
        "workspace_name": workspace_name(ws),
        **data,
    }


@app.delete("/api/sessions/{thread_id}")
async def delete_session(thread_id: str):
    if is_running(thread_id):
        await stop_session(thread_id)
        await asyncio.sleep(0.2)
    await STATE["saver"].adelete_thread(thread_id)
    await STATE["meta_db"].execute("DELETE FROM sessions WHERE thread_id = ?", (thread_id,))
    await STATE["meta_db"].commit()
    return {"ok": True}


@app.post("/api/chat")
async def chat(req: ChatRequest):
    """发送普通消息，或直接输入「停止」「继续」指令。"""
    message = req.message.strip()
    if not message:
        raise HTTPException(status_code=400, detail="消息不能为空")

    if message in STOP_KEYWORDS:
        if not req.thread_id:
            return {"status": "idle", "message": "当前没有正在运行的任务"}
        return await stop_session(req.thread_id)

    if message in CONTINUE_KEYWORDS:
        if not req.thread_id:
            raise HTTPException(status_code=400, detail="没有可继续的会话")
        return await resume_session(req.thread_id)

    thread_id = req.thread_id or uuid.uuid4().hex[:12]
    if is_running(thread_id):
        raise HTTPException(status_code=409, detail="任务正在运行中，请先输入「停止」或点击停止按钮")

    graph = STATE["graph"]
    snapshot = await graph.aget_state({"configurable": {"thread_id": thread_id}})
    if snapshot.next and collect_interrupts(snapshot):
        raise HTTPException(status_code=409, detail="当前有 bash/write 工具等待审批，请先处理审批")

    meta = await get_meta(thread_id)
    if req.workspace:
        ws = normalize_workspace(req.workspace)
    else:
        ws = (meta.get("workspace") if meta else None)
        if not ws or not os.path.isdir(ws):
            ws = await get_default_workspace()
    await touch_recent_workspace(ws)
    title = meta["title"] if meta and meta["title"] != "新会话" else message[:24]
    await update_meta(thread_id, status="running", title=title, workspace=ws)
    start_background_run(thread_id, {"messages": [HumanMessage(content=message)]}, workspace=ws)
    return {"thread_id": thread_id, "status": "running", "workspace": ws}


@app.post("/api/approve")
async def approve(req: ApprovalRequest):
    """人工审批 resume：把 approve/reject 决策传回 interrupt 处继续执行。"""
    if req.action not in ("approve", "reject"):
        raise HTTPException(status_code=400, detail="action 必须是 approve 或 reject")
    if is_running(req.thread_id):
        raise HTTPException(status_code=409, detail="任务正在运行中")

    graph = STATE["graph"]
    snapshot = await graph.aget_state({"configurable": {"thread_id": req.thread_id}})
    if not snapshot.next or not collect_interrupts(snapshot):
        raise HTTPException(status_code=409, detail="当前没有等待审批的操作")

    await broadcast(req.thread_id, {
        "type": "approval_decided",
        "thread_id": req.thread_id,
        "action": req.action,
    })
    await update_meta(req.thread_id, status="running")
    ws = await get_session_workspace(req.thread_id)
    start_background_run(
        req.thread_id,
        Command(resume={"action": req.action, "reason": req.reason}),
        workspace=ws,
    )
    return {"thread_id": req.thread_id, "status": "running"}


@app.post("/api/stop")
async def stop_api(req: ThreadRequest):
    return await stop_session(req.thread_id)


@app.post("/api/resume")
async def resume_api(req: ThreadRequest):
    return await resume_session(req.thread_id)


@app.get("/api/events/{thread_id}")
async def sse_events(thread_id: str):
    """SSE 实时事件流：推送模型回复、工具调用、审批请求、停止/完成状态。"""
    queue: asyncio.Queue = asyncio.Queue(maxsize=1000)
    SUBSCRIBERS.setdefault(thread_id, set()).add(queue)

    async def event_generator():
        try:
            yield f"data: {json.dumps({'type': 'connected', 'thread_id': thread_id}, ensure_ascii=False)}\n\n"
            while True:
                try:
                    event = await asyncio.wait_for(queue.get(), timeout=15.0)
                    yield f"data: {json.dumps(event, ensure_ascii=False)}\n\n"
                except asyncio.TimeoutError:
                    yield ": ping\n\n"
        except asyncio.CancelledError:
            pass
        finally:
            subs = SUBSCRIBERS.get(thread_id)
            if subs is not None:
                subs.discard(queue)
                if not subs:
                    SUBSCRIBERS.pop(thread_id, None)

    return StreamingResponse(
        event_generator(),
        media_type="text/event-stream",
        headers={"Cache-Control": "no-cache", "X-Accel-Buffering": "no"},
    )


if __name__ == "__main__":
    uvicorn.run("server:app", host="127.0.0.1", port=8000, reload=False)
