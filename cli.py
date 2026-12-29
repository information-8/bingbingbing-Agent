"""冰冰冰命令行入口（作业 1、3、4、5）。

启动（使用 .vscode 指定的 Agents 环境）：
    python cli.py                      # 新建会话
    python cli.py --thread <thread_id> # 从 SQLite checkpoint 恢复指定会话

可用指令：
    停止            中途停止正在运行的任务（bash 子进程也会被终止），进度存入 checkpoint
    继续            从 checkpoint 的断点继续上次停止的任务（若停在审批处则进入审批）
    审批提示出现后： y 批准 / n 或 n 拒绝理由 拒绝
    /threads        列出 SQLite checkpoint 中所有可恢复的会话 ID
    /c              开启一个新会话（新 thread_id）
    /q 或 exit      退出（checkpoint 已保存，重启后可恢复）
"""

import argparse
import asyncio
import json
import os
import sqlite3
import threading
import uuid

from langchain.messages import HumanMessage
from langgraph.types import Command

from bingbing.graph import DEFAULT_DB_PATH, build_graph, create_checkpointer
from bingbing.runner import run_graph_stream, snapshot_to_dict
from bingbing.runtime import request_stop

STOP_WORDS = {"停止", "/stop", "stop"}
CONTINUE_WORDS = {"继续", "/resume", "continue"}
QUIT_WORDS = {"/q", "exit", "退出"}
YES_WORDS = {"y", "yes", "批准", "approve"}
NO_WORDS = {"n", "no", "拒绝", "reject"}


def _fmt_args_short(args: dict, limit: int = 300) -> str:
    s = json.dumps(args, ensure_ascii=False)
    return s if len(s) <= limit else s[:limit] + "…(已截断)"


async def main():
    parser = argparse.ArgumentParser(description="冰冰冰-Agent Coding Agent CLI")
    parser.add_argument("--thread", default=None, help="要恢复的会话 thread_id（默认新建）")
    parser.add_argument("--workspace", default=None, help="指定工作区目录（默认当前终端所在目录）")
    args = parser.parse_args()

    workspace = os.path.normpath(os.path.abspath(args.workspace)) if args.workspace else os.getcwd()
    if not os.path.isdir(workspace):
        raise SystemExit(f"工作区目录不存在：{workspace}")

    thread_id = args.thread or uuid.uuid4().hex[:12]
    loop = asyncio.get_running_loop()
    input_q: asyncio.Queue[str] = asyncio.Queue()

    def _input_reader():
        while True:
            try:
                line = input("❯ ")
            except (EOFError, KeyboardInterrupt):
                loop.call_soon_threadsafe(input_q.put_nowait, "/q")
                break
            loop.call_soon_threadsafe(input_q.put_nowait, line)

    threading.Thread(target=_input_reader, daemon=True).start()

    async with create_checkpointer(DEFAULT_DB_PATH) as saver:
        graph = build_graph(saver)

        def cfg():
            return {"configurable": {"thread_id": thread_id}}

        print("=" * 64)
        print("冰冰冰-Agent · LangGraph Coding Agent（已接入 SQLite checkpoint）")
        print(f"当前会话 thread_id: {thread_id}")
        print(f"当前工作区: {workspace}（可用 /cd <目录> 切换）")
        print("提示：输入「停止」可中断正在运行的任务，输入「继续」恢复；/q 退出；/threads 查看历史会话")
        print("=" * 64)

        snapshot = await graph.aget_state(cfg())
        info0 = snapshot_to_dict(snapshot)
        if info0["messages"]:
            print(f"已从 checkpoint 恢复会话（共 {len(info0['messages'])} 条消息，待办 {len(info0['todos'])} 项）")
            for m in info0["messages"][-4:]:
                if m["role"] == "user":
                    print(f"  [用户] {m['content'][:80]}")
                elif m["role"] == "assistant" and m.get("content"):
                    print(f"  [冰冰冰-Agent] {m['content'][:80]}")
            if info0["approvals"]:
                print("注意：该会话上次停在工具审批处，输入「继续」可进入审批处理。")

        async def emit_print(ev):
            et = ev["type"]
            if et == "assistant":
                if ev.get("content"):
                    print(f"\n⏺ {ev['content']}")
                for tc in ev.get("tool_calls") or []:
                    print(f"\n⏺ {tc['name'].capitalize()} {_fmt_args_short(tc['args'])}")
            elif et == "tool_result":
                short = str(ev.get("content", "")).replace("\n", " ")[:120]
                print(f"  ⎿  {short}")
            elif et == "todos":
                marks = {"pending": "[ ]", "in_progress": "[~]", "completed": "[x]"}
                print("  [Todo] " + " | ".join(f"{marks.get(i.get('status'), '[ ]')}{i.get('content')}" for i in ev["items"]))
            elif et == "stopped":
                print("\n⏹ 任务已停止，进度已写入 checkpoint。输入「继续」可从断点恢复。")
            elif et == "error":
                print(f"\n⏺ Error: {ev.get('message')}")
            elif et == "approval_required":
                print("\n⏸ 工具执行需要人工审批。")

        async def ask_approval(info) -> object:
            """展示审批详情并等待用户输入，返回 Command 或字符串 'quit'。"""
            while True:
                print("\n" + "-" * 56)
                for ap in info["approvals"]:
                    tool, args_d = ap.get("tool"), ap.get("args", {})
                    if tool == "bash":
                        print(f"审批 bash 命令:\n  $ {args_d.get('cmd')}")
                    elif tool == "write":
                        content = args_d.get("content", "")
                        preview = content[:200] + ("…" if len(content) > 200 else "")
                        print(f"审批 write 文件: {args_d.get('path')}\n  内容预览: {preview}")
                    else:
                        print(f"审批工具 {tool}: {args_d}")
                print("请输入 y 批准执行，n 拒绝（可写：n 理由）")
                ans = (await input_q.get()).strip()
                low = ans.lower()
                if ans in QUIT_WORDS or low in QUIT_WORDS:
                    return "quit"
                if low in YES_WORDS or ans in YES_WORDS:
                    return Command(resume={"action": "approve"})
                if low in NO_WORDS or ans in NO_WORDS:
                    return Command(resume={"action": "reject", "reason": ""})
                if low.startswith("n ") or low.startswith("reject "):
                    return Command(resume={"action": "reject", "reason": ans.split(" ", 1)[1]})
                if ans.startswith("拒绝") and len(ans) > 2:
                    return Command(resume={"action": "reject", "reason": ans[2:].lstrip("，,：:")})
                print("未识别的输入，请输入 y 或 n。")

        async def run_turn(payload) -> str:
            """执行图直到本轮结束或停止；途中响应「停止」，停在审批处则交互询问。"""
            while True:
                run_task = asyncio.create_task(run_graph_stream(graph, thread_id, payload, emit_print, workspace=workspace))
                grace_until = None

                while not run_task.done():
                    get_task = asyncio.create_task(input_q.get())
                    timeout = max(0.05, grace_until - loop.time()) if grace_until is not None else None
                    done, _ = await asyncio.wait(
                        {run_task, get_task}, timeout=timeout, return_when=asyncio.FIRST_COMPLETED
                    )
                    if get_task in done:
                        text = get_task.result().strip()
                        low = text.lower()
                        if text in STOP_WORDS or low in STOP_WORDS:
                            request_stop(thread_id)
                            print("\n（收到停止指令，正在中止当前步骤…）")
                            if grace_until is None:
                                grace_until = loop.time() + 3.0
                        elif text in QUIT_WORDS or low in QUIT_WORDS:
                            request_stop(thread_id)
                            run_task.cancel()
                            try:
                                await run_task
                            except BaseException:
                                pass
                            return "quit"
                        else:
                            print(f"（任务运行中，收到「{text}」；如需打断请先输入「停止」）")
                    else:
                        get_task.cancel()
                        try:
                            await get_task
                        except BaseException:
                            pass
                        if grace_until is not None:
                            # 优雅停止超过宽限期仍未退出，强制取消任务
                            run_task.cancel()
                            break
                try:
                    await run_task
                except BaseException:
                    pass

                snap = await graph.aget_state(cfg())
                info = snapshot_to_dict(snap)
                if info["approvals"] and info["next"]:
                    decision = await ask_approval(info)
                    if decision == "quit":
                        return "quit"
                    payload = decision
                    continue
                return "done"

        while True:
            try:
                raw = (await input_q.get()).strip()
            except (KeyboardInterrupt, asyncio.CancelledError):
                break
            if not raw:
                continue
            low = raw.lower()

            if raw in QUIT_WORDS or low in QUIT_WORDS:
                break
            if raw in STOP_WORDS or low in STOP_WORDS:
                print("当前没有正在运行的任务。")
                continue
            if raw == "/c":
                thread_id = uuid.uuid4().hex[:12]
                print(f"已开启新会话 thread_id: {thread_id}")
                continue
            if raw.startswith("/cd"):
                target = raw[3:].strip().strip('"')
                if not target:
                    print(f"当前工作区: {workspace}")
                    continue
                cand = target if os.path.isabs(target) else os.path.join(workspace, target)
                cand = os.path.normpath(os.path.abspath(cand))
                if os.path.isdir(cand):
                    workspace = cand
                    print(f"已切换工作区: {workspace}")
                else:
                    print(f"目录不存在: {cand}")
                continue
            if raw == "/threads":
                conn = sqlite3.connect(DEFAULT_DB_PATH)
                rows = [r[0] for r in conn.execute("SELECT thread_id FROM checkpoints GROUP BY thread_id ORDER BY MAX(rowid) DESC LIMIT 20")]
                conn.close()
                print("可恢复的会话 thread_id（可用 python cli.py --thread <id> 恢复）：")
                for r in rows:
                    print(f"  - {r}{'  (当前)' if r == thread_id else ''}")
                continue

            if raw in CONTINUE_WORDS or low in CONTINUE_WORDS:
                snap = await graph.aget_state(cfg())
                info = snapshot_to_dict(snap)
                if info["approvals"] and info["next"]:
                    decision = await ask_approval(info)
                    if decision == "quit":
                        break
                    outcome = await run_turn(decision)
                else:
                    outcome = await run_turn(None)
                if outcome == "quit":
                    break
                continue

            outcome = await run_turn({"messages": [HumanMessage(content=raw)]})
            if outcome == "quit":
                break

        print("再见！会话进度已保存在 bingbing_checkpoints.db，下次可用 --thread 恢复。")


if __name__ == "__main__":
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        pass
