"""把状态图的流式输出翻译成统一事件，供 FastAPI（SSE）和 CLI 共同使用。"""

import asyncio
from typing import Any, Awaitable, Callable

from langchain.messages import AIMessage, HumanMessage, SystemMessage, ToolMessage

from .runtime import AgentStopped, clear_stop

EmitFn = Callable[[dict[str, Any]], Awaitable[None]]


def _text_of(content: Any) -> str:
    if isinstance(content, str):
        return content
    if isinstance(content, list):
        return "".join(
            part.get("text", "") if isinstance(part, dict) else str(part)
            for part in content
        )
    return str(content or "")


async def run_graph_stream(graph, thread_id: str, payload: Any, emit: EmitFn, workspace: str | None = None) -> None:
    """后台执行一次图任务（新消息 / Command(resume=...) / None 断点续跑），通过 emit 推送事件。

    - 正常遇到 interrupt：发送 approval_required 事件，图状态已存入 checkpoint。
    - 正常跑完：发送 done 事件。
    - 被停止（AgentStopped 或任务被取消）：发送 stopped 事件，状态保留在 checkpoint 供「继续」。
    """
    clear_stop(thread_id)
    config = {
        "configurable": {"thread_id": thread_id, "workspace": workspace},
        "recursion_limit": 100,
    }
    try:
        async for chunk in graph.astream(payload, config=config, stream_mode="updates"):
            if "llm_call" in chunk and chunk["llm_call"]:
                data = chunk["llm_call"]
                for msg in data.get("messages", []):
                    content = _text_of(msg.content)
                    tool_calls = getattr(msg, "tool_calls", None) or []
                    if content or tool_calls:
                        await emit({
                            "type": "assistant",
                            "thread_id": thread_id,
                            "content": content,
                            "tool_calls": [
                                {"id": tc["id"], "name": tc["name"], "args": tc["args"]}
                                for tc in tool_calls
                            ],
                        })
            elif "tool_node" in chunk and chunk["tool_node"]:
                data = chunk["tool_node"]
                for msg in data.get("messages", []):
                    if isinstance(msg, ToolMessage):
                        await emit({
                            "type": "tool_result",
                            "thread_id": thread_id,
                            "tool_call_id": msg.tool_call_id,
                            "name": msg.name,
                            "content": _text_of(msg.content),
                        })
                if "todos" in data:
                    await emit({
                        "type": "todos",
                        "thread_id": thread_id,
                        "items": data["todos"],
                    })

        # 图本轮执行暂停或结束，检查是否停在审批 interrupt 上
        snapshot = await graph.aget_state(config)
        approvals = collect_interrupts(snapshot)
        if approvals:
            await emit({
                "type": "approval_required",
                "thread_id": thread_id,
                "approvals": approvals,
            })
        else:
            await emit({"type": "done", "thread_id": thread_id})

    except AgentStopped:
        await emit({"type": "stopped", "thread_id": thread_id})
    except asyncio.CancelledError:
        # 外部取消任务（如停止按钮直接 cancel）：checkpoint 已保存到上一节点边界
        try:
            await emit({"type": "stopped", "thread_id": thread_id})
        except Exception:
            pass
        raise
    except Exception as e:
        await emit({
            "type": "error",
            "thread_id": thread_id,
            "message": f"{type(e).__name__}: {e}",
        })
    finally:
        clear_stop(thread_id)


def collect_interrupts(snapshot) -> list[dict]:
    """从状态快照的 tasks 中提取所有待处理的 interrupt 内容。"""
    approvals = []
    for task in getattr(snapshot, "tasks", ()) or ():
        for itr in getattr(task, "interrupts", ()) or ():
            value = itr.value
            if isinstance(value, dict):
                approvals.append(value)
            else:
                approvals.append({"type": "approval", "value": value})
    return approvals


def snapshot_to_dict(snapshot, running: bool = False) -> dict[str, Any]:
    """把 LangGraph checkpoint 快照转成前端可直接渲染的 JSON。"""
    values = snapshot.values or {}
    messages = []
    for m in values.get("messages", []):
        if isinstance(m, HumanMessage):
            messages.append({"role": "user", "content": _text_of(m.content)})
        elif isinstance(m, AIMessage):
            tool_calls = [
                {"id": tc["id"], "name": tc["name"], "args": tc["args"]}
                for tc in (getattr(m, "tool_calls", None) or [])
            ]
            content = _text_of(m.content)
            if content or tool_calls:
                messages.append({"role": "assistant", "content": content, "tool_calls": tool_calls})
        elif isinstance(m, ToolMessage):
            messages.append({
                "role": "tool",
                "content": _text_of(m.content),
                "tool_call_id": m.tool_call_id,
                "name": m.name,
            })
        elif isinstance(m, SystemMessage):
            continue

    next_nodes = list(snapshot.next or ())
    # 只有 next 非空（任务仍挂在图上等待恢复）时，interrupts 才是当前真正待处理的审批；
    # 若节点中途异常停止，task 上可能残留已消费过的 interrupt，不能当成待审批展示。
    approvals = collect_interrupts(snapshot) if next_nodes else []
    if running:
        status = "running"
    elif approvals:
        status = "approval"
    elif next_nodes:
        status = "stopped"
    else:
        status = "idle"

    return {
        "messages": messages,
        "todos": values.get("todos", []),
        "llm_calls": values.get("llm_calls", 0),
        "approvals": approvals,
        "next": next_nodes,
        "status": status,
    }
