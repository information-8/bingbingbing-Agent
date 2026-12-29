"""冰冰冰-Agent 的 LangGraph 状态图实现（对应作业 1、3、4、5）。

图结构：
    START -> llm_call --(有工具调用)--> tool_node --(还有未执行的工具)--> tool_node
                          ^              |
                          |              +--(全部工具执行完)------------+
                          +----------------------------------------------+
                          llm_call --(无工具调用)--> END

关键设计：
1. checkpoint：使用 AsyncSqliteSaver 持久化到本地 SQLite 文件，进程重启后仍可按 thread_id 恢复会话。
2. 中途停止：llm_call 和 tool_node 执行前检查 stop 标志，命中则抛出 AgentStopped；
   checkpoint 保留最后一个完成的 super-step，之后用 graph.ainvoke(None, config) 即可从断点继续。
3. 人工审批：tool_node 每次只处理一个工具调用；遇到 bash/write 先 interrupt() 挂起，
   收到 Command(resume=...) 后才决定是否真正执行，避免重放节点导致已执行工具重复运行。
4. todo 工具：待办事项保存在 State 的 todos 字段里，自动随 checkpoint 持久化。
"""

import asyncio
import os
import time
from typing import Annotated, Any, Literal

from langchain.chat_models import init_chat_model
from langchain.messages import AIMessage, AnyMessage, SystemMessage, ToolMessage
from langchain_core.runnables import RunnableConfig
from langgraph.checkpoint.sqlite.aio import AsyncSqliteSaver
from langgraph.graph import END, START, StateGraph
from langgraph.graph.message import add_messages
from langgraph.types import interrupt
from typing_extensions import TypedDict

from .runtime import AgentStopped, is_stop_requested
from .tools import APPROVAL_REQUIRED_TOOLS, run_tool
from .tools import TOOLS_SCHEMA

# 兼容用户原本的环境变量名 "DeepSeek"
if not os.getenv("DEEPSEEK_API_KEY") and os.getenv("DeepSeek"):
    os.environ["DEEPSEEK_API_KEY"] = os.environ["DeepSeek"]

DEFAULT_MODEL = os.getenv("BINGBING_MODEL", "deepseek-flash")
DEFAULT_DB_PATH = os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "bingbing_checkpoints.db")

APPROVAL_TOOLS = tuple(sorted(APPROVAL_REQUIRED_TOOLS))  # ("bash", "write")


class BingBingState(TypedDict):
    messages: Annotated[list[AnyMessage], add_messages]
    todos: list[dict[str, Any]]
    llm_calls: int


def create_model():
    return init_chat_model(DEFAULT_MODEL, temperature=0)


def get_pending_tool_calls(state: dict) -> list[dict]:
    """找出最近一次 AIMessage 中、还没有对应 ToolMessage 的工具调用。"""
    messages = state.get("messages", [])
    answered = {m.tool_call_id for m in messages if isinstance(m, ToolMessage)}
    last_ai = next((m for m in reversed(messages) if isinstance(m, AIMessage)), None)
    if not last_ai or not last_ai.tool_calls:
        return []
    return [tc for tc in last_ai.tool_calls if tc["id"] not in answered]


def _system_prompt(workspace: str) -> str:
    return (
        f"你是「冰冰冰-Agent」，一个简洁高效的编程助手（Coding Agent Harness）。当前工作区目录 cwd: {workspace}，"
        f"当前时间: {time.strftime('%Y-%m-%d %H:%M:%S')}。\n"
        "规则：\n"
        "1. 所有相对路径文件操作和 bash 命令都在上述工作区目录下执行；除非用户明确要求，不要读写工作区之外的文件。\n"
        "2. 多步骤任务先用 todo 工具建立计划，推进过程中及时更新 todo 状态，全部完成后设为 completed。\n"
        "3. bash 和 write 工具会触发人工审批：如果被用户拒绝，不要立刻重试相同命令，应理解用户意图并调整方案或沟通。\n"
        "4. 修改文件优先使用 edit，新建文件使用 write；回答使用简体中文，简明扼要。"
    )


def build_graph(checkpointer):
    """构建并编译状态图。model 在闭包内创建，方便测试替换。"""
    model_with_tools = create_model().bind_tools(TOOLS_SCHEMA)

    async def llm_call(state: BingBingState, config: RunnableConfig):
        """调用大模型，决定直接回答还是调用工具。"""
        thread_id = config.get("configurable", {}).get("thread_id", "default")
        workspace = config.get("configurable", {}).get("workspace") or os.getcwd()
        if is_stop_requested(thread_id):
            raise AgentStopped("llm_call 前收到停止指令")

        response = await model_with_tools.ainvoke(
            [SystemMessage(content=_system_prompt(workspace))] + state["messages"]
        )
        return {
            "messages": [response],
            "llm_calls": state.get("llm_calls", 0) + 1,
        }

    async def tool_node(state: BingBingState, config: RunnableConfig):
        """每次只执行一个待办工具调用，并把 ToolMessage 提交到 checkpoint。"""
        thread_id = config.get("configurable", {}).get("thread_id", "default")
        workspace = config.get("configurable", {}).get("workspace") or os.getcwd()
        pending = get_pending_tool_calls(state)
        if not pending:
            return {}

        if is_stop_requested(thread_id):
            raise AgentStopped("tool_node 前收到停止指令")

        tc = pending[0]
        name, args, tc_id = tc["name"], tc["args"], tc["id"]

        # 第 4 条作业：bash 和 write 必须先 interrupt 等待人工审批，批准后才执行
        if name in APPROVAL_REQUIRED_TOOLS:
            decision = interrupt({
                "type": "approval",
                "tool": name,
                "args": args,
                "workspace": workspace,
                "message": f"冰冰冰-Agent 请求执行 {name} 工具，需要你的审批",
            })
            # decision 支持 {"action": "approve"/"reject", "reason": "..."} 或简单字符串
            if isinstance(decision, str):
                approved = decision.lower() in ("approve", "y", "yes", "ok", "批准")
                reason = "" if approved else decision
            else:
                approved = decision.get("action") == "approve"
                reason = decision.get("reason", "")

            if not approved:
                tip = f"用户拒绝了本次 {name} 工具调用"
                if reason:
                    tip += f"，拒绝理由：{reason}"
                tip += "。该工具未执行，请与用户确认或换一种方式完成任务。"
                return {"messages": [ToolMessage(content=tip, tool_call_id=tc_id, name=name)]}

        if is_stop_requested(thread_id):
            raise AgentStopped("审批通过后收到停止指令")

        # 放到线程池执行同步工具，避免阻塞 FastAPI 事件循环
        result = await asyncio.to_thread(run_tool, name, args, thread_id, workspace)
        tool_msg = ToolMessage(content=str(result), tool_call_id=tc_id, name=name)

        if name == "todo":
            # 更新 State 中的 todos，使其进入 checkpoint 和前端 Todo 面板
            return {"messages": [tool_msg], "todos": args.get("items", [])}
        return {"messages": [tool_msg]}

    def should_continue(state: BingBingState) -> Literal["tool_node", END]:
        return "tool_node" if get_pending_tool_calls(state) else END

    def after_tool_node(state: BingBingState) -> Literal["tool_node", "llm_call"]:
        # 同一轮多个工具调用逐个执行、逐个存档
        return "tool_node" if get_pending_tool_calls(state) else "llm_call"

    builder = StateGraph(BingBingState)
    builder.add_node("llm_call", llm_call)
    builder.add_node("tool_node", tool_node)

    builder.add_edge(START, "llm_call")
    builder.add_conditional_edges("llm_call", should_continue, ["tool_node", END])
    builder.add_conditional_edges("tool_node", after_tool_node, ["tool_node", "llm_call"])

    return builder.compile(checkpointer=checkpointer)


def create_checkpointer(db_path: str = DEFAULT_DB_PATH) -> AsyncSqliteSaver:
    """创建 SQLite 异步 checkpointer（支持上下文管理：async with create_checkpointer() as saver）。"""
    return AsyncSqliteSaver.from_conn_string(db_path)
