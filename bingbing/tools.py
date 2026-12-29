"""冰冰冰的工具集：在 nanocode.py 的 6 个工具基础上新增 todo 工具，并让 bash 支持中途停止。"""

import glob as globlib      # 搜文件和匹配文件路径
import json                 # 处理 json
import os                   # 系统环境变量
import queue                # 子进程输出队列
import re                   # 正则表达式
import subprocess           # 调用终端系统命令
import threading            # 读取子进程输出的后台线程
import time

from .runtime import AgentStopped, is_stop_requested

# 第 4 条作业：bash 和 write 工具执行前必须经过人工审批
APPROVAL_REQUIRED_TOOLS = {"bash", "write"}


def resolve_path(p: str, workspace: str | None = None) -> str:
    """把相对路径解析到指定工作区目录下；绝对路径保持不变。"""
    if not workspace or os.path.isabs(p):
        return p
    return os.path.normpath(os.path.join(workspace, p))


# 定义读文件的方法
def read(args, workspace: str | None = None):
    try:
        path = resolve_path(args["path"], workspace)
        with open(path, encoding="utf-8", errors="replace") as f:
            lines = f.readlines()  # 按行读取文件
        offset = args.get("offset", 0)  # 指定从第几行开始读取（0 开始），默认从头读
        limit = min(args.get("limit", len(lines)), 500)  # 最多读取 500 行
        selected = lines[offset: offset + limit]
        return "".join(f"{offset + idx + 1:4}| {line}" for idx, line in enumerate(selected))
    except Exception as e:
        return f"文件读取失败，错误信息: {e}"


# 定义写入
def write(args, workspace: str | None = None):
    try:
        path = resolve_path(args["path"], workspace)
        parent = os.path.dirname(os.path.abspath(path))
        if parent:
            os.makedirs(parent, exist_ok=True)
        with open(path, "w", encoding="utf-8") as f:
            f.write(args["content"])
        return "文件已写入"
    except Exception as e:
        return f"文件写入失败，错误信息: {e}"


# 编辑文件是替换指定文本
def edit(args, workspace: str | None = None):
    try:
        path = resolve_path(args["path"], workspace)
        with open(path, encoding="utf-8", errors="replace") as f:
            text = f.read()
        old, new = args["old"], args["new"]
        if old not in text:
            return "错误：未找到要替换的内容"
        count = text.count(old)
        if not args.get("all") and count > 1:
            return f"{count} 处出现旧文本，未指定 all=true，拒绝修改"
        replacement = text.replace(old, new) if args.get("all") else text.replace(old, new, 1)
        with open(path, "w", encoding="utf-8") as f:
            f.write(replacement)
        return "文件已替换成功"
    except Exception as e:
        return f"文件替换失败，错误信息:{e}"


# 全局匹配文件
def glob(args, workspace: str | None = None):
    try:
        base = resolve_path(args.get("path", "."), workspace)
        pattern = os.path.join(base, args["pat"])
        files = globlib.glob(pattern, recursive=True)
        files = sorted(
            files,
            key=lambda f: os.path.getmtime(f) if os.path.isfile(f) else 0,
            reverse=True,  # 最近修改的文件排在前面
        )
        return "\n".join(files[:100]) or "未找到匹配文件"
    except Exception as e:
        return f"文件搜索失败,错误信息：{e}"


# 匹配文件内容
def grep(args, workspace: str | None = None):
    try:
        pattern = re.compile(args["pat"])
        base = resolve_path(args.get("path", "."), workspace)
        hits = []
        for filepath in globlib.glob(os.path.join(base, "**"), recursive=True):
            if not os.path.isfile(filepath):
                continue
            try:
                with open(filepath, encoding="utf-8", errors="replace") as f:
                    for line_num, line in enumerate(f, 1):
                        if pattern.search(line):
                            hits.append(f"{filepath}:{line_num}:{line.rstrip()}")
            except Exception:
                pass
        return "\n".join(hits[:50]) or "none"
    except Exception as e:
        return f"文件匹配失败,错误信息：{e}"


def _decode_line(raw: bytes) -> str:
    """兼容 Windows GBK 命令输出与 UTF-8 输出。"""
    for enc in ("utf-8", "gbk"):
        try:
            return raw.decode(enc)
        except UnicodeDecodeError:
            continue
    return raw.decode("utf-8", errors="replace")


def _kill_process_tree(proc: subprocess.Popen) -> None:
    """终止命令进程及其子进程（避免只杀 cmd.exe 而遗留 ping/python 子进程）。"""
    if os.name == "nt":
        try:
            subprocess.run(["taskkill", "/F", "/T", "/PID", str(proc.pid)], capture_output=True, timeout=5)
        except Exception:
            proc.kill()
    else:
        try:
            proc.kill()
        except Exception:
            pass


def bash(args, thread_id: str | None = None, workspace: str | None = None):
    """执行 Shell 命令；支持超时控制和用户「停止」指令中断子进程。"""
    try:
        timeout = min(int(args.get("timeout", 60)), 120)
        cwd = workspace if workspace and os.path.isdir(workspace) else None
        proc = subprocess.Popen(
            args["cmd"], shell=True,
            cwd=cwd,
            stdout=subprocess.PIPE,
            stderr=subprocess.STDOUT,
        )
        # 后台线程不断读字节放入队列，主循环用带超时的 get 轮询，避免 readline 永久阻塞导致无法停止
        q: queue.Queue[bytes] = queue.Queue()

        def _reader():
            try:
                for raw in iter(proc.stdout.readline, b""):
                    q.put(raw)
            finally:
                q.put(b"")  # EOF 结束哨兵

        threading.Thread(target=_reader, daemon=True).start()

        output_lines = []
        start = time.time()
        while True:
            if thread_id and is_stop_requested(thread_id):
                _kill_process_tree(proc)
                raise AgentStopped("bash 命令执行过程中被用户停止")
            if time.time() - start > timeout:
                _kill_process_tree(proc)
                output_lines.append(f"\n(超时 {timeout} 秒，已终止)")
                break
            try:
                raw = q.get(timeout=0.2)
            except queue.Empty:
                continue
            if raw == b"":
                break  # 管道已 EOF，下面 proc.wait 回收进程即可
            line = _decode_line(raw)
            output_lines.append(line)

        try:
            proc.wait(timeout=5)
        except subprocess.TimeoutExpired:
            _kill_process_tree(proc)
        result = "".join(output_lines).strip()
        return result[-8000:] if result else "(empty)"  # 防止超长输出撑爆上下文
    except AgentStopped:
        raise
    except Exception as e:
        return f"命令运行失败,错误信息：{e}"


# 第 5 条作业：新增 todo 工具（真正的状态存储在 graph 的 todos 字段中，随 checkpoint 一起持久化）
def todo(args):
    items = args.get("items") or []
    lines = []
    for item in items:
        status = item.get("status", "pending")
        mark = {"pending": "[ ]", "in_progress": "[~]", "completed": "[x]"}.get(status, "[ ]")
        lines.append(f"{mark} {item.get('content', '')}")
    return f"已更新待办清单（共 {len(items)} 项）：\n" + "\n".join(lines)


# 工具注册表：格式保持 nanocode.py 的 (描述, 参数类型字典, 函数) 三元组
# 参数类型支持字符串简写（如 "string?" 表示可选），也支持直接给完整 JSON Schema dict
TOOLS = {
    "read": (
        "读取文件内容，支持指定起始行和读取行数，参数必须是文件路径，不能是目录",
        {"path": "string", "offset": "number?", "limit": "number?"},
        read,
    ),
    "write": (
        "向指定文件写入内容，如果文件已存在则覆盖原内容（执行前需要用户审批）",
        {"path": "string", "content": "string"},
        write,
    ),
    "edit": (
        "替换文件中的指定文本，旧文本必须唯一，除非指定 all=true",
        {"path": "string", "old": "string", "new": "string", "all": "boolean?"},
        edit,
    ),
    "glob": (
        "根据 Glob 模式搜索文件，并按照最后修改时间排序",
        {"pat": "string", "path": "string?"},
        glob,
    ),
    "grep": (
        "使用正则表达式递归搜索文件内容",
        {"pat": "string", "path": "string?"},
        grep,
    ),
    "bash": (
        "执行 Shell 终端命令，并返回命令执行结果（执行前需要用户审批）",
        {"cmd": "string", "timeout": "number?"},
        bash,
    ),
    "todo": (
        "创建或更新当前任务的待办清单。多步骤任务开始时先建立计划，每完成一步及时更新 status。"
        "每次传入完整的最新待办列表，status 只能是 pending / in_progress / completed",
        {
            "items": {
                "type": "array",
                "description": "完整的待办事项列表",
                "items": {
                    "type": "object",
                    "properties": {
                        "content": {"type": "string", "description": "待办事项内容"},
                        "status": {
                            "type": "string",
                            "enum": ["pending", "in_progress", "completed"],
                        },
                    },
                    "required": ["content", "status"],
                },
            }
        },
        todo,
    ),
}


def run_tool(name: str, args: dict, thread_id: str | None = None, workspace: str | None = None):
    try:
        if name not in TOOLS:
            return f"工具不存在: {name}"
        if name == "bash":
            return TOOLS[name][2](args, thread_id=thread_id, workspace=workspace)
        if name == "todo":
            return TOOLS[name][2](args)
        return TOOLS[name][2](args, workspace=workspace)
    except AgentStopped:
        raise
    except Exception as e:
        return f"函数执行异常: {e}"


def make_schema():
    """把 TOOLS 注册表转换成模型可用的 function calling schema。"""
    result = []
    for name, (description, params, _fn) in TOOLS.items():
        properties = {}
        required = []
        for param_name, param_type in params.items():
            if isinstance(param_type, dict):
                # 完整 schema 直接透传（目前均为必填参数）
                properties[param_name] = param_type
                required.append(param_name)
                continue
            is_optional = param_type.endswith("?")
            base_type = param_type.rstrip("?")
            properties[param_name] = {
                "type": "integer" if base_type == "number" else base_type
            }
            if not is_optional:
                required.append(param_name)

        result.append(
            {
                "type": "function",
                "function": {
                    "name": name,
                    "description": description,
                    "parameters": {
                        "type": "object",
                        "properties": properties,
                        "required": required,
                    },
                },
            }
        )
    return result


TOOLS_SCHEMA = make_schema()

if __name__ == "__main__":
    print(json.dumps(TOOLS_SCHEMA[-1], ensure_ascii=False, indent=2))
