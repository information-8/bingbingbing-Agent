# 冰冰冰-Agent（bingbingbing-Agent）
这你冰我？

基于 **LangGraph** 状态图实现的轻量级 Coding Agent Harness，参考 `nanocode` 的极简工具集思路扩展而来。支持 **命令行（CLI）** 与 **Web（FastAPI + SSE）** 两种交互方式，内置 **SQLite 断点持久化**、**随时停止 / 断点续跑**、**危险工具人工审批（Human-in-the-loop）** 与 **Todo 计划管理**。

## ✨ 功能特性

- **极简 Agent 主循环**：基于 LangGraph `StateGraph` 构建 `llm_call ↔ tool_node` 循环，逐工具调用执行与落盘。
- **SQLite 会话持久化**：使用 `AsyncSqliteSaver` 将对话、待办与图执行进度写入本地 `bingbing_checkpoints.db`，进程重启后仍可恢复任意 `thread_id`。
- **中途停止与断点续跑**：运行中输入「停止」（或点击停止按钮）可立即中断 LLM 调用、工具执行乃至正在运行的 bash 子进程树；输入「继续」从上一个 checkpoint 断点恢复。
- **人工审批（Human-in-the-loop）**：`bash` 与 `write` 工具执行前通过 LangGraph `interrupt()` 挂起，支持批准（`y`）、拒绝（`n`）及附带拒绝理由（`n 理由`），由模型据此调整方案。
- **Todo 计划管理**：新增 `todo` 工具，待办列表直接保存在图状态 `State.todos` 中，随 checkpoint 持久化并同步到 Web 端面板。
- **工作区隔离**：支持启动时或运行中指定/切换工作区目录（`workspace`），相对路径文件操作与 shell 命令均限定在该目录下执行。
- **Web 图形界面**：内置会话列表管理、历史会话恢复、最近工作区记录与系统文件夹选择器，通过 SSE 实时推送模型回复、工具调用与待办更新。

## 🏗️ 架构设计

### 状态图流转

```text
START ──► llm_call ──(无待执行工具调用)──► END
             ▲   │
             │   │(有工具调用)
             │   ▼
             └── tool_node ──(还有未执行的工具)──► tool_node（每次只执行 1 个）
                  │
                  └── bash / write 先 interrupt() 等待审批，批准后才真正执行
```

**关键实现细节：**

1. **单工具步进避免重放副作用**：`tool_node` 每次只消费一个待办工具调用并立即提交 `ToolMessage` 到 checkpoint。这样 `interrupt()` 恢复重放节点时，不会重复执行已经跑完的工具。
2. **超步（super-step）边界恢复**：`llm_call` 与 `tool_node` 入口及审批通过后均检查停止标志，命中则抛出 `AgentStopped`。已完成的 super-step 已落盘，之后调用 `graph.astream(None, config)` 即可安全续跑。
3. **bash 不卡死、杀得干净**：后台线程读取子进程管道输出（兼容 Windows GBK / UTF-8 编码）放入队列轮询，既响应超时（默认 60s，上限 120s）也响应停止信号；中断时使用 `taskkill /F /T` 终止整个进程树，避免残留子进程。

### 目录结构

```text
.
├── bingbing/                 # Agent 核心包
│   ├── graph.py              # 状态定义、LangGraph 状态图构建、审批与模型配置
│   ├── tools.py              # 7 个内置工具实现与 function calling schema 生成
│   ├── runner.py             # 图流式执行封装，统一转换为 CLI / SSE 事件
│   ├── runtime.py            # 跨线程/协程的停止信号控制（threading.Event）
│   └── picker_win.py         # Windows 原生文件夹选择弹窗
├── cli.py                    # 命令行入口
├── server.py                 # FastAPI 后端入口（REST + SSE）
├── static/
│   └── index.html            # Web 前端单页（原生 HTML/JS）
└── nanocode.py               # 原始参考版本（6 工具单文件实现）
```

## 🚀 快速开始

### 1. 环境要求与依赖

建议使用 **Python 3.12+** 虚拟环境。安装依赖：

```bash
pip install langgraph langchain langchain-deepseek langgraph-checkpoint-sqlite fastapi uvicorn aiosqlite
```

### 2. 配置模型密钥

默认使用 DeepSeek 的 `deepseek-flash` 模型（通过 `langchain.chat_models.init_chat_model` 初始化）：

```bash
# Windows PowerShell
$env:DEEPSEEK_API_KEY="你的 DeepSeek API Key"

# Linux / macOS
export DEEPSEEK_API_KEY="你的 DeepSeek API Key"
```

可选环境变量：

| 变量名 | 说明 | 默认值 |
| --- | --- | --- |
| `DEEPSEEK_API_KEY` | DeepSeek 密钥（也兼容名为 `DeepSeek` 的环境变量） | 无 |
| `BINGBING_MODEL` | 使用的模型名称 | `deepseek-flash` |

### 3. 启动 Web 服务（推荐）

```bash
python server.py
```

浏览器访问 **http://127.0.0.1:8000** 即可使用。可在页面中选择/切换工作区目录、新建或恢复历史会话、审批工具调用、停止或继续任务。

### 4. 启动命令行（CLI）

```bash
# 新建会话（默认以当前终端所在目录为工作区）
python cli.py

# 指定工作区目录
python cli.py --workspace D:\path\to\project

# 恢复指定会话
python cli.py --thread <thread_id>
```

## 🎮 使用指南

### CLI 指令一览

| 指令 | 作用 |
| --- | --- |
| 直接输入文字 | 向 Agent 发送需求（任务运行中也可输入「停止」） |
| `停止` / `/stop` | 中止当前正在运行的任务（含 bash 子进程），进度写入 checkpoint |
| `继续` / `/resume` | 从断点继续上次停止的任务；若停在审批处则进入审批 |
| `y` / `n`（审批时） | `y` 批准执行；`n` 拒绝；支持 `n 拒绝理由` 让模型调整方案 |
| `/threads` | 列出 SQLite 中最近 20 个可恢复的会话 ID |
| `/c` | 开启一个新会话（生成新 `thread_id`） |
| `/cd [目录]` | 查看或切换当前工作区目录 |
| `/q` / `exit` / `退出` | 退出程序（会话已自动保存） |

### 内置工具

| 工具 | 功能说明 | 执行前需审批 |
| --- | --- | --- |
| `read` | 按行读取文件，支持 `offset` / `limit`（单次最多 500 行） | 否 |
| `write` | 新建或覆盖写入文件（自动创建父目录） | **是** |
| `edit` | 替换文件中的指定文本，支持唯一性校验与 `all=true` | 否 |
| `glob` | 按 Glob 模式搜索文件，按最后修改时间倒序排列 | 否 |
| `grep` | 使用正则表达式递归搜索文件内容 | 否 |
| `bash` | 执行 Shell 命令，支持超时控制与中途停止 | **是** |
| `todo` | 创建或更新任务待办清单（`pending` / `in_progress` / `completed`） | 否 |

## 🔒 数据与安全说明

- `bash` 和 `write` 默认强制人工审批，但 `edit` 不在审批范围内；请将工作区指向非关键测试目录，或自行评估代码风险。
- 本地运行生成的 `bingbing_checkpoints.db` 包含完整聊天历史与工具调用参数，已在 `.gitignore` 中忽略，请勿提交到公开仓库。
- `.vscode/` 中的解释器路径为本机配置，克隆仓库后请使用你自己的 Python 虚拟环境运行。
