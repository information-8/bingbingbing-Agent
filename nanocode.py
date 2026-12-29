import glob as globlib      #搜文件和匹配文件路径
import json                 #处理json文件
import os                   #系统    环境变量
import re                   #正则表达式，匹配文件
import subprocess           #调用终端系统命令
import urllib.request       #网络请求
import time
API_KEY = os.getenv("DeepSeek")#获取环境变量我自己的密钥
API_URL = "https://api.deepseek.com/chat/completions"  # API服务商
MODEL = "deepseek-flash"  # DeepSeek V4.1 Flash

# #定义读文件的方法
def read(args):
    try:
        lines = open(args["path"]).readlines()#按行读取读取文件路径下的文件  # noqa: SIM115
        offset = args.get("offset", 0)#指定从第几行开始读取，默认从头读
        limit = min(args.get("limit", len(lines)),500)#指定读取的行数，否则就全读,最多读取500行
        selected = lines[offset : offset+limit]#读取范围
        #offset+idx+1原文件的行数   :4加上去的行号距离最左侧的距离
        return "".join(f"{offset+idx+1 :4}| {line}" for idx, line in enumerate(selected))
    except Exception as e:  
        return f"文件读取失败，错误信息: {e}"

#定义写入
#暂时只能将已有文件重新开始写
def write(args):
    try:
        with open(args["path"], "w") as f:
            f.write(args["content"])#写入content的内容
        return "文件已写入"
    except Exception as e: 
        return f"文件写入失败，错误信息: {e}"

#编辑文件是  “覆盖写入！！！”  
def edit(args):
    try:
        text = open(args["path"]).read()#读取文件全部内容   # noqa: SIM115
        old, new = args["old"], args["new"]
        if old not in text:
            return "错误❌️：未找到要替换的内容"
        count = text.count(old)#统计old内容出现的次数
        if not args.get("all") and count > 1:#没开全部替换且旧内容出现了不止一次
            return f"{count}出现次数过多，未指定修改哪一个"
        replacement = (
            text.replace(old, new) if args.get("all") else text.replace(old, new, 1)
        )#如果开启全替换则替换所有，                     否则替换一次
        with open(args["path"], "w") as f:#写入文件
            f.write(replacement)#写入新内容
        return "文件已替换成功"
    except Exception as e: 
        return f"文件替换失败，错误信息:{e}"

#全局匹配文件
def glob(args):
    try:
        #拼接文件路径'.'表示当前目录,利用Glob匹配,replace表示替换前换后
        #pat是匹配模式用于搜索范围的限定
        pattern = (args.get("path", ".") + "/" + args["pat"]).replace("//", "/")
        #搜索文件            recursive=True是递归匹配
        files = globlib.glob(pattern, recursive=True)
        #sorted排序
        files = sorted(
            files,
            #os.path.isfile判断是不是一个文件，os.path.getmtime获取文件最后的修改时间       
            key=lambda f: os.path.getmtime(f) if os.path.isfile(f) else 0,
            reverse=True,#降序排序，按照文件最后修改时间排序，最近修改的文件排在前面
        )
        return "\n".join(files)#返回文件路径
    except Exception as e: 
        return f"文件搜索失败,错误信息：{e}"

#匹配文件内容
def grep(args):
    try:
        pattern = re.compile(args["pat"])#pat代表需要传入的正则表达式
        hits = []
        #遍历所有文件                  这里默认当前目录  递归匹配，能匹配文件也能匹配路径
        for filepath in globlib.glob(args.get("path", ".") + "/**", recursive=True):
            try:
                #逐行读取文件
                for line_num, line in enumerate(open(filepath), 1):  # noqa: SIM115
                    if pattern.search(line):
                        #将文件路径拼接加入hits列表中：文件路径、行号、文本
                        hits.append(f"{filepath}:{line_num}:{line.rstrip()}")
            except Exception:  
                pass
        return "\n".join(hits[:50]) or "none"#返回匹配到的文件内容，限制前50个
    except Exception as e:  
        return f"文件匹配失败,错误信息：{e}"

#运行终端命令                proc.wait(timeout=30)有个小缺陷     
def bash(args):
    try:
        #      创建子进程用于运行命令
        proc = subprocess.Popen(
            args["cmd"], shell=True,#通过shell执行命令
            stdout=subprocess.PIPE, #将标准输出重定向到一个管道
            stderr=subprocess.STDOUT,#将错误输出也合并到标准管道中
            text=True
        )
        output_lines = []#存放结果
        try:
            while True:
                line = proc.stdout.readline()#每次读取一行结果# type: ignore 
                if not line and proc.poll() is not None:#not line未读取到内容，proc.poll() is not None子进程已结束
                    break
                if line:
                    print(f"{line.rstrip()}", flush=True)#输出结果
                    output_lines.append(line)#存入列表
            proc.wait(timeout=30)#若30s后子进程没结束则抛出子进程超时
        except subprocess.TimeoutExpired:
            proc.kill()#杀死子进程
            output_lines.append("\n(超时30秒)")
        return "".join(output_lines).strip() or "(empty)"#最终结果为空字符串返回empty
    except Exception as e:  
        return f"命令运行失败,错误信息：{e}"

#工具tools注册表
TOOLS = {
    "read": (
        "读取文件内容，支持指定起始行和读取行数，参数必须是文件路径，不能是目录",
        {"path": "string", "offset": "number?", "limit": "number?"},
        read,
    ),
    "write": (
        "向指定文件写入内容，如果文件已存在则覆盖原内容",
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
        "执行 Shell 终端命令，并返回命令执行结果",
        {"cmd": "string"},
        bash,
    ),
}

#找要调用的工具
def run_tool(name, args):
    try:
        return TOOLS[name][2](args)#TOOLS[name][2]获取对应函数，(args)执行对应函数
    except Exception as e:
        return f"函数不存在或名称有误错误信息: {e}"

# 获取工具参数
def make_schema():
    result = []  # 保存工具参数

    for name, (description, params, _fn) in TOOLS.items():
        properties = {}
        required = []

        for param_name, param_type in params.items():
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


def call_api(messages, system_prompt):
    request_messages = [
        {"role": "system", "content": system_prompt},
        *messages
    ]

    request = urllib.request.Request(
        API_URL,
        data=json.dumps({
            "model": MODEL,
            "max_tokens": 8192,
            "messages": request_messages,
            "tools": make_schema(),
        }).encode("utf-8"),
        headers={
            "Content-Type": "application/json",
            "Authorization": f"Bearer {API_KEY}"
        },
    )

    try:
        response = urllib.request.urlopen(request, timeout=60)
        return json.loads(response.read())
    except urllib.error.HTTPError as e: # type: ignore
        error_body = e.read().decode("utf-8", errors="replace")
        raise RuntimeError(
            f"HTTP {e.code}: {error_body}"
        ) from e


def separator():
    return f"{'─' * min(os.get_terminal_size().columns, 80)}"


def render_markdown(text):
    return re.sub(r"\*\*(.+?)\*\*", "\\1", text)


def main():
    times = time.time()
    # 将时间戳转换为本地时间结构体
    local_time = time.localtime(times)
    # 提取当前的小时数 (0-23)
    hour = local_time.tm_hour
    # 根据小时数判断问候语
    if 0 <= hour < 5:
        greeting = "凌晨好,怎么不多睡一会呀😴"
    elif 6 <= hour < 8:
        greeting = "早上好，今天又是元气满满😊"
    elif 9 <= hour < 12:
        greeting = "中午好，想好午饭吃什么了吗😋"
    elif 13 <= hour < 16:
        greeting = "下午好，继续工作吧☕️"
    elif 17 <= hour < 19:
        greeting = "傍晚好，该吃晚饭了😋"
    else :
        greeting = "晚上好，记得早点睡哦😴"
    print(f"{greeting}")
    messages = []
    system_prompt = f"Concise coding assistant. cwd: {os.getcwd()}"

    while True:
        try:
            print(separator())
            user_input = input("❯ ").strip()
            print(separator())
            if not user_input:
                continue
            if user_input in ("/q", "exit"):
                break
            if user_input == "/c":
                messages = []
                print("⏺ Cleared conversation")
                continue

            messages.append({"role": "user", "content": user_input})

            
            # Agent 循环：持续调用 API，直到模型不再请求工具
            while True:
                response = call_api(messages, system_prompt)

                # 获取模型返回的消息
                assistant_message = response["choices"][0]["message"]

                # 将模型的消息保存到对话历史
                messages.append(assistant_message)

                # 获取模型返回的工具调用
                tool_calls = assistant_message.get("tool_calls") or []

                # 获取模型的普通文本回答
                content = assistant_message.get("content")

                if content:
                    print(f"\n⏺ {render_markdown(content)}")

                # 如果没有工具调用，说明模型已经回答完毕
                if not tool_calls:
                    break

                # 遍历模型请求的工具
                for tool_call in tool_calls:
                    tool_name = tool_call["function"]["name"]

                    # 模型返回的 arguments 是 JSON 字符串
                    tool_args = json.loads(tool_call["function"]["arguments"])

                    print(f"\n⏺ {tool_name.capitalize()} {tool_args}")

                    # 执行对应的 Python 工具函数
                    result = run_tool(tool_name, tool_args)

                    print(f"  ⎿  {str(result)[:100]}")

                    # 将工具执行结果交还给模型
                    messages.append({
                        "role": "tool",
                        "tool_call_id": tool_call["id"],
                        "content": str(result)
                    })
            print()

        except (KeyboardInterrupt, EOFError):
            break
        except Exception as err:
            print(f"⏺ Error: {err}")


if __name__ == "__main__":
    main()
    # if not API_KEY:
    #     raise RuntimeError("没有读取到 DeepSeek_Linux 环境变量")

    # result = call_api(
    #     [{"role": "user", "content": "你好，请简单介绍一下自己"}],
    #     "你是一个 Python 编程助手"
    # )

    # print(result["choices"][0]["message"]["content"])    
    # print(json.dumps(make_schema(), indent=4, ensure_ascii=False))