"""弹出 Windows 原生「文件资源管理器」选择文件夹窗口。

底层使用 tkinter.filedialog.askdirectory（Windows 10/11 上调用系统现代 Explorer 对话框，
带地址栏、左侧导航、搜索框与「新建文件夹」按钮），由后端以子进程方式运行，
stdout 以 UTF-8 输出选中的目录绝对路径；用户点击取消时输出为空。
"""

import os
import sys
import tkinter as tk
from tkinter import filedialog


def pick_folder(initial_dir: str = "") -> str:
    root = tk.Tk()
    try:
        root.withdraw()
        # 置顶属性确保弹窗显示在浏览器窗口前面
        root.attributes("-topmost", True)
        kwargs = {"parent": root, "title": "选择工作区文件夹"}
        if initial_dir and os.path.isdir(initial_dir):
            kwargs["initialdir"] = initial_dir
        selected = filedialog.askdirectory(**kwargs)
        return selected or ""
    finally:
        root.destroy()


if __name__ == "__main__":
    result = pick_folder(sys.argv[1] if len(sys.argv) > 1 else "")
    if result:
        sys.stdout.buffer.write(os.path.normpath(result).encode("utf-8"))
        sys.stdout.buffer.flush()
