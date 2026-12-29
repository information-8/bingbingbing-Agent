"""运行时停止控制：让「停止」指令能跨线程/协程通知正在运行的节点与工具。"""

import threading


class AgentStopped(Exception):
    """用户请求停止任务时抛出。已完成的 super-step 已保存在 checkpoint，可通过 None 恢复。"""


# 每个会话（thread_id）对应一个停止标志；用 threading.Event 方便同步 bash 工具与异步节点共同读取
_stop_events: dict[str, threading.Event] = {}
_lock = threading.Lock()


def _get_event(thread_id: str) -> threading.Event:
    with _lock:
        if thread_id not in _stop_events:
            _stop_events[thread_id] = threading.Event()
        return _stop_events[thread_id]


def request_stop(thread_id: str) -> None:
    """发出停止请求（幂等）。"""
    _get_event(thread_id).set()


def clear_stop(thread_id: str) -> None:
    """开始新任务或恢复任务前，清除旧的停止标志。"""
    _get_event(thread_id).clear()


def is_stop_requested(thread_id: str) -> bool:
    return _get_event(thread_id).is_set()
