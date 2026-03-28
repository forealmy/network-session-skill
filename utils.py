"""辅助工具函数。"""

import re
import time
from enum import IntEnum
from typing import Optional


# ANSI 转义码正则（常见终端颜色/控制码）
ANSI_ESCAPE_RE = re.compile(r"\x1b\[[^@-~]*[@-~]|\x1b[()][AB012]|\x1b\[.*?[@-~]")


class LogLevel(IntEnum):
    """日志级别枚举，数值越大优先级越高。"""
    DEBUG = 10
    INFO = 20
    WARN = 30
    ERROR = 40


def clean_ansi(raw: str) -> str:
    """去除字符串中的 ANSI 转义码，返回干净的纯文本。

    用于 AI 解析设备输出时的提示符识别。

    Parameters
    ----------
    raw : str
        包含 ANSI 转义码的原始字符串。

    Returns
    -------
    str
        去除转义码后的纯文本。
    """
    return ANSI_ESCAPE_RE.sub("", raw)


def make_status(level: str, msg: str, extra: Optional[dict] = None) -> dict:
    """构造状态消息字典。

    Parameters
    ----------
    level : str
        级别，可选 'DEBUG' | 'INFO' | 'WARN' | 'ERROR'。
    msg : str
        状态描述文本。
    extra : Optional[dict]
        附加字段（如 device_name, prompt 等）。

    Returns
    -------
    dict
        状态消息字典，包含 level / level_num / msg / time / 可选 extra。
    """
    _level_map = {
        "DEBUG": LogLevel.DEBUG,
        "INFO": LogLevel.INFO,
        "WARN": LogLevel.WARN,
        "ERROR": LogLevel.ERROR,
    }
    level_num = _level_map.get(level.upper(), LogLevel.INFO)

    status = {
        "level": level.upper(),
        "level_num": int(level_num),
        "msg": msg,
        "time": time.time(),
    }
    if extra:
        status["extra"] = extra
    return status


def parse_log_level(level_str: str) -> "LogLevel":
    """将字符串转换为 LogLevel 枚举值。

    Parameters
    ----------
    level_str : str
        级别字符串，如 'DEBUG', 'INFO', 'WARN', 'ERROR'（大小写不敏感）。

    Returns
    -------
    LogLevel
        对应的枚举值，未知字符串默认 INFO。
    """
    try:
        return LogLevel[level_str.upper()]
    except KeyError:
        return LogLevel.INFO


def truncate_output(output: str, max_chars: int = 2000) -> str:
    """截断过长的输出，便于日志显示。

    Parameters
    ----------
    output : str
        原始输出。
    max_chars : int
        最大保留字符数。

    Returns
    -------
    str
        截断后的字符串，超长时附加 "... (N chars total)" 提示。
    """
    if len(output) <= max_chars:
        return output
    return output[:max_chars] + f"\n... ({len(output)} chars total)"
