"""SessionConfig — SSH 连接配置模型。"""

from dataclasses import dataclass, field
from typing import Optional


@dataclass
class SessionConfig:
    """SSH 会话配置。

    Attributes
    ----------
    hostname : str
        目标主机地址（IP 或域名）。
    username : str
        登录用户名。
    password : Optional[str]
        登录密码，None 表示使用密钥认证。
    port : int
        SSH 端口，默认 22。
    timeout : float
        整体操作超时（秒），默认 10.0。
    silence_timeout : float
        动态静默超时（秒），设备停止输出这么久后即返回，默认 5.0。
    heartbeat_interval : float
        心跳间隔（秒），Phase 1 暂不启用，默认 10.0。
    look_for_keys : bool
        是否搜索默认 SSH 密钥文件，默认 False。
    allow_agent : bool
        是否允许 SSH Agent 转发，默认 False。
    """

    hostname: str
    username: str
    password: Optional[str] = None
    port: int = 22
    timeout: float = 10.0
    silence_timeout: float = 5.0
    heartbeat_interval: float = 10.0
    look_for_keys: bool = False
    allow_agent: bool = False

    # 连接重试参数（预留 Phase 2）
    connect_retries: int = 1
    connect_retry_delay: float = 1.0

    # 终端配置
    term: str = "vt100"
    width: int = 80
    height: int = 24

    # 登录序列检测的正则/字符串模式
    username_prompt: str = "username:"
    password_prompt: str = "password:"
    # 常见的登录完成提示符（华为/华三风格）
    login_done_patterns: tuple = (">", "#")
