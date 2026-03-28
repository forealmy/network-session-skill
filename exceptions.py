"""network-session-skill 自定义异常。"""


class SessionError(Exception):
    """SSH 会话相关错误的基类。"""

    pass


class AuthFailedError(SessionError):
    """认证失败（用户名/密码错误、密钥被拒绝等）。"""

    pass


class ConnectionLostError(SessionError):
    """连接已断开或无法建立。"""

    pass


class SessionTimeoutError(SessionError):
    """操作超时（连接超时、命令响应超时、静默超时等）。"""

    pass


class ChannelBusyError(SessionError):
    """通道正忙，命令无法发送（预留 Phase 2 心跳防干扰机制）。"""

    pass


class LoginSequenceError(SessionError):
    """登录序列异常（未识别到预期的 prompt）。"""

    pass
