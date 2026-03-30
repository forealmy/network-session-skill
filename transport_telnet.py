"""telnetlib3 — 异步/同步 Telnet 客户端（无外部依赖，纯 Python stdlib）。

用于替代 telnetlib，支持：
- 异步+同步双模式（asyncio / 线程）
- 动态静默超时 recv
- 自动检测 username/password prompt
- Phase 2: 心跳保活 + 防干扰 + 状态通道
"""

import re
import socket
import threading
import time
import queue
from typing import Optional, Callable
from dataclasses import dataclass, field

try:
    from .utils import LogLevel, make_status
except ImportError:
    from utils import LogLevel, make_status  # 兼容直接运行


@dataclass
class TelnetConfig:
    """Telnet 连接配置。"""
    host: str
    port: int = 23
    username: str = ""
    password: str = ""
    timeout: float = 10.0          # 整体超时
    silence_timeout: float = 5.0    # 动态静默超时
    login_timeout: float = 15.0     # 登录序列超时
    # Prompt 检测
    username_prompt: str = "username:"
    password_prompt: str = "password:"
    # 常见登录完成提示符
    login_done_patterns: tuple = (">", "#", "]")
    # 终端
    term: str = "vt100"
    width: int = 80
    height: int = 24
    # 心跳保活
    heartbeat_interval: float = 10.0  # 心跳发送间隔（秒）
    log_level_threshold: int = 30      # 日志阈值：默认 WARN(30) 及以上推送
    # 分页控制
    pagination_disable_cmd: str = ""   # 登录后发送的禁用分页命令（如华三的 screen-length disable）
    pagination_key: str = " "          # 翻页按键，默认空格


class TelnetSession:
    """
    底层 Telnet 会话，提供与 SSHChannel 完全一致的接口语义：
        connect()   -> {'ok': True} 或 {'ok': False, 'reason': '...'}
        send(cmd)   -> None
        recv()       -> str（动态静默超时返回）
        close()      -> None
        is_connected() -> bool
    """

    def __init__(self, config: TelnetConfig):
        self.config = config
        self._sock: Optional[socket.socket] = None
        self._is_connected: bool = False
        # 防干扰锁
        self._is_busy: bool = False
        self._busy_lock: threading.Lock = threading.Lock()
        # 停止事件（控制心跳线程退出）
        self._stop_event: threading.Event = threading.Event()
        # 日志阈值：默认 WARN 及以上才推送到 status_queue
        self._log_level_threshold: int = config.log_level_threshold
        # 状态队列
        self.status_queue: queue.Queue = queue.Queue()

    # ------------------------------------------------------------------
    # 公共 API
    # ------------------------------------------------------------------

    def connect(self) -> dict:
        """建立 Telnet 连接并完成登录序列。

        自动处理两种情况：
        1. 设备显示 username:  prompt（需要输入用户名密码）
        2. 设备已处于登录提示符（'>' 或 '#'，无需认证）

        Returns
        -------
        dict
            {'ok': True}  或  {'ok': False, 'reason': '...'}
        """
        cfg = self.config
        try:
            sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
            sock.settimeout(cfg.timeout)
            sock.connect((cfg.host, cfg.port))
            sock.settimeout(None)  # 切换为非阻塞轮询
            self._sock = sock

            # 等待初始数据（banner / 提示符 / username prompt）
            initial_data = self._wait_for_data(timeout=cfg.login_timeout)

            # 如果初始数据就显示已登录状态（直接看到 '>' 或 '#' 提示符）
            if self._is_logged_in(initial_data):
                self._is_connected = True
                self._apply_pagination_settings()
                threading.Thread(target=self._heartbeat_loop, daemon=True).start()
                self._push_status(LogLevel.INFO, "连接已建立")
                return {"ok": True}

            # 如果初始数据就包含 username prompt（设备要求登录）
            if cfg.username_prompt.lower() in initial_data.lower():
                self._raw_send(cfg.username + "\r\n")
                # 必须等待到看到 password prompt 才能发密码
                pwd_data = self._wait_for_data(timeout=cfg.login_timeout)
                if cfg.password_prompt.lower() not in pwd_data.lower():
                    extra = self._wait_for_data(timeout=cfg.login_timeout, silence=2.0)
                    pwd_data += extra
                if cfg.password:
                    self._raw_send(cfg.password + "\r\n")
                    # 密码后等待登录 banner + prompt，可能需要较长时间
                    done_data = self._wait_for_data(timeout=30.0, silence=10.0)
                    if self._is_logged_in(done_data) or "last login" in done_data.lower():
                        self._is_connected = True
                        self._apply_pagination_settings()
                        threading.Thread(target=self._heartbeat_loop, daemon=True).start()
                        self._push_status(LogLevel.INFO, "连接已建立")
                        return {"ok": True}
                    # prompt 可能在更多数据里
                    more = self._wait_for_data(timeout=20.0, silence=10.0)
                    done_data += more
                    if self._is_logged_in(done_data) or "last login" in done_data.lower():
                        self._is_connected = True
                        self._apply_pagination_settings()
                        threading.Thread(target=self._heartbeat_loop, daemon=True).start()
                        self._push_status(LogLevel.INFO, "连接已建立")
                        return {"ok": True}
                    self._cleanup()
                    return {"ok": False, "reason": "auth_failed: password rejected"}
                self._is_connected = True
                self._apply_pagination_settings()
                threading.Thread(target=self._heartbeat_loop, daemon=True).start()
                self._push_status(LogLevel.INFO, "连接已建立")
                return {"ok": True}

            # 初始数据既没有 username prompt 也没有登录提示符
            # 发送空行触发设备重新显示提示符
            self._raw_send("\r\n")
            trigger_data = self._wait_for_data(timeout=cfg.login_timeout, silence=1.0)
            all_data = initial_data + trigger_data

            # 检查触发后是否为已登录状态
            if self._is_logged_in(trigger_data) or self._is_logged_in(all_data):
                self._is_connected = True
                self._apply_pagination_settings()
                threading.Thread(target=self._heartbeat_loop, daemon=True).start()
                self._push_status(LogLevel.INFO, "连接已建立")
                return {"ok": True}

            # 检测主机名模式但无 username prompt（设备已登录，待输入状态）
            # 华为设备：<hostname> 表示已登录
            has_hostname = bool(re.search(r'<\S+>', trigger_data))
            has_username = 'username' in (initial_data + trigger_data).lower()
            if has_hostname and not has_username:
                self._is_connected = True
                self._apply_pagination_settings()
                threading.Thread(target=self._heartbeat_loop, daemon=True).start()
                self._push_status(LogLevel.INFO, "连接已建立")
                return {"ok": True}

            # 如果有 username prompt
            if cfg.username_prompt.lower() in (initial_data + trigger_data).lower():
                self._raw_send(cfg.username + "\r\n")
                self._wait_for_data(timeout=cfg.login_timeout)  # 等待 password prompt
                if cfg.password:
                    self._raw_send(cfg.password + "\r\n")
                    time.sleep(0.5)
                done_data = self._wait_for_data(timeout=cfg.login_timeout)
                if not self._is_logged_in(done_data):
                    self._cleanup()
                    return {"ok": False, "reason": "auth_failed: password rejected"}
                self._is_connected = True
                self._apply_pagination_settings()
                threading.Thread(target=self._heartbeat_loop, daemon=True).start()
                self._push_status(LogLevel.INFO, "连接已建立")
                return {"ok": True}

            # 既没有 username prompt 也没有登录提示符 -> 等待 username
            extra = self._wait_for_data(timeout=cfg.login_timeout, silence=2.0)
            all_data += extra
            if cfg.username_prompt.lower() in all_data.lower():
                self._raw_send(cfg.username + "\r\n")
                self._wait_for_data(timeout=cfg.login_timeout)
                if cfg.password:
                    self._raw_send(cfg.password + "\r\n")
                    time.sleep(0.5)
                done_data = self._wait_for_data(timeout=cfg.login_timeout)
                if not self._is_logged_in(done_data):
                    self._cleanup()
                    return {"ok": False, "reason": "auth_failed: password rejected"}
                self._is_connected = True
                self._apply_pagination_settings()
                threading.Thread(target=self._heartbeat_loop, daemon=True).start()
                self._push_status(LogLevel.INFO, "连接已建立")
                return {"ok": True}

            self._cleanup()
            return {"ok": False, "reason": "login_sequence_error: no username prompt"}

        except TimeoutError as e:
            self._cleanup()
            self._push_status(LogLevel.ERROR, f"连接失败: connection_timeout: {e}")
            return {"ok": False, "reason": f"connection_timeout: {e}"}
        except Exception as e:
            self._cleanup()
            reason = str(e)
            if "refused" in reason.lower():
                reason = "connection_refused"
            elif "timeout" in reason.lower():
                reason = "connection_timeout"
            self._push_status(LogLevel.ERROR, f"连接失败: {reason}")
            return {"ok": False, "reason": reason}

    def send(self, cmd: str) -> None:
        """发送命令（自动追加 \\r\\n）。"""
        if not self._is_connected:
            raise ConnectionError("Telnet session not connected")
        with self._busy_lock:
            self._is_busy = True
        try:
            self._raw_send(cmd + "\r\n")
        finally:
            with self._busy_lock:
                self._is_busy = False

    def recv(self, timeout: Optional[float] = None,
             silence_timeout: Optional[float] = None) -> str:
        """读取通道输出，实现动态静默超时 + 自动分页翻页。

        - 自动检测并翻页（--- More --- 等分页提示）
        - 进度回调：每 5 秒 或 每接收 10KB 数据推送进度
        - timeout 到期时返回当前缓冲数据，不抛异常
        """
        if not self._is_connected:
            raise ConnectionError("Telnet session not connected")

        if timeout is None:
            timeout = self.config.timeout
        if silence_timeout is None:
            silence_timeout = self.config.silence_timeout

        # 分页模式检测正则：直接检测 "More" 单词（华为 [42D 光标左移会把
        # "More" 文字覆盖掉，ANSI 清理后就只剩空格了，所以要在原始字节里检测）
        more_pattern = re.compile(r'[Mm]ore', re.IGNORECASE)
        # ANSI 转义码正则（来自 utils.py）
        ansi_re = re.compile(r"\x1b\[[^@-~]*[@-~]|\x1b[()][AB012]|\x1b\[.*?[@-~]")
        pagination_key = self.config.pagination_key or " "

        start_time = time.time()
        last_data_time = start_time
        buf: list[bytes] = []

        # 进度回调计数器
        bytes_received = 0
        last_progress_time = start_time
        last_data_len = 0

        while True:
            # close() 被调用时，立即退出
            if self._stop_event.is_set():
                raise ConnectionError("Session closed")

            elapsed = time.time() - start_time
            if elapsed > timeout:
                break

            self._sock.setblocking(False)
            try:
                data = self._sock.recv(4096)
                if data:
                    buf.append(data)
                    bytes_received += len(data)
                    last_data_time = time.time()

                    # 在原始字节里检测 "More"（华为 [42D 会覆盖 "More" 文字，
                    # ANSI 清理后 pattern 会消失，所以要在清理前检测）
                    # 分页处理：华为把 "More" 和光标覆盖内容分成两个 TCP 包，
                    # 必须按行累积，等收到完整行（含 \n）后再检测 More。
                    decoded_raw = data.decode("utf-8", errors="replace")
                    if more_pattern.search(decoded_raw):
                        time.sleep(0.1)
                        self._raw_send(pagination_key)
                        last_data_time = time.time()
                        continue

            except BlockingIOError:
                pass

            # 进度回调检查
            if bytes_received > last_data_len:
                time_since_last = time.time() - last_progress_time
                bytes_since_last = bytes_received - last_data_len
                should_progress = (time_since_last >= 5.0) or (bytes_since_last >= 10 * 1024)
                if should_progress:
                    self._push_status(
                        LogLevel.INFO,
                        f"progress: {bytes_received} bytes received, still receiving..."
                    )
                    last_progress_time = time.time()
                    last_data_len = bytes_received

            # 静默超时检查
            if time.time() - last_data_time > silence_timeout:
                break

            time.sleep(0.05)

        raw_output = b"".join(buf).decode("utf-8", errors="replace")
        # 清理残留的 "More" 行（华为分页符在 ANSI 清理后仍残留）
        cleaned_lines = [line for line in raw_output.split("\n")
                         if not more_pattern.search(line)]
        return "\n".join(cleaned_lines)

    def close(self) -> None:
        """关闭 Telnet 连接。"""
        self._stop_event.set()
        self._is_connected = False
        self._cleanup()
        self._push_status(LogLevel.INFO, "连接已关闭")

    def is_connected(self) -> bool:
        return self._is_connected

    def get_status(self, block: bool = False, timeout=None) -> Optional[dict]:
        """从状态队列中获取一条状态消息。

        AI 端可轮询此方法监听异步事件。

        Parameters
        ----------
        block : bool
            是否阻塞等待，False 则立即返回。
        timeout : Optional[float]
            阻塞等待超时（秒）。

        Returns
        -------
        Optional[dict]
            状态字典，或 None（队列为空时）。
        """
        try:
            return self.status_queue.get(block=block, timeout=timeout)
        except queue.Empty:
            return None

    # ------------------------------------------------------------------
    # 内部方法
    # ------------------------------------------------------------------

    def _raw_send(self, data: str) -> None:
        """直接发送字节。"""
        self._sock.send(data.encode("utf-8"))

    def _is_logged_in(self, data: str) -> bool:
        """判断是否已处于登录状态（简化版）。

        检查数据末尾是否有 '>' 或 '#' 提示符：
        - 数据末尾去掉空白后，最后一个非空白字符是 '>' 或 '#'
        - 且 '>' 前面是非字母数字字符
        华为设备 <testR1> 格式的 '>' 前面是 '1'（字母数字），不匹配。
        """
        if not data:
            return False
        stripped = data.rstrip()
        if not stripped:
            return False
        last = stripped[-1]
        if last not in (">", "#"):
            return False
        if len(stripped) == 1:
            return True  # 单独的 > 或 #
        # 找 > 前一个非空白字符
        idx = len(stripped) - 2
        while idx >= 0 and stripped[idx].isspace():
            idx -= 1
        if idx < 0:
            return True  # > 前面全是空白
        char_before = stripped[idx]
        if not char_before.isalnum():
            return True  # > 前面是非字母，是提示符（如 ' testR1>'>rstrip）
        return False

    def _wait_for_data(self, timeout: float, silence: Optional[float] = None) -> str:
        """等待任意数据到达，返回累积的原始字符串。"""
        if silence is None:
            silence = self.config.silence_timeout

        start = time.time()
        last_data = start
        buf: list[bytes] = []

        while time.time() - start < timeout:
            self._sock.setblocking(False)
            try:
                data = self._sock.recv(4096)
                if data:
                    buf.append(data)
                    last_data = time.time()
            except BlockingIOError:
                pass

            if time.time() - last_data > silence:
                break

            time.sleep(0.05)

        return b"".join(buf).decode("utf-8", errors="replace")

    def _apply_pagination_settings(self) -> None:
        """登录成功后发送禁用分页命令（如果有配置）。"""
        cmd = self.config.pagination_disable_cmd
        if cmd:
            time.sleep(0.3)
            self._raw_send(cmd + "\r\n")
            self._wait_for_data(timeout=5.0, silence=2.0)
            self._push_status(LogLevel.INFO, f"分页禁用命令已发送: {cmd}")

    def _cleanup(self) -> None:
        """清理 socket 资源。"""
        if self._sock:
            try:
                self._sock.close()
            except Exception:
                pass
            self._sock = None

    def _heartbeat_loop(self) -> None:
        """后台心跳线程，每 heartbeat_interval 秒发送 \\r\\n 防掉线。

        - is_busy 时跳过本次心跳（不打扰命令输入）
        - 心跳发送异常时推送 ERROR 状态
        - 正常心跳推送 DEBUG 状态（默认被阈值过滤，不进入队列）
        """
        while not self._stop_event.wait(self.config.heartbeat_interval):
            # 防干扰：命令执行中不发送心跳
            with self._busy_lock:
                if self._is_busy:
                    continue
            try:
                self._raw_send("\r\n")
                # DEBUG 级心跳日志，默认阈值(WARN)会过滤掉
                self._push_status(LogLevel.DEBUG, "heartbeat sent")
            except Exception as e:
                self._push_status(LogLevel.ERROR, f"heartbeat failed: {e}")

    def _push_status(self, level: LogLevel, msg: str,
                     extra: Optional[dict] = None) -> None:
        """推送状态消息到 status_queue（仅当 level >= threshold 时）。

        Parameters
        ----------
        level : LogLevel
            日志级别。
        msg : str
            状态描述文本。
        extra : Optional[dict]
            附加字段。
        """
        if int(level) >= self._log_level_threshold:
            status = make_status(level.name, msg, extra)
            self.status_queue.put(status)
