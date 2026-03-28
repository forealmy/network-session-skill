"""NetworkSessionSkill — 底层 SSH 交互式通道（Phase 1）。

核心功能：
- connect()       建立 SSH 连接，处理登录交互序列
- send_command()  发送命令（自动追加换行）
- read_output()   读取通道输出，实现动态静默超时
- close()         关闭连接
- is_connected()  连接状态查询
- get_status()    状态队列轮询（AI 用）
"""

import paramiko
import threading
import queue
import time
from typing import Optional

from .config import SessionConfig
from .exceptions import (
    AuthFailedError,
    ConnectionLostError,
    SessionTimeoutError,
    LoginSequenceError,
)
from .utils import LogLevel, make_status


# 登录状态机状态
class _LoginState:
    WAIT_USERNAME = "wait_username"
    WAIT_PASSWORD = "wait_password"
    WAIT_PROMPT = "wait_prompt"


class NetworkSessionSkill:
    """底层 SSH/Telnet 交互式通道。

    Phase 1 实现：connect / send_command / read_output + 状态队列。
    不使用 netmiko 等高级封装，直接操作 paramiko.Channel。
    """

    def __init__(self, config: SessionConfig):
        self.config = config
        self._client: Optional[paramiko.SSHClient] = None
        self._channel: Optional[paramiko.Channel] = None
        self._is_connected: bool = False

        # 防干扰锁（Phase 2）
        self._is_busy: bool = False
        self._busy_lock: threading.Lock = threading.Lock()

        # 停止事件（控制心跳线程退出，Phase 2）
        self._stop_event: threading.Event = threading.Event()

        # 日志阈值：默认 WARN(30) 及以上才推送到 status_queue（Phase 2）
        self._log_level_threshold: int = LogLevel.WARN

        # 状态队列
        self.status_queue: queue.Queue = queue.Queue()

    # ------------------------------------------------------------------
    # 公共 API
    # ------------------------------------------------------------------

    def connect(self) -> dict:
        """建立 SSH 连接并完成登录序列。

        Returns
        -------
        dict
            {'ok': True}  或  {'ok': False, 'reason': '...'}

        可能的 reason 字符串：
            auth_failed       — 认证失败
            connection_refused — 连接被拒绝
            connection_timeout — 连接超时
            login_sequence_error — 未识别到预期 prompt
            <原始异常信息>     — 其他错误
        """
        try:
            # 1. 构建 SSHClient，设置缺失主机密钥策略
            client = paramiko.SSHClient()
            client.set_missing_host_key_policy(paramiko.AutoAddPolicy())

            # 2. 尝试连接
            connect_kwargs = {
                "hostname": self.config.hostname,
                "port": self.config.port,
                "username": self.config.username,
                "timeout": self.config.timeout,
                "look_for_keys": self.config.look_for_keys,
                "allow_agent": self.config.allow_agent,
            }
            if self.config.password:
                connect_kwargs["password"] = self.config.password

            client.connect(**connect_kwargs)

            # 3. 打开交互式 shell
            self._channel = client.invoke_shell(
                term=self.config.term,
                width=self.config.width,
                height=self.config.height,
            )
            self._client = client

            # 4. 处理登录交互序列
            self._run_login_sequence()

            # 5. 登录成功后清空残留缓冲（读取残留的 prompt/空格）
            self._drain_buffer(timeout=1.0, silence_timeout=0.5)

            # 6. 标记连接状态
            self._is_connected = True

            # Phase 2: 启动心跳线程
            threading.Thread(target=self._heartbeat_loop, daemon=True).start()
            self._push_status(LogLevel.INFO, "连接已建立")

            return {"ok": True}

        except paramiko.AuthenticationException:
            self._cleanup()
            self._push_status(LogLevel.ERROR, "连接失败: auth_failed")
            return {"ok": False, "reason": "auth_failed"}
        except (ConnectionRefusedError, OSError) as e:
            self._cleanup()
            reason = str(e)
            if "refused" in reason.lower():
                reason = "connection_refused"
            self._push_status(LogLevel.ERROR, f"连接失败: {reason}")
            return {"ok": False, "reason": reason}
        except SessionTimeoutError:
            self._cleanup()
            self._push_status(LogLevel.ERROR, "连接失败: connection_timeout")
            return {"ok": False, "reason": "connection_timeout"}
        except LoginSequenceError as e:
            self._cleanup()
            self._push_status(LogLevel.ERROR, f"连接失败: login_sequence_error: {e}")
            return {"ok": False, "reason": f"login_sequence_error: {e}"}
        except Exception as e:
            self._cleanup()
            reason = str(e)
            self._push_status(LogLevel.ERROR, f"连接失败: {reason}")
            return {"ok": False, "reason": reason}

    def send_command(self, cmd: str) -> None:
        """发送命令（自动追加换行符）。

        Phase 2: 使用 is_busy 锁防止命令执行期间被心跳干扰。

        Parameters
        ----------
        cmd : str
            要发送的命令。

        Raises
        ------
        ConnectionLostError
            若当前未连接。
        """
        if not self._is_connected:
            raise ConnectionLostError("Session not connected")

        with self._busy_lock:
            self._is_busy = True
        try:
            self._channel.send(cmd + "\n")
        finally:
            with self._busy_lock:
                self._is_busy = False

    def read_output(
        self,
        timeout: Optional[float] = None,
        silence_timeout: Optional[float] = None,
    ) -> str:
        """读取通道输出，实现动态静默超时。

        Phase 2: stop_event 检查 — close() 被调用时立即抛出 ConnectionError。
        Phase 3: 进度回调机制 — 每 5 秒 或 每接收 10KB 数据时推送进度信号。

        策略：
        - 若设备持续输出数据，则持续读取不停止
        - 只有当设备静默超过 silence_timeout 才返回
        - 若 overall timeout 到达，无论是否还在输出，强制返回
        - 返回原始字节串（保留 ANSI 码），用 clean_ansi() 自行清理
        - 分页符如 --- More --- 原样透传，不自动注入空格/回车

        Parameters
        ----------
        timeout : Optional[float]
            整体超时（秒），None 则使用 config.timeout。
        silence_timeout : Optional[float]
            静默超时（秒），None 则使用 config.silence_timeout。

        Returns
        -------
        str
            原始输出（含 ANSI 码）。
        """
        if not self._is_connected:
            raise ConnectionLostError("Session not connected")

        if timeout is None:
            timeout = self.config.timeout
        if silence_timeout is None:
            silence_timeout = self.config.silence_timeout

        start_time = time.time()
        last_data_time = start_time
        buffer: list[bytes] = []

        # Phase 3: 进度回调计数器
        bytes_received = 0
        last_progress_time = start_time
        last_data_len = 0  # 上次推送进度时的字节数

        while True:
            # Phase 2: close() 被调用时，立即退出
            if self._stop_event.is_set():
                raise ConnectionError("Session closed")

            elapsed = time.time() - start_time

            # 整体超时检测
            if elapsed > timeout:
                break

            # 有数据可读
            if self._channel.recv_ready():
                data = self._channel.recv(4096)
                if data:
                    buffer.append(data)
                    bytes_received += len(data)
                    last_data_time = time.time()
            else:
                # 无数据，检查静默超时
                if time.time() - last_data_time > silence_timeout:
                    break
                time.sleep(0.05)  # 短暂休眠，继续轮询

            # Phase 3: 进度回调检查（混合模式：5秒 或 10KB，哪个先到）
            if bytes_received > last_data_len:  # 有新数据时才考虑推送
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

        return b"".join(buffer).decode("utf-8", errors="replace")

    def close(self) -> None:
        """关闭 SSH 连接，释放所有资源。

        Phase 2: 设置 stop_event 停止心跳线程，推送 INFO 状态。
        """
        self._stop_event.set()
        self._is_connected = False

        if self._channel:
            try:
                self._channel.close()
            except Exception:
                pass
            self._channel = None

        if self._client:
            try:
                self._client.close()
            except Exception:
                pass
            self._client = None

        self._push_status(LogLevel.INFO, "连接已关闭")

    def is_connected(self) -> bool:
        """返回当前是否处于已连接状态。"""
        return self._is_connected

    def get_status(self, block: bool = False, timeout=None) -> Optional[dict]:
        """从状态队列中获取一条状态消息。

        AI 端可轮询此方法监听异步事件（Phase 2 推送阶段事件）。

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

    def _run_login_sequence(self) -> None:
        """处理 SSH 登录交互序列。

        状态机：WAIT_USERNAME → WAIT_PASSWORD → WAIT_PROMPT

        使用动态静默超时等待各阶段 prompt：
        - 若超时则强制推进（有些设备不显示 username prompt）
        - 成功检测到提示符后进入下一状态
        """
        cfg = self.config
        channel = self._channel
        assert channel is not None

        state = _LoginState.WAIT_USERNAME
        password_sent = False

        # 读取首次 banner/username prompt（给予稍长初始静默）
        self._wait_for(
            lambda: self._peek(channel),
            condition=lambda data: cfg.username_prompt.lower() in data.lower(),
            timeout=cfg.timeout,
            silence_timeout=cfg.silence_timeout,
        )

        # 发送用户名
        channel.send(cfg.username + "\n")
        state = _LoginState.WAIT_PASSWORD

        # 等待 password prompt
        self._wait_for(
            lambda: self._peek(channel),
            condition=lambda data: cfg.password_prompt.lower() in data.lower(),
            timeout=cfg.timeout,
            silence_timeout=cfg.silence_timeout,
        )

        # 发送密码
        if cfg.password:
            channel.send(cfg.password + "\n")
            password_sent = True

        # 等待登录完成 prompt（'>' 或 '#'）
        state = _LoginState.WAIT_PROMPT
        start = time.time()

        while time.time() - start < cfg.timeout:
            raw = self._peek(channel)
            for pattern in cfg.login_done_patterns:
                if pattern in raw:
                    return  # 登录成功
            time.sleep(0.1)

        raise LoginSequenceError(
            f"Login sequence failed at state={state}, "
            f"password_sent={password_sent}"
        )

    def _wait_for(
        self,
        peek_fn,
        condition,
        timeout: float,
        silence_timeout: float,
    ) -> str:
        """等待指定条件满足，支持动态静默超时。

        Parameters
        ----------
        peek_fn : callable
            用于获取当前累积数据的函数（不消费 buffer）。
        condition : callable
            条件函数，接收 data，返回 True 表示满足。
        timeout : float
            整体超时。
        silence_timeout : float
            静默超时。

        Returns
        -------
        str
            满足条件时的全部数据。

        Raises
        ------
        SessionTimeoutError
            整体超时。
        LoginSequenceError
            条件在超时前始终不满足。
        """
        start_time = time.time()
        last_data_time = start_time
        buffer_parts: list[str] = []

        while True:
            elapsed = time.time() - start_time
            if elapsed > timeout:
                raise SessionTimeoutError(
                    f"_wait_for timeout={timeout}s, "
                    f"elapsed={elapsed:.1f}s"
                )

            if self._channel.recv_ready():
                data = self._channel.recv(4096).decode("utf-8", errors="replace")
                buffer_parts.append(data)
                last_data_time = time.time()
                all_data = "".join(buffer_parts)
                if condition(all_data):
                    return all_data
            else:
                if time.time() - last_data_time > silence_timeout:
                    # 静默超时，强制推进
                    all_data = "".join(buffer_parts)
                    if condition(all_data):
                        return all_data
                    # 不满足条件也要继续尝试，给调用方返回已累积数据
                    raise LoginSequenceError(
                        f"_wait_for silence_timeout={silence_timeout}s "
                        f"reached without condition match"
                    )
                time.sleep(0.05)

    def _peek(self, channel: paramiko.Channel) -> str:
        """消费通道中已有的所有数据（recv 不阻塞），拼成字符串返回。

        不会清空内部 buffer，只用于检测 prompt。
        """
        parts: list[str] = []
        while channel.recv_ready():
            parts.append(channel.recv(4096).decode("utf-8", errors="replace"))
        return "".join(parts)

    def _drain_buffer(self, timeout: float, silence_timeout: float) -> str:
        """登录后清空残留缓冲，等价于一次 read_output 但不关心内容。"""
        return self.read_output(timeout=timeout, silence_timeout=silence_timeout)

    def _cleanup(self) -> None:
        """清理资源（供异常路径调用）。"""
        self._is_connected = False
        if self._channel:
            try:
                self._channel.close()
            except Exception:
                pass
            self._channel = None
        if self._client:
            try:
                self._client.close()
            except Exception:
                pass
            self._client = None

    def _heartbeat_loop(self) -> None:
        """后台心跳线程，每 heartbeat_interval 秒发送 \\n 防掉线。

        - is_busy 时跳过本次心跳（不打扰命令输入）
        - 心跳发送异常时推送 ERROR 状态
        - 正常心跳推送 DEBUG 状态（默认阈值 WARN 会过滤掉）
        """
        while not self._stop_event.wait(self.config.heartbeat_interval):
            # 防干扰：命令执行中不发送心跳
            with self._busy_lock:
                if self._is_busy:
                    continue
            try:
                self._channel.send("\n")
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
