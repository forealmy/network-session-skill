"""
ConnectionManager — 多设备连接池管理

功能：
1. 批量设备连接（一次性 connect 多台设备）
2. 长连接保活（监控 is_connected()，自动重连）
3. 全局状态队列汇聚（AI 只轮询一个队列）
4. 批量命令下发（单播/广播）
5. 生命周期管理（引用计数 + 超时兜底）

设计决策：
- 连接失败策略：跳过继续，不全部失败，失败设备记录到 failed_devices
- 心跳管理：Session 自己管，Manager 只监控 is_connected() + 触发重连
- 状态队列：全局队列汇聚，Session 有新状态自动转发
- 重连机制：自动重连 1 次，失败抛异常给 AI 决策
- 引用计数：try/finally 显式释放 + 超时兜底
"""

import sys
import time
import queue
import threading
import weakref
from typing import Optional, Callable, Literal
from dataclasses import dataclass, field

SKILL_DIR = r"C:\Users\qq110\.openclaw\workspace\skills\network-session-skill"

# ---------------------------------------------------------------------------
# 加载依赖模块
# ---------------------------------------------------------------------------
import importlib.util

spec_u = importlib.util.spec_from_file_location("utils", f"{SKILL_DIR}\\utils.py")
u = importlib.util.module_from_spec(spec_u)
sys.modules["utils"] = u
spec_u.loader.exec_module(u)
LogLevel = u.LogLevel
make_status = u.make_status

# 加载 transport_telnet
sys.modules["network_session_skill"] = type(sys)("network_session_skill")
sys.modules["network_session_skill"].__path__ = [SKILL_DIR]
sys.modules["network_session_skill"].utils = u
spec_t = importlib.util.spec_from_file_location("t", f"{SKILL_DIR}\\transport_telnet.py")
m = importlib.util.module_from_spec(spec_t)
m.utils = u
sys.modules["tel"] = m
spec_t.loader.exec_module(m)
TelnetConfig = m.TelnetConfig
TelnetSession = m.TelnetSession


# ---------------------------------------------------------------------------
# 异常定义
# ---------------------------------------------------------------------------

class ConnectionManagerError(Exception):
    """基础异常。"""
    pass


class DeviceConnectionError(ConnectionManagerError):
    """设备连接失败。"""
    def __init__(self, device_name: str, reason: str):
        self.device_name = device_name
        self.reason = reason
        super().__init__(f"[{device_name}] 连接失败: {reason}")


class DeviceOperationError(ConnectionManagerError):
    """设备操作失败（命令下发等）。"""
    def __init__(self, device_name: str, reason: str):
        self.device_name = device_name
        self.reason = reason
        super().__init__(f"[{device_name}] 操作失败: {reason}")


class AllDevicesFailedError(ConnectionManagerError):
    """所有设备都连接失败。"""
    def __init__(self, failed_devices: dict):
        self.failed_devices = failed_devices
        super().__init__(f"所有 {len(failed_devices)} 台设备连接失败")


# ---------------------------------------------------------------------------
# 配置
# ---------------------------------------------------------------------------

@dataclass
class ConnectionManagerConfig:
    """Manager 全局配置。"""
    # 重连
    max_reconnect_attempts: int = 2       # 单次断开最多重连几次
    reconnect_interval: float = 15.0       # 重连前等待秒数
    # 监控
    health_check_interval: float = 10.0   # 心跳检查间隔（秒）
    # 日志
    log_level_threshold: int = 20         # INFO 及以上推送到全局状态队列


# ---------------------------------------------------------------------------
# 会话包装器
# ---------------------------------------------------------------------------

@dataclass
class SessionWrapper:
    """对单个设备的会话包装器。"""
    name: str                     # 设备名称（AI 用）
    config: TelnetConfig          # 连接配置
    session: TelnetSession        # 实际 session
    connected_at: Optional[float] = None   # 连接建立时间
    is_alive: bool = False        # 是否在线
    reconnect_count: int = 0      # 累计重连次数
    total_disconnects: int = 0    # 累计断开次数
    last_error: Optional[str] = None  # 最近一次错误原因


# ---------------------------------------------------------------------------
# ConnectionManager
# ---------------------------------------------------------------------------

class ConnectionManager:
    """
    多设备连接池管理器。

    使用示例
    --------
    ```python
    cfg = TelnetConfig(host="192.168.1.1", port=23, username="admin", password="pass")
    manager = ConnectionManager(config=ConnectionManagerConfig())
    manager.add_device("Router1", cfg)

    # 批量连接
    results = manager.connect_all()
    print(manager.get_status_summary())

    # 命令下发
    manager.send("Router1", "display version")

    # 广播
    manager.broadcast("display ip interface brief")

    # AI 轮询状态
    status = manager.get_global_status(block=True, timeout=5.0)

    # 释放
    manager.release()
    ```
    """

    def __init__(self, config: Optional[ConnectionManagerConfig] = None):
        self.config = config or ConnectionManagerConfig()
        self._devices: dict[str, SessionWrapper] = {}    # name -> SessionWrapper
        self._lock = threading.Lock()

        # 全局状态队列（AI 只轮询这个）
        self._global_status_queue: queue.Queue = queue.Queue()

        # 后台监控线程
        self._monitor_thread: Optional[threading.Thread] = None
        self._stop_event = threading.Event()

        # 引用计数（生命周期管理）
        self._ref_count = 0
        self._ref_lock = threading.Lock()

        # 最后一次汇总状态（用于 get_status_summary）
        self._last_summary: Optional[dict] = None

        # 后台 Session 状态转发线程
        self._forwarder_thread: Optional[threading.Thread] = None

    # ------------------------------------------------------------------
    # 生命周期
    # ------------------------------------------------------------------

    def acquire(self) -> "ConnectionManager":
        """增加引用计数。"""
        with self._ref_lock:
            self._ref_count += 1
        self._ensure_background_threads()
        return self

    def release(self) -> None:
        """减少引用计数，到 0 时关闭所有连接。"""
        with self._ref_lock:
            self._ref_count -= 1
            if self._ref_count > 0:
                return

        self._shutdown()

    def __enter__(self) -> "ConnectionManager":
        return self.acquire()

    def __exit__(self, exc_type, exc_val, exc_tb) -> None:
        self.release()

    def _ensure_background_threads(self) -> None:
        """启动后台线程（如果尚未启动）。"""
        if self._monitor_thread is None or not self._monitor_thread.is_alive():
            self._stop_event.clear()
            self._monitor_thread = threading.Thread(target=self._health_check_loop, daemon=True, name="CM-HealthCheck")
            self._monitor_thread.start()

        if self._forwarder_thread is None or not self._forwarder_thread.is_alive():
            self._forwarder_thread = threading.Thread(target=self._forward_status_loop, daemon=True, name="CM-StatusForward")
            self._forwarder_thread.start()

    def _shutdown(self) -> None:
        """关闭所有连接和后台线程。"""
        self._stop_event.set()

        with self._lock:
            for name, dw in self._devices.items():
                try:
                    dw.session.close()
                except Exception:
                    pass
            self._devices.clear()

        self._push_global_status(LogLevel.INFO, f"ConnectionManager 已关闭")

    # ------------------------------------------------------------------
    # 设备管理
    # ------------------------------------------------------------------

    def add_device(self, name: str, config: TelnetConfig) -> None:
        """
        添加一台设备到池中（不立即连接）。

        Parameters
        ----------
        name : str
            设备名称，AI 用此名称引用设备。
        config : TelnetConfig
            连接配置。
        """
        # 确保 config 有正确的 log_level_threshold
        config.log_level_threshold = self.config.log_level_threshold

        with self._lock:
            if name in self._devices:
                raise ValueError(f"设备 '{name}' 已存在")
            self._devices[name] = SessionWrapper(name=name, config=config, session=TelnetSession(config))

        self._push_global_status(LogLevel.INFO, f"设备已添加: {name}")

    def remove_device(self, name: str) -> None:
        """从池中移除一台设备。"""
        with self._lock:
            if name not in self._devices:
                return
            try:
                self._devices[name].session.close()
            except Exception:
                pass
            del self._devices[name]

        self._push_global_status(LogLevel.INFO, f"设备已移除: {name}")

    def get_device(self, name: str) -> Optional[SessionWrapper]:
        return self._devices.get(name)

    # ------------------------------------------------------------------
    # 连接操作
    # ------------------------------------------------------------------

    def connect(self, name: str, retries: int = 1) -> bool:
        """
        连接单台设备。

        Returns
        -------
        bool
            是否连接成功。
        """
        with self._lock:
            dw = self._devices.get(name)
        if dw is None:
            self._push_global_status(LogLevel.ERROR, f"设备不存在: {name}")
            return False

        result = dw.session.connect()
        if result.get("ok"):
            dw.connected_at = time.time()
            dw.is_alive = True
            dw.last_error = None
            self._push_global_status(LogLevel.INFO, f"[{name}] 连接成功")
            self._drain_session_status(dw)
            return True
        else:
            reason = result.get("reason", "unknown")
            dw.is_alive = False
            dw.last_error = reason
            self._push_global_status(LogLevel.WARN, f"[{name}] 连接失败: {reason}")
            return False

    def connect_all(self, fail_fast: bool = False) -> dict[str, bool]:
        """
        批量连接所有已添加的设备。

        Parameters
        ----------
        fail_fast : bool
            如果 True，遇到第一个失败就停止（暂不支持）。
            当前总是跳过继续，失败设备记录到 failed_devices。

        Returns
        -------
        dict[str, bool]
            name -> 是否连接成功。
        """
        results = {}
        failed_devices = {}

        with self._lock:
            device_items = list(self._devices.items())

        for name, dw in device_items:
            # 重置 session
            dw.session = TelnetSession(dw.config)
            result = dw.session.connect()
            if result.get("ok"):
                dw.connected_at = time.time()
                dw.is_alive = True
                dw.last_error = None
                results[name] = True
                self._push_global_status(LogLevel.INFO, f"[{name}] 连接成功")
                self._drain_session_status(dw)
            else:
                reason = result.get("reason", "unknown")
                dw.is_alive = False
                dw.last_error = reason
                results[name] = False
                failed_devices[name] = reason
                self._push_global_status(LogLevel.WARN, f"[{name}] 连接失败: {reason}")

        self._update_summary()

        if not results:
            raise ConnectionManagerError("没有已添加的设备")
        if len(failed_devices) == len(results):
            raise AllDevicesFailedError(failed_devices)

        self._push_global_status(
            LogLevel.INFO,
            f"批量连接完成: {sum(results.values())}/{len(results)} 成功, {len(failed_devices)} 失败"
        )
        return results

    def disconnect(self, name: str) -> None:
        """断开单台设备。"""
        with self._lock:
            dw = self._devices.get(name)
        if dw is None:
            return
        try:
            dw.session.close()
        except Exception:
            pass
        dw.is_alive = False
        dw.connected_at = None
        self._push_global_status(LogLevel.INFO, f"[{name}] 已断开")

    def disconnect_all(self) -> None:
        """断开所有设备。"""
        with self._lock:
            for name, dw in self._devices.items():
                try:
                    dw.session.close()
                except Exception:
                    pass
                dw.is_alive = False
                dw.connected_at = None
        self._push_global_status(LogLevel.INFO, "已断开所有设备")

    # ------------------------------------------------------------------
    # 命令下发
    # ------------------------------------------------------------------

    def send(self, name: str, cmd: str) -> str:
        """
        向指定设备发送命令，返回输出。

        Parameters
        ----------
        name : str
            设备名称。
        cmd : str
            命令字符串。

        Returns
        -------
        str
            设备输出。

        Raises
        ------
        DeviceOperationError
            设备不在线或命令执行失败。
        """
        with self._lock:
            dw = self._devices.get(name)
        if dw is None:
            raise DeviceOperationError(name, "设备不存在")
        if not dw.is_alive or not dw.session.is_connected():
            raise DeviceOperationError(name, "设备未连接")

        try:
            dw.session.send(cmd)
            output = dw.session.recv(timeout=dw.config.timeout)
            self._push_global_status(LogLevel.DEBUG, f"[{name}] 命令已下发: {cmd[:30]}")
            return output
        except ConnectionError as e:
            dw.is_alive = False
            dw.total_disconnects += 1
            self._push_global_status(LogLevel.ERROR, f"[{name}] 连接断开: {e}")
            raise DeviceOperationError(name, f"连接断开: {e}")

    def broadcast(self, cmd: str, timeout: Optional[float] = None) -> dict[str, str]:
        """
        向所有在线设备广播命令。

        Parameters
        ----------
        cmd : str
            命令字符串。
        timeout : Optional[float]
            每台设备的 recv 超时。

        Returns
        -------
        dict[str, str]
            name -> 输出。
        """
        if timeout is None:
            timeout = 10.0

        results = {}
        with self._lock:
            online = [(n, dw) for n, dw in self._devices.items() if dw.is_alive and dw.session.is_connected()]

        for name, dw in online:
            try:
                old_timeout = dw.config.timeout
                dw.config.timeout = timeout
                dw.session.send(cmd)
                output = dw.session.recv(timeout=timeout)
                results[name] = output
                dw.config.timeout = old_timeout
            except Exception as e:
                results[name] = f"<error: {e}>"
                self._push_global_status(LogLevel.WARN, f"[{name}] 广播命令失败: {e}")

        return results

    # ------------------------------------------------------------------
    # 状态查询
    # ------------------------------------------------------------------

    def is_online(self, name: str) -> bool:
        """查询指定设备是否在线。"""
        with self._lock:
            dw = self._devices.get(name)
        if dw is None:
            return False
        return dw.is_alive and dw.session.is_connected()

    def get_status_summary(self) -> dict:
        """
        获取全局连接状态汇总。

        Returns
        -------
        dict
            {
              "total": int,
              "online": int,
              "offline": int,
              "devices": {
                name: {"is_alive": bool, "reconnect_count": int,
                       "total_disconnects": int, "uptime": float, "last_error": str}
              }
            }
        """
        self._update_summary()
        return self._last_summary

    def get_failed_devices(self) -> dict[str, str]:
        """获取连接失败的设备及原因。"""
        with self._lock:
            return {n: dw.last_error for n, dw in self._devices.items()
                    if not dw.is_alive and dw.last_error is not None}

    # ------------------------------------------------------------------
    # 全局状态队列（AI 只轮询这个）
    # ------------------------------------------------------------------

    def get_global_status(self, block: bool = False, timeout: Optional[float] = None) -> Optional[dict]:
        """
        从全局状态队列获取一条状态消息。

        AI 端只轮询这个方法，不需要逐个设备轮询。

        Parameters
        ----------
        block : bool
            是否阻塞等待。
        timeout : Optional[float]
            阻塞等待超时（秒）。

        Returns
        -------
        Optional[dict]
            状态字典，或 None（队列为空）。
        """
        try:
            return self._global_status_queue.get(block=block, timeout=timeout)
        except queue.Empty:
            return None

    def _push_global_status(self, level: LogLevel, msg: str, extra: Optional[dict] = None) -> None:
        """推送一条全局状态消息。"""
        if int(level) >= self.config.log_level_threshold:
            status = make_status(level.name, msg, extra)
            try:
                self._global_status_queue.put_nowait(status)
            except queue.Full:
                pass  # 队列满时丢弃最旧的消息（不应该发生）

    # ------------------------------------------------------------------
    # 后台线程
    # ------------------------------------------------------------------

    def _health_check_loop(self) -> None:
        """后台健康检查线程：定期检查 is_connected()，断开时触发重连。"""
        while not self._stop_event.wait(self.config.health_check_interval):
            with self._lock:
                device_items = list(self._devices.items())

            for name, dw in device_items:
                if not dw.is_alive:
                    continue

                # 检查实际连接状态
                if not dw.session.is_connected():
                    if dw.is_alive:  # 状态突变：在线 -> 离线
                        dw.is_alive = False
                        dw.total_disconnects += 1
                        self._push_global_status(
                            LogLevel.WARN,
                            f"[{name}] 连接已断开，触发重连 ({dw.total_disconnects}次累计)"
                        )
                        # 触发重连
                        self._reconnect_single(dw)

                # 刷新汇总
            self._update_summary()

    def _forward_status_loop(self) -> None:
        """后台状态转发线程：从各 Session 的 status_queue 转发到全局队列。"""
        while not self._stop_event.is_set():
            with self._lock:
                device_items = list(self._devices.items())

            for name, dw in device_items:
                try:
                    while True:
                        st = dw.session.get_status(block=False)
                        if st is None:
                            break
                        # 过滤 DEBUG 级（默认阈值 INFO=20）
                        if st["level_num"] <= 10:
                            continue
                        self._global_status_queue.put_nowait(st)
                except Exception:
                    pass

            time.sleep(0.5)  # 避免 CPU 忙轮询

    def _reconnect_single(self, dw: SessionWrapper) -> bool:
        """
        对单个 SessionWrapper 执行重连。

        策略：自动重连 1 次，失败后更新 last_error 由 AI 决策。
        """
        for attempt in range(1, self.config.max_reconnect_attempts + 1):
            self._push_global_status(LogLevel.INFO, f"[{dw.name}] 重连尝试 {attempt}/{self.config.max_reconnect_attempts}...")
            time.sleep(self.config.reconnect_interval)

            dw.session = TelnetSession(dw.config)
            result = dw.session.connect()
            if result.get("ok"):
                dw.connected_at = time.time()
                dw.is_alive = True
                dw.reconnect_count += 1
                dw.last_error = None
                self._push_global_status(
                    LogLevel.INFO,
                    f"[{dw.name}] 重连成功 (第 {dw.reconnect_count} 次)"
                )
                self._drain_session_status(dw)
                return True
            else:
                reason = result.get("reason", "unknown")
                dw.last_error = reason
                self._push_global_status(LogLevel.WARN, f"[{dw.name}] 重连失败: {reason}")

        # 重连耗尽，抛异常给 AI 决策
        self._push_global_status(
            LogLevel.ERROR,
            f"[{dw.name}] 重连耗尽，请 AI 决策如何处理"
        )
        return False

    def _drain_session_status(self, dw: SessionWrapper) -> None:
        """消费 Session 状态队列中的消息（连接/重连后调用）。"""
        try:
            while True:
                st = dw.session.get_status(block=False)
                if st is None:
                    break
                if st["level_num"] <= 10:
                    continue
                self._global_status_queue.put_nowait(st)
        except Exception:
            pass

    def _update_summary(self) -> None:
        """更新全局汇总状态（每健康检查周期调用一次）。"""
        with self._lock:
            devices = {}
            online_count = 0
            offline_count = 0

            for name, dw in self._devices.items():
                uptime = time.time() - dw.connected_at if dw.connected_at else 0.0
                is_online = dw.is_alive and dw.session.is_connected()
                if is_online:
                    online_count += 1
                else:
                    offline_count += 1

                devices[name] = {
                    "is_alive": is_online,
                    "reconnect_count": dw.reconnect_count,
                    "total_disconnects": dw.total_disconnects,
                    "uptime": uptime,
                    "last_error": dw.last_error,
                    "host": dw.config.host,
                    "port": dw.config.port,
                }

            self._last_summary = {
                "total": len(self._devices),
                "online": online_count,
                "offline": offline_count,
                "devices": devices,
            }
