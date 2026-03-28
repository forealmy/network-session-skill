# NetworkSessionSkill

**底层 SSH/Telnet 持久通道** — 为 AI Agent 提供可靠的网络设备交互读写接口。

> 不是另一个 Netmiko。本模块只负责"发送了没""收到了没""断了没"，**决策权完全交给 AI**。

---

## 定位

| 维度 | netmiko-ext（旧） | NetworkSessionSkill（新） |
|------|-------------------|--------------------------|
| 目标 | 封装好的命令执行 | 纯粹的读写通道 |
| 分页 | 自动处理 | 原样透传，AI 决策 |
| 错误处理 | 自动重连/恢复 | 只推送状态，AI 决策 |
| 登录序列 | 封装 | 自动处理（可观测） |
| 层級 | 业务层封装 | 传输层裸接口 |
| AI 信任度 | AI 自己写代码绕过 | AI 真的在用 |

**核心原则**：模块是"哑工具"，AI 是"聪明的调度者"。

---

## 架构

### 双通道模型

```
┌─────────────────────────────────────────────────────┐
│                    AI Agent                          │
│                                                      │
│   数据通道 ──────► send() / recv() ──────► 设备    │
│                    (命令/输出原始字节流)              │
│                                                      │
│   状态通道 ──────► get_status() ◄──── 状态队列      │
│                    (心跳/异常/进度回调)               │
└─────────────────────────────────────────────────────┘
```

### 文件结构

```
network-session-skill/
├── __init__.py
├── config.py              ← 配置模型（host/port/username/password/timeout...）
├── exceptions.py          ← 自定义异常
├── utils.py               ← LogLevel / clean_ansi / make_status
├── session.py             ← SSH 版本（参考实现）
├── transport_telnet.py    ← Telnet 版本（主实现，已验证）
└── test_demo.py           ← 模拟 AI 调用脚本
```

---

## Phase 1 — 基础读写通道

### 核心 API

```python
from network_session_skill import TelnetSession, TelnetConfig

cfg = TelnetConfig(
    host="192.168.73.130",
    port=32769,
    username="testR1",
    password="",          # 已登录设备可留空
    timeout=15.0,
    silence_timeout=3.0,   # 动态静默超时（秒）
)
session = TelnetSession(cfg)

result = session.connect()
# → {'ok': True}  或  {'ok': False, 'reason': 'auth_failed'}

session.send("display version")
output = session.recv(timeout=15.0, silence_timeout=3.0)
# → 原始字节串（含 ANSI 码），用 clean_ansi() 清洗

session.close()
```

### 动态静默超时

传统方式：固定 timeout，到期返回（长命令可能被截断）

本模块：设备持续输出就继续等，超过 `silence_timeout` 静默才返回

```
设备持续吐数据 → 一直等
设备静默超过 N 秒 → 返回已累积的数据
```

用途：`dis ap all`（8000 AP，可能持续几十秒）不会被中途截断。

### 登录序列自动处理

```python
# 自动识别两种情况：
# 1. 设备显示 username: → 输入用户名/密码
# 2. 设备已处于 > 或 # 提示符 → 直接就绪
connect()  # 自动完成，无需手动处理登录
```

---

## Phase 2 — 心跳保活 + 状态通道

### 心跳防干扰

```python
session.send("display version")
#   ▲ is_busy = True（send 期间加锁）
# 心跳线程检测到 is_busy，跳过本次心跳
#   ▼ is_busy = False（recv 返回后解锁）
# 心跳恢复正常
```

心跳每 10s 发 `\r\n`（可配置），`is_busy=True` 时跳过，不干扰命令输入。

### 状态通道

```python
# 连接状态推送
result = session.connect()
st = session.get_status(block=False)
# → {'level': 'INFO', 'level_num': 20, 'msg': '连接已建立', 'time': 1774702697.23}

# AI 主动轮询获取异步事件
st = session.get_status(block=True, timeout=5.0)
```

日志级别（`LogLevel`）：
| 级别 | 值 | 默认推送到队列？ |
|------|-----|----------------|
| DEBUG | 10 | ❌（调低 threshold 才可见） |
| INFO | 20 | ❌ |
| WARN | 30 | ✅ 默认 |
| ERROR | 40 | ✅ |

`connect` 成功 → INFO 推送（需 threshold<=INFO 才可见）
`connect` 失败 → ERROR 推送
心跳失败 → ERROR 推送

---

## Phase 3 — 进度回调 + 长命令处理

### 进度回调机制

长命令执行时，AI 需要知道"还活着"：

```python
# recv 内部自动推送进度信号（写入 status_queue）
# 触发条件：每 5 秒 或 每接收 10KB（哪个先到）
# level = INFO，默认 threshold=WARN=30，所以 AI 默认看不到
# AI 需要时：session._log_level_threshold = LogLevel.INFO

session.send("dis ap all")
while True:
    out = session.recv(timeout=60.0, silence_timeout=10.0)
    st = session.get_status(block=False)
    if st and st['level'] == 'INFO' and 'progress' in st['msg']:
        print(f"进度: {st['msg']}")  # "progress: 45000 bytes received, still receiving..."
    if clean_ansi(out).rstrip().endswith('>'):
        break
```

### 分页透传

设备输出 `--- More ---` 时，**原样返回给 AI**，AI 决定：
- 发 ` `（空格）继续翻页
- 发 `q` 退出
- 发其他命令

模块不做任何自动处理。

### timeout 不抛异常

```python
# timeout 到期：直接返回当前已累积的数据，不抛异常
result = session.recv(timeout=0.5)
# → 返回 bytes，哪怕为空也不报错
# AI 自行判断：数据是否完整？是否需要重试？
```

---

## 使用示例

```python
from network_session_skill import TelnetSession, TelnetConfig, clean_ansi

cfg = TelnetConfig(
    host="192.168.73.130",
    port=32769,
    username="testR1",
    timeout=15.0,
    silence_timeout=5.0,
    heartbeat_interval=10.0,
    log_level_threshold=30,  # WARN 及以上才推送
)

session = TelnetSession(cfg)

# 建立连接
result = session.connect()
if not result.get("ok"):
    print(f"连接失败: {result.get('reason')}")
    exit(1)

# 检查状态队列
st = session.get_status(block=False)
print(f"状态: {st['msg']}")

# 发送命令
session.send("display version")
out = session.recv(timeout=15.0, silence_timeout=3.0)
print(clean_ansi(out))

# 进入系统视图
session.send("system-view")
out = session.recv(timeout=10.0, silence_timeout=2.0)

# 发送配置命令
session.send("interface GigabitEthernet0/0/0")
out = session.recv(timeout=10.0, silence_timeout=2.0)

# 退出
session.send("quit")
session.close()
```

---

## 配置文件

```python
@dataclass
class TelnetConfig:
    host: str                          # 目标地址
    port: int = 23                     # Telnet 端口
    username: str = ""                 # 用户名
    password: str = ""                 # 密码
    timeout: float = 10.0             # 整体超时（秒）
    silence_timeout: float = 5.0       # 动态静默超时（秒）
    login_timeout: float = 15.0        # 登录序列超时（秒）
    heartbeat_interval: float = 10.0   # 心跳间隔（秒）
    log_level_threshold: int = 30      # 日志阈值（WARN 及以上推送）
    # Prompt 检测
    username_prompt: str = "username:"
    password_prompt: str = "password:"
    login_done_patterns: tuple = (">", "#", "]")
```

---

## 开发记录

### 2026-03-28 — 需求起源与架构确认

**背景**：netmiko-ext 存在两个问题：
1. 细节没想清楚，导致 AI 自己写代码绕过，不调用 skill
2. 进程泄露问题，没实现预期效果

**核心诉求**：
- 做一个**薄**的底层读写通道，AI 真的愿意用它
- 先跑通，再扩展（project-habits 原则）

**架构确认**：
- 数据通道：命令原始输入/输出（含 ANSI 码/脏数据）
- 状态通道：心跳/异常/进度回调，level 过滤
- AI 主导：不自动分页/不解析/不吞异常

### 2026-03-28 — Phase 1 完成

**实现内容**：
- `TelnetSession` 类：connect / send / recv / close
- 登录状态机：自动处理已登录/需认证两种情况
- 动态静默超时：设备持续输出不中断，静默 N 秒才返回

**测试验证**（EVE-NG 华为 AR1000V）：
- `display version` → 510 chars ✅
- `system-view` → 进入系统视图 ✅
- `display interface brief` → 1029 chars ✅
- `quit` → 正常退出 ✅

### 2026-03-28 — Phase 2 完成

**实现内容**：
- 心跳线程 `_heartbeat_loop()`：每 10s 发 `\r\n`
- `is_busy` 防干扰：send 期间加锁，心跳检测到忙碌则跳过
- `_push_status()`：level 过滤推送
- `stop_event`：close 时立即中断 recv

**测试验证**：
- 心跳每 5s 触发：`[2s] [7s] [12s]` 收到 DEBUG 心跳 ✅
- 命令执行期间心跳跳过 ✅
- close 后 stop_event 设置 ✅

### 2026-03-28 — Phase 3 完成

**实现内容**：
- 进度回调：recv 内置计数器，每 5 秒 或 每 10KB 推送 INFO 信号
- 分页透传：`--- More ---` 原样返回，不处理
- timeout 保护：到期直接 return，不抛异常

**测试验证**（Mock 16KB 数据）：
- recv 返回 16020 bytes，耗时 4.4s ✅
- 进度回调 10677 bytes 时触发 ✅
- timeout=0.5 返回 0 bytes 不抛异常 ✅

---

## Phase 4 — 测试验证（✅ 完成）

### 已验证场景（Mock）

| 测试 | 结果 |
|------|------|
| 正常命令流程（connect → send → recv → close） | ✅ |
| 大数据进度回调（Mock ~16KB，验证5秒/10KB触发） | ✅ |
| is_busy 锁有效 | ✅ |
| 连接断开时 send 抛异常 | ✅ |
| stop_event 立即中断 recv | ✅ |
| 分页符 `--- More ---` 原样透传 | ✅ |
| 多命令连续执行（无串内容） | ✅ |
| 真实设备端口连通性 | ✅ |

### 真实设备测试（EVE-NG 华为 AR1000V）

`transport_telnet.py` 在真实设备上测试通过：
- `connect()` 成功（处理 VNC 自动登录 + telnet 认证流程）
- `display version` → 510 bytes，含 Huawei/VRP/testR1 ✅
- `display interface brief` → 1029 bytes ✅
- 心跳线程正常运行（每5秒 DEBUG "heartbeat sent"）✅

### session.py（SSH 版本）
session.py 已完整实现 Phase 1-3，与 transport_telnet.py 功能对标。需 SSH 服务器实机验证。

---

## 下一步

- [ ] SSH 版本（session.py）实机验证
- [ ] 连接池封装（ConnectionManager）
- [ ] 断连重连机制（可配置重试次数）
