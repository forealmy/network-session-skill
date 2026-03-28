"""test_demo.py — 模拟 AI 调用 NetworkSessionSkill 的完整流程。

用法：
    python test_demo.py [--host HOST] [--port PORT] [--user USER] [--pwd PWD]

示例（连接本机 WSL SSH）：
    python test_demo.py --host 127.0.0.1 --port 2222 --user ubuntu --pwd secret

依赖：
    pip install paramiko
"""

import argparse
import sys
import time

sys.path.insert(0, __file__)

from network_session_skill import (
    NetworkSessionSkill,
    SessionConfig,
    clean_ansi,
    truncate_output,
)


def parse_args():
    parser = argparse.ArgumentParser(description="NetworkSessionSkill Phase 1 测试")
    parser.add_argument("--host", default="127.0.0.1", help="目标主机 IP")
    parser.add_argument("--port", type=int, default=22, help="SSH 端口")
    parser.add_argument("--user", default="test", help="用户名")
    parser.add_argument("--pwd", default="", help="密码（可不填测试密钥）")
    return parser.parse_args()


def run_demo(host: str, port: int, user: str, pwd: str):
    """模拟 AI 完整调用流程。"""
    config = SessionConfig(
        hostname=host,
        username=user,
        password=pwd or None,
        port=port,
        timeout=15.0,
        silence_timeout=3.0,
        look_for_keys=True,
        allow_agent=False,
    )

    skill = NetworkSessionSkill(config)

    print(f"\n{'='*60}")
    print(f"  NetworkSessionSkill Phase 1 Demo")
    print(f"  Target: {host}:{port}  User: {user}")
    print(f"{'='*60}\n")

    # ── 1. connect ──────────────────────────────────────────────
    print("[1] connect() ...")
    result = skill.connect()
    print(f"    → {result}")
    if not result.get("ok"):
        print(f"[!] 连接失败，reason={result.get('reason')}，退出")
        return

    # ── 2. 状态检查 ─────────────────────────────────────────────
    print(f"[2] is_connected() → {skill.is_connected()}")

    # ── 3. 发送短命令 ───────────────────────────────────────────
    # 不同设备用不同命令示例，可按需修改
    commands = [
        "display version",
        "system-view",
        # 华三/华为风格
    ]

    for cmd in commands:
        print(f"\n[+] send_command({cmd!r})")
        try:
            skill.send_command(cmd)
        except Exception as e:
            print(f"    [!] 发送异常: {e}")
            continue

        print(f"    → read_output() ...")
        raw = skill.read_output(timeout=15.0, silence_timeout=3.0)
        clean = clean_ansi(raw)
        print(f"    ← (raw {len(raw)} chars / clean {len(clean)} chars)")
        print(truncate_output(clean, max_chars=500))

        time.sleep(0.5)

    # ── 4. 长命令测试（大量输出） ───────────────────────────────
    print(f"\n[4] 长命令测试: display interface brief ...")
    skill.send_command("display interface brief")
    raw = skill.read_output(timeout=20.0, silence_timeout=5.0)
    clean = clean_ansi(raw)
    print(f"    ← (raw {len(raw)} chars / clean {len(clean)} chars)")
    print(truncate_output(clean, max_chars=800))

    # ── 5. 状态队列轮询 ────────────────────────────────────────
    print(f"\n[5] get_status() (非阻塞) → {skill.get_status(block=False)}")

    # ── 6. 关闭连接 ─────────────────────────────────────────────
    print(f"\n[6] close() ...")
    skill.close()
    print(f"    is_connected() → {skill.is_connected()}")

    print(f"\n{'='*60}")
    print(f"  Demo 结束")
    print(f"{'='*60}\n")


def main():
    args = parse_args()
    run_demo(args.host, args.port, args.user, args.pwd)


if __name__ == "__main__":
    main()
