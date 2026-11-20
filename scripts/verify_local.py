#!/usr/bin/env python3
"""本地端到端验证：不依赖 Docker，直接以子进程启动两个接收器和代理，
逐项验证需求行为。用法：python3 scripts/verify_local.py
"""

import json
import os
import socket
import subprocess
import sys
import tempfile
import time
import urllib.parse
import urllib.request

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
PROXY_PY = os.path.join(ROOT, "proxy", "app.py")
RECEIVER_PY = os.path.join(ROOT, "receiver", "receiver.py")

UDP_PORT = 19000
HTTP_PORT = 18080
BASE = f"http://127.0.0.1:{HTTP_PORT}"

_failures = []


def check(name, cond, detail=""):
    mark = "PASS" if cond else "FAIL"
    print(f"[{mark}] {name}" + (f"  -- {detail}" if detail and not cond else ""))
    if not cond:
        _failures.append(name)


def http_get(path):
    with urllib.request.urlopen(BASE + path, timeout=10) as r:
        return json.load(r)


def http_post(path, data):
    with urllib.request.urlopen(
        BASE + path, data=urllib.parse.urlencode(data).encode(), timeout=40
    ) as r:
        return r.status


def wait_http_up(timeout=20):
    t0 = time.time()
    while time.time() - t0 < timeout:
        try:
            http_get("/api/state")
            return True
        except Exception:
            time.sleep(0.3)
    return False


def udp_client():
    s = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    s.connect(("127.0.0.1", UDP_PORT))
    return s


def send_recv(sock, payload: bytes, timeout=5.0):
    sock.settimeout(timeout)
    sock.send(payload)
    return sock.recv(65535)


def log_entries(client=None, direction=None, text=None):
    msgs = http_get("/api/state")["messages"]
    out = []
    for m in msgs:
        if client and m["client"] != client:
            continue
        if direction and m["direction"] != direction:
            continue
        if text and text not in m["payload"] and text not in m["note"]:
            continue
        out.append(m)
    return out


def start_receiver(name, port, logdir):
    env = dict(os.environ, RECEIVER_NAME=name, LISTEN_PORT=str(port), REPLY_DELAY="0")
    log = open(os.path.join(logdir, f"receiver-{name}.log"), "w")
    return subprocess.Popen([sys.executable, RECEIVER_PY], env=env,
                            stdout=log, stderr=subprocess.STDOUT)


def start_proxy(db_path, logdir, tag, extra_env=None):
    env = dict(
        os.environ,
        UDP_LISTEN_PORT=str(UDP_PORT), HTTP_PORT=str(HTTP_PORT),
        RECEIVER_A_HOST="127.0.0.1", RECEIVER_A_PORT="19001",
        RECEIVER_B_HOST="127.0.0.1", RECEIVER_B_PORT="19002",
        SESSION_IDLE_TIMEOUT="5", DB_PATH=db_path,
    )
    if extra_env:
        env.update(extra_env)
    log = open(os.path.join(logdir, f"proxy-{tag}.log"), "w")
    return subprocess.Popen([sys.executable, PROXY_PY], env=env,
                            stdout=log, stderr=subprocess.STDOUT)


def stop(proc):
    try:
        proc.terminate()
        proc.wait(timeout=10)
    except Exception:
        try:
            proc.kill()
        except Exception:
            pass


def wait_idle(seconds=6):
    time.sleep(seconds)


def make_legacy_db(path):
    """构造“升级前”的数据库：旧表结构没有 owner_known，且既有日志会话号为 1。"""
    import sqlite3
    conn = sqlite3.connect(path)
    conn.execute("CREATE TABLE settings (key TEXT PRIMARY KEY, value TEXT NOT NULL)")
    conn.execute("INSERT INTO settings(key,value) VALUES('target','A')")
    conn.execute(
        """CREATE TABLE message_log (
               id INTEGER PRIMARY KEY AUTOINCREMENT,
               ts REAL NOT NULL,
               client TEXT NOT NULL DEFAULT '',
               session_id INTEGER NOT NULL DEFAULT 0,
               direction TEXT NOT NULL,
               receiver TEXT NOT NULL DEFAULT '',
               payload TEXT NOT NULL DEFAULT '',
               note TEXT NOT NULL DEFAULT '')"""
    )
    conn.execute(
        "INSERT INTO message_log(ts,client,session_id,direction,receiver,payload,note)"
        " VALUES(?,?,?,?,?,?,?)",
        (time.time(), "127.0.0.1:11111", 1, "c2r", "A", "legacy-msg", ""),
    )
    conn.commit()
    conn.close()


def main():
    tmp = tempfile.mkdtemp(prefix="proxy-verify-")
    db_path = os.path.join(tmp, "proxy.db")
    procs = [start_receiver("A", 19001, tmp), start_receiver("B", 19002, tmp)]
    proxy = start_proxy(db_path, tmp, "run1")
    procs.append(proxy)
    try:
        if not wait_http_up():
            check("代理启动", False, f"日志见 {tmp}")
            return 1
        print(f"--- 环境就绪（日志目录 {tmp}）---")

        # 1. 初始目标为 A，报文原样往返
        st = http_get("/api/state")
        check("初始目标为 A", st["target"] == "A")
        c1 = udp_client()
        client1 = f"127.0.0.1:{c1.getsockname()[1]}"
        m1 = b"m1-hello"
        check("报文原样回传", send_recv(c1, m1) == m1)
        time.sleep(0.2)
        e = log_entries(client1, "客户端→接收器", "m1-hello")
        check("m1 实际去向为接收器 A", e and e[0]["receiver"] == "A", str(e))

        # 2. 二进制原样透传
        blob = bytes(range(256))
        check("二进制报文原样透传", send_recv(c1, blob) == blob)

        # 3. 网页切换目标到 B
        http_post("/switch", {"target": "B"})
        check("切换后当前目标为 B", http_get("/api/state")["target"] == "B")

        # 4. 旧会话（空闲超时内）仍走原接收器 A
        m2 = b"m2-stick"
        check("旧会话报文仍有回包", send_recv(c1, m2) == m2)
        time.sleep(0.2)
        e = log_entries(client1, "客户端→接收器", "m2-stick")
        check("切换后旧会话继续走接收器 A", e and e[0]["receiver"] == "A", str(e))

        # 5. 空闲 5 秒过期后，同 IP:端口 重建会话走新接收器 B
        print("--- 等待 6 秒让会话空闲过期 ---")
        time.sleep(6)
        m3 = b"m3-newsession"
        check("新会话报文有回包", send_recv(c1, m3) == m3)
        time.sleep(0.2)
        e = log_entries(client1, "客户端→接收器", "m3-newsession")
        check("过期重建的新会话走接收器 B", e and e[0]["receiver"] == "B", str(e))

        # 6. 旧会话迟到的回包：同 IP:端口 重建会话也收不到
        c2 = udp_client()
        client2 = f"127.0.0.1:{c2.getsockname()[1]}"
        t0 = time.time()
        c2.send(b"DELAY:7:late1")          # 接收器 7 秒后才回包；会话 5 秒即过期
        time.sleep(6 - (time.time() - t0))  # 等到会话过期之后
        check("过期后新会话报文有回包", send_recv(c2, b"ping2", timeout=3) == b"ping2")
        # 旧回包在 t0+7 到达，等到 t0+9 确认没有迟到回包送进来
        got_late = False
        c2.settimeout(0.2)
        while time.time() - t0 < 9:
            try:
                if b"late1" in c2.recv(65535):
                    got_late = True
            except socket.timeout:
                pass
        check("旧会话迟到的回包未送达重建的会话", not got_late)
        time.sleep(0.3)
        e = log_entries(client2, "接收器→客户端", "late1")
        check("日志中无 late1 的回包下发记录", not e, str(e))

        # 7. 网页试传报文：首页可见真实 UDP 报文，并能按会话号查到该会话日志
        http_post("/test", {"payload": "webtest1", "wait": "5", "delay": "0",
                            "client_port": ""})
        time.sleep(0.2)
        lt = http_get("/api/state")["last_test"]
        check("网页试传成功且回包一致",
              lt and lt["ok"] and lt["reply"] == "webtest1", str(lt))
        check("网页试传显示实际去向为 B", lt and lt["receiver"] == "B", str(lt))
        check("网页试传显示会话号", lt and isinstance(lt["session_id"], int)
              and lt["session_id"] > 0, str(lt))
        test_sid = lt["session_id"]
        page = urllib.request.urlopen(
            BASE + f"/?session_id={test_sid}", timeout=10
        ).read().decode()
        check("按会话号查询返回该会话日志", "webtest1" in page, page[:200])

        # 7b. 同一会话号在会话过期后仍可查询；升级前日志不并入
        wait_idle(6)
        page = urllib.request.urlopen(
            BASE + f"/?session_id={test_sid}", timeout=10
        ).read().decode()
        check("会话关闭后按会话号仍可查询", "webtest1" in page)

        # 8. 重启：目标保留、会话清空，已发出的会话号不重复分配
        last_sid = max(m["session_id"] for m in http_get("/api/state")["messages"]
                       if m["session_id"])
        c3 = udp_client()
        c3.send(b"before-restart")
        c3.settimeout(3)
        c3.recv(65535)
        time.sleep(0.2)
        seen_sid = max(m["session_id"] for m in http_get("/api/state")["messages"]
                       if m["client"] == f"127.0.0.1:{c3.getsockname()[1]}")
        stop(proxy)
        proxy = start_proxy(db_path, tmp, "run2")
        procs.append(proxy)
        check("代理重启后恢复", wait_http_up())
        st = http_get("/api/state")
        check("重启后目标保留为 B", st["target"] == "B")
        check("重启后会话已清空", st["sessions"] == [])
        c3.send(b"after-restart")  # 旧会话若未清空仍在 5 秒空闲窗口内
        c3.settimeout(3)
        c3.recv(65535)
        time.sleep(0.2)
        e = log_entries(f"127.0.0.1:{c3.getsockname()[1]}", "事件", "会话建立")
        check("重启后同客户端重建了全新会话", len(e) >= 1, str(e))
        new_sid = log_entries(f"127.0.0.1:{c3.getsockname()[1]}", "客户端→接收器",
                              "after-restart")[0]["session_id"]
        check("重启后会话号不重复分配", new_sid > max(last_sid, seen_sid),
              f"new={new_sid} last={last_sid} seen={seen_sid}")

        # 9. 首包发出但代理立刻退出（日志尚未落库）：该会话号仍不得复用
        c4 = udp_client()
        c4.send(b"gap-first")
        time.sleep(0.05)  # 会话号已落库，但不等日志
        stop(proxy)
        proxy = start_proxy(db_path, tmp, "run3")
        procs.append(proxy)
        wait_http_up()
        c4.send(b"after-gap")
        c4.settimeout(3)
        c4.recv(65535)
        time.sleep(0.2)
        entries = log_entries(f"127.0.0.1:{c4.getsockname()[1]}", "客户端→接收器",
                              "after-gap")
        gap_sid = entries[0]["session_id"] if entries else 0
        check("退出前已发出编号的会话不被复用", gap_sid > new_sid,
              f"gap_sid={gap_sid} new={new_sid}")
        stop(proxy)

        # 10. 升级前旧库：旧日志保留原编号，但归属未知，不并入新会话查询
        legacy_db = os.path.join(tmp, "legacy.db")
        make_legacy_db(legacy_db)
        proxy = start_proxy(legacy_db, tmp, "legacy")
        procs.append(proxy)
        check("旧库升级后代理启动", wait_http_up())
        st = http_get("/api/state")
        legacy = [m for m in st["messages"] if m["payload"] == "legacy-msg"]
        check("升级前日志保留原会话号", legacy and legacy[0]["session_id"] == 1, str(legacy))
        check("升级前日志标记归属未知",
              legacy and not legacy[0]["owner_known"]
              and "归属未知" in legacy[0]["note"], str(legacy))
        page = urllib.request.urlopen(BASE + "/?session_id=1", timeout=10).read().decode()
        check("升级前日志不并入新会话查询", "legacy-msg" not in page)
        c5 = udp_client()
        check("升级后新会话报文正常", send_recv(c5, b"post-upgrade") == b"post-upgrade")
        time.sleep(0.2)
        e = log_entries(f"127.0.0.1:{c5.getsockname()[1]}", "客户端→接收器", "post-upgrade")
        check("升级后新会话号不复用旧号", e and e[0]["session_id"] > 1, str(e))

        # 11. 没有可用持久编号：丢弃新会话首包、首页显示原因；已有会话照常；恢复后可重试
        import sqlite3 as _sqlite3
        lock_conn = _sqlite3.connect(legacy_db, timeout=0.1)
        lock_conn.execute("BEGIN EXCLUSIVE")
        held = True
        try:
            alive_client = f"127.0.0.1:{c5.getsockname()[1]}"
            check("编号不可用时已有会话照常收发",
                  send_recv(c5, b"still-alive", timeout=3) == b"still-alive")
            c6 = udp_client()
            c6.settimeout(1.5)
            c6.send(b"should-drop")
            try:
                c6.recv(65535)
                check("编号不可用时新会话首包被丢弃", False, "竟收到回包")
            except socket.timeout:
                check("编号不可用时新会话首包被丢弃", True)
            time.sleep(0.2)
            check("编号不可用时日志不出现该首包转发",
                  not log_entries(f"127.0.0.1:{c6.getsockname()[1]}", "客户端→接收器"),
                  "")
            st = http_get("/api/state")
            check("首页状态显示接入失败原因",
                  st["failure"] and "会话号分配失败" in st["failure"]["error"], str(st["failure"]))
            page = urllib.request.urlopen(BASE + "/", timeout=10).read().decode()
            check("首页显示接入失败原因", "新会话接入失败" in page and "会话号分配失败" in page)
            # 已有会话不因编号不可用而中断：内存中的会话仍在，且仍可收发。
            st = http_get("/api/state")
            check("编号不可用时已有会话仍保持活动",
                  any(s["client"] == alive_client for s in st["sessions"]), str(st["sessions"]))
        finally:
            if held:
                lock_conn.rollback()
            lock_conn.close()

        # 编号恢复可用后重新试传即可成功
        http_post("/test", {"payload": "retry-ok", "wait": "5", "delay": "0",
                            "client_port": ""})
        time.sleep(0.2)
        lt = http_get("/api/state")["last_test"]
        check("编号恢复后可重新试传成功", lt and lt["ok"] and lt["reply"] == "retry-ok",
              str(lt))
        check("恢复后清除失败提示", http_get("/api/state")["failure"] is None)
        stop(proxy)

        # 12. 切换保存失败时保留原目标（进程内模拟数据库故障）
        sys.path.insert(0, os.path.join(ROOT, "proxy"))
        os.environ["DB_PATH"] = os.path.join(tmp, "other.db")
        import importlib
        import app as proxy_app
        importlib.reload(proxy_app)
        s = proxy_app.Store(os.path.join(tmp, "t.db"))
        s.set_target("B")
        s._conn.close()  # 模拟存储故障
        failed = False
        try:
            s.set_target("A")
        except Exception:
            failed = True
        check("保存失败时切换报错且保留原目标", failed and s.get_target() == "B")
        sid_failed = False
        try:
            s.allocate_session_id()
        except Exception:
            sid_failed = True
        check("存储故障时不给出任何会话号", sid_failed)

        # 13. 日志被清理 / 会话历史行被裁剪后，已发出的编号仍不复用
        s2 = proxy_app.Store(os.path.join(tmp, "trim.db"))
        s2._conn.execute("DELETE FROM message_log")
        s2._conn.commit()
        high = s2.allocate_session_id()
        s2._conn.execute("DELETE FROM sessions")
        s2._conn.execute("DELETE FROM message_log")
        s2._conn.execute("DELETE FROM sqlite_sequence")
        s2._conn.commit()
        s2._conn.close()  # 模拟进程退出
        s3 = proxy_app.Store(os.path.join(tmp, "trim.db"))
        check("日志与历史被清理后编号仍不复用",
              s3.allocate_session_id() > high, f"high={high}")
        s3._conn.close()

    finally:
        for p in procs:
            try:
                p.terminate()
            except Exception:
                pass
        for p in procs:
            try:
                p.wait(timeout=5)
            except Exception:
                p.kill()

    print("---")
    if _failures:
        print(f"共 {len(_failures)} 项失败: {_failures}")
        return 1
    print("全部验证通过")
    return 0


if __name__ == "__main__":
    sys.exit(main())
