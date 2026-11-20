#!/usr/bin/env python3
"""遥测 UDP 代理 + 操作网页。

功能要点：
- 按客户端 IP:端口建立会话，空闲超时（默认 5 秒）后过期；
- 建会话时把该会话固定到当前目标接收器（A/B），会话期间不随切换改变；
- 每个会话使用一条独立的、已 connect 的上游 UDP 套接字（独立本地端口），
  因此回包天然只能属于一个会话：只把该会话对应接收器的回包送回该客户端；
- 会话过期即关闭其上游端口，且端口进入冷却期不再分配，
  所以旧会话迟到的回包不可能落到同 IP:端口重建的新会话里；
- 报文与回包原样透传，不做任何修改；
- 当前目标保存在 SQLite，重启后保留；会话全在内存，重启即清空；
- 会话号持久化在 SQLite：分配会话号时先落库再生效，重启或日志被清理后
  已发出（并在首页显示过）的正整数会话号绝不再分配；分配失败则丢弃新会话
  首包并在首页显示原因，已有会话不受影响，编号恢复后可重新试传；
- 升级前的旧日志保留原会话号，但标记为“归属未知”，不会并入新会话的查询；
- 切换目标时先落库再生效，保存失败则保留原目标；
- Flask 网页可切换目标、发送试传报文、按会话号查询日志、查看会话与报文日志。
"""

import asyncio
import os
import socket
import sqlite3
import threading
import time

from flask import Flask, flash, jsonify, redirect, render_template, request, url_for

# ---------------- 配置 ----------------
UDP_LISTEN_HOST = os.environ.get("UDP_LISTEN_HOST", "0.0.0.0")
UDP_LISTEN_PORT = int(os.environ.get("UDP_LISTEN_PORT", "9000"))
HTTP_HOST = os.environ.get("HTTP_HOST", "0.0.0.0")
HTTP_PORT = int(os.environ.get("HTTP_PORT", "8080"))
DB_PATH = os.environ.get(
    "DB_PATH", os.path.join(os.path.dirname(os.path.abspath(__file__)), "proxy.db")
)
SESSION_IDLE_TIMEOUT = float(os.environ.get("SESSION_IDLE_TIMEOUT", "5"))
UPSTREAM_PORT_MIN = int(os.environ.get("UPSTREAM_PORT_MIN", "20000"))
UPSTREAM_PORT_MAX = int(os.environ.get("UPSTREAM_PORT_MAX", "29999"))
# 上游端口关闭后的冷却时间：冷却期内不再分配该端口，
# 保证旧会话迟到的回包不会被复用同端口的新会话收到。应大于接收器最大回包延迟。
UPSTREAM_PORT_COOLDOWN = float(os.environ.get("UPSTREAM_PORT_COOLDOWN", "30"))
LOG_KEEP = int(os.environ.get("LOG_KEEP", "1000"))
# sessions 表只用于记录“编号已分配”的水位，运行期不依赖历史行；
# 高水位另存在 settings.session_id_seq，因此历史行可清理，编号仍不会复用。
SESSION_RECORD_KEEP = int(os.environ.get("SESSION_RECORD_KEEP", "1000"))

RECEIVERS = {
    "A": (
        os.environ.get("RECEIVER_A_HOST", "127.0.0.1"),
        int(os.environ.get("RECEIVER_A_PORT", "9001")),
    ),
    "B": (
        os.environ.get("RECEIVER_B_HOST", "127.0.0.1"),
        int(os.environ.get("RECEIVER_B_PORT", "9002")),
    ),
}
DEFAULT_TARGET = os.environ.get("DEFAULT_TARGET", "A")


def fmt_addr(addr):
    return f"{addr[0]}:{addr[1]}"


def preview(data: bytes) -> str:
    """报文内容展示：可打印文本原样显示，否则用 hex。"""
    try:
        text = data.decode("utf-8")
        if all(ch.isprintable() or ch in "\r\n\t" for ch in text):
            return text if len(text) <= 200 else text[:200] + "…"
    except UnicodeDecodeError:
        pass
    hexed = data.hex()
    return "hex:" + (hexed if len(hexed) <= 200 else hexed[:200] + "…")


def fmt_ts(ts: float) -> str:
    return time.strftime("%H:%M:%S", time.localtime(ts)) + f".{int((ts % 1) * 1000):03d}"


# ---------------- SQLite：目标持久化 + 会话号持久化 + 报文日志 ----------------
SCHEMA_VERSION = 2


class Store:
    """线程安全的 SQLite 存取。目标(target)、会话号均落库，重启后保留。

    会话号：sessions 表记录“已分配过的会话号”（sqlite_sequence 记最大已用号、
    现存行记已分配号、allocate_session_id 在同一事务里把号顺延落库）。
    因此即使代理退出前还没记下首条日志、或日志后来被清理，
    只要号曾发出并在首页显示过，升级/重启后也不会再分配给别的会话。
    """

    def __init__(self, path):
        directory = os.path.dirname(os.path.abspath(path))
        os.makedirs(directory, exist_ok=True)
        self._lock = threading.Lock()
        self._conn = sqlite3.connect(path, check_same_thread=False)
        self._conn.execute("PRAGMA journal_mode=WAL")
        # 分配会话号写不进去时尽快失败，避免长时间阻塞 UDP 事件循环。
        self._conn.execute("PRAGMA busy_timeout=300")
        self._conn.execute(
            "CREATE TABLE IF NOT EXISTS settings (key TEXT PRIMARY KEY, value TEXT NOT NULL)"
        )
        self._conn.executescript(
            """CREATE TABLE IF NOT EXISTS sessions (
                   session_id INTEGER PRIMARY KEY AUTOINCREMENT,
                   created REAL NOT NULL,
                   client TEXT NOT NULL DEFAULT '',
                   receiver TEXT NOT NULL DEFAULT '',
                   state TEXT NOT NULL DEFAULT 'open');
               CREATE TABLE IF NOT EXISTS message_log (
                   id INTEGER PRIMARY KEY AUTOINCREMENT,
                   ts REAL NOT NULL,
                   client TEXT NOT NULL DEFAULT '',
                   session_id INTEGER NOT NULL DEFAULT 0,
                   direction TEXT NOT NULL,
                   receiver TEXT NOT NULL DEFAULT '',
                   payload TEXT NOT NULL DEFAULT '',
                   note TEXT NOT NULL DEFAULT '',
                   owner_known INTEGER NOT NULL DEFAULT 1)"""
        )
        # 升级前的旧日志表没有 owner_known：补列并把既有行标为“归属未知”。
        cols = {r[1] for r in self._conn.execute("PRAGMA table_info(message_log)")}
        if "owner_known" not in cols:
            self._conn.execute(
                "ALTER TABLE message_log ADD COLUMN owner_known INTEGER NOT NULL DEFAULT 1"
            )
            self._conn.execute(
                "UPDATE message_log SET owner_known=0 WHERE direction NOT IN ('note','system')"
            )
        self._conn.commit()
        row = self._conn.execute("SELECT value FROM settings WHERE key='target'").fetchone()
        if row and row[0] in RECEIVERS:
            self._target = row[0]
        else:
            self._target = DEFAULT_TARGET if DEFAULT_TARGET in RECEIVERS else sorted(RECEIVERS)[0]
            self._conn.execute(
                "INSERT OR REPLACE INTO settings(key,value) VALUES('target',?)", (self._target,)
            )
            self._conn.commit()
        self._inserts = 0
        self._sid_high = self._load_session_high_water()

    def _load_session_high_water(self):
        """恢复已发出的最大会话号：settings 高水位、sessions 历史行、
        sqlite_sequence、以及升级前归属未知的旧日志编号，取最大者。"""
        high = 0
        row = self._conn.execute(
            "SELECT value FROM settings WHERE key='session_id_seq'"
        ).fetchone()
        if row:
            try:
                high = max(high, int(row[0]))
            except ValueError:
                pass
        for sql in (
            "SELECT MAX(session_id) FROM sessions",
            "SELECT seq FROM sqlite_sequence WHERE name='sessions'",
            "SELECT MAX(session_id) FROM message_log WHERE owner_known=0",
        ):
            try:
                row = self._conn.execute(sql).fetchone()
            except sqlite3.Error:
                row = None
            if row and row[0] is not None:
                high = max(high, int(row[0]))
        self._conn.execute(
            "INSERT OR REPLACE INTO settings(key,value) VALUES('session_id_seq',?)", (str(high),)
        )
        self._conn.commit()
        return high

    def get_target(self):
        with self._lock:
            return self._target

    def _rollback_quietly(self):
        """失败后清掉可能残留的隐式事务，避免后续 BEGIN 报“事务内开事务”。"""
        try:
            if self._conn.in_transaction:
                self._conn.rollback()
        except sqlite3.Error:
            pass

    def set_target(self, target):
        """先持久化，成功后才切换内存中的当前目标；失败则抛异常并保留原目标。"""
        if target not in RECEIVERS:
            raise ValueError(f"未知接收器: {target!r}")
        with self._lock:
            try:
                self._conn.execute(
                    "INSERT OR REPLACE INTO settings(key,value) VALUES('target',?)", (target,)
                )
                self._conn.commit()
            except sqlite3.Error:
                self._rollback_quietly()
                raise
            self._target = target

    # ---- 会话号：持久分配 ----
    def allocate_session_id(self, client="", receiver=""):
        """在一个写事务里顺延并落库一个正整数会话号，提交成功才算分配成功。

        事务里同时推进 settings.session_id_seq 高水位，因此即使随后立刻退出、
        日志未落库、历史行后来被清理，这个号也不会再被分配。
        失败（如库不可写）抛 sqlite3.Error，调用方不得使用任何编号。
        """
        with self._lock:
            try:
                self._conn.execute("BEGIN IMMEDIATE")
                # 高水位 = 内存/库内已有最大号（_load_session_high_water 已合并历史来源）。
                row = self._conn.execute(
                    "SELECT value FROM settings WHERE key='session_id_seq'"
                ).fetchone()
                used = self._sid_high
                if row:
                    try:
                        used = max(used, int(row[0]))
                    except ValueError:
                        pass
                sid = used + 1
                self._conn.execute(
                    "INSERT INTO sessions(session_id,created,client,receiver,state)"
                    " VALUES(?,?,?,?,'opening')",
                    (sid, time.time(), client, receiver),
                )
                self._conn.execute(
                    "INSERT OR REPLACE INTO settings(key,value)"
                    " VALUES('session_id_seq',?)", (str(sid),)
                )
                self._trim_session_records()
                self._conn.commit()
                self._sid_high = sid
                return sid
            except Exception:
                self._rollback_quietly()
                raise

    def _trim_session_records(self):
        """调用方需持有事务：只保留最近 SESSION_RECORD_KEEP 条会话行。
        编号高水位在 settings，删历史行不影响“编号不复用”。"""
        if SESSION_RECORD_KEEP <= 0:
            return
        self._conn.execute(
            "DELETE FROM sessions WHERE session_id < "
            "(SELECT COALESCE(MIN(session_id),0) FROM "
            "(SELECT session_id FROM sessions ORDER BY session_id DESC LIMIT ?))",
            (SESSION_RECORD_KEEP,),
        )

    def finish_session(self, session_id, receiver=""):
        """会话建立成功：记录它最终固定的接收器。失败不影响转发。"""
        try:
            with self._lock:
                self._conn.execute(
                    "UPDATE sessions SET receiver=?,state='open' WHERE session_id=?",
                    (receiver, session_id),
                )
                self._conn.commit()
        except sqlite3.Error:
            with self._lock:
                self._rollback_quietly()

    # ---- 日志 ----
    def log(self, direction, client="", session_id=0, receiver="", payload="", note=""):
        # owner_known：session_id>0 的会话报文、以及本进程写的事件/丢弃记录归当前归属；
        # session_id 为空的一般事件（note）不属于任何会话，查询时永不并入。
        try:
            with self._lock:
                self._conn.execute(
                    "INSERT INTO message_log"
                    "(ts,client,session_id,direction,receiver,payload,note,owner_known)"
                    " VALUES(?,?,?,?,?,?,?,1)",
                    (time.time(), client, session_id, direction, receiver, payload, note),
                )
                self._conn.commit()
                self._inserts += 1
                if self._inserts % 200 == 0:
                    self._conn.execute(
                        "DELETE FROM message_log WHERE id < "
                        "(SELECT COALESCE(MIN(id),0) FROM "
                        "(SELECT id FROM message_log ORDER BY id DESC LIMIT ?))",
                        (LOG_KEEP,),
                    )
                    self._conn.commit()
        except sqlite3.Error:
            with self._lock:
                self._rollback_quietly()  # 日志失败绝不影响转发

    def recent_messages(self, limit=100):
        with self._lock:
            rows = self._conn.execute(
                "SELECT id,ts,client,session_id,direction,receiver,payload,note,owner_known "
                "FROM message_log ORDER BY id DESC LIMIT ?",
                (limit,),
            ).fetchall()
        cols = ("id", "ts", "client", "session_id", "direction", "receiver", "payload",
                "note", "owner_known")
        return [dict(zip(cols, r)) for r in rows]

    def messages_for_session(self, session_id, limit=500):
        """按会话号查询该会话仍留存的日志；升级前归属未知的旧日志不并入。"""
        with self._lock:
            rows = self._conn.execute(
                "SELECT id,ts,client,session_id,direction,receiver,payload,note,owner_known "
                "FROM message_log WHERE session_id=? AND owner_known=1 ORDER BY id ASC LIMIT ?",
                (session_id, limit),
            ).fetchall()
        cols = ("id", "ts", "client", "session_id", "direction", "receiver", "payload",
                "note", "owner_known")
        return [dict(zip(cols, r)) for r in rows]

    def latest_receiver_for_client(self, client):
        with self._lock:
            row = self._conn.execute(
                "SELECT receiver FROM message_log WHERE client=? AND direction='c2r' "
                "ORDER BY id DESC LIMIT 1",
                (client,),
            ).fetchone()
        return row[0] if row else None


# ---------------- 上游端口分配（带冷却期） ----------------
class PortAllocator:
    """显式管理上游本地端口：关闭后冷却期内不再分配，
    确保旧会话迟到的回包不会被复用同端口的新会话收到。"""

    def __init__(self, low, high, cooldown):
        self.low, self.high, self.cooldown = low, high, cooldown
        self._next = low
        self._in_use = set()
        self._closed = {}  # port -> 关闭时刻(monotonic)
        self._lock = threading.Lock()

    def allocate(self):
        with self._lock:
            now = time.monotonic()
            for _ in range(self.high - self.low + 1):
                port = self._next
                self._next += 1
                if self._next > self.high:
                    self._next = self.low
                if port in self._in_use:
                    continue
                closed_at = self._closed.get(port)
                if closed_at is not None and now - closed_at < self.cooldown:
                    continue
                self._in_use.add(port)
                self._closed.pop(port, None)
                return port
        raise RuntimeError("上游 UDP 端口耗尽")

    def release(self, port):
        with self._lock:
            self._in_use.discard(port)
            self._closed[port] = time.monotonic()

    def discard(self, port):
        """分配后绑定失败：不进入冷却，直接可用。"""
        with self._lock:
            self._in_use.discard(port)


# ---------------- 会话与转发 ----------------
class Session:
    __slots__ = (
        "id", "client_addr", "receiver_name", "receiver_addr",
        "upstream_port", "transport", "state", "closed",
        "created", "last_activity", "pending",
    )

    def __init__(self, sid, client_addr):
        self.id = sid
        self.client_addr = client_addr
        self.receiver_name = ""
        self.receiver_addr = None
        self.upstream_port = None
        self.transport = None
        self.state = "opening"  # opening -> open -> closed
        self.closed = False
        self.created = time.monotonic()
        self.last_activity = self.created
        self.pending = []


class ClientProtocol(asyncio.DatagramProtocol):
    """面向遥测终端的 UDP 端。"""

    def __init__(self, state):
        self.state = state

    def datagram_received(self, data, addr):
        self.state.on_client_datagram(data, addr)

    def error_received(self, exc):
        pass


class UpstreamProtocol(asyncio.DatagramProtocol):
    """每个会话一条、已 connect 到其接收器的上游 UDP 端。
    只有该会话对应接收器的回包会到达这里。"""

    def __init__(self, state):
        self.state = state
        self.session = None

    def datagram_received(self, data, addr):
        sess = self.session
        if sess is not None:
            self.state.on_upstream_datagram(sess, data)

    def error_received(self, exc):
        pass  # 如对端 ICMP 不可达，忽略


class ProxyState:
    def __init__(self, store):
        self.store = store
        self.loop = None
        self.client_transport = None
        self.sessions = {}  # client_addr -> Session（仅事件循环线程修改）
        self.lock = threading.RLock()
        # 最近一次“新会话首包被丢弃”的原因（首页显示）；None 表示编号可用。
        self.last_failure = None
        self.ports = PortAllocator(UPSTREAM_PORT_MIN, UPSTREAM_PORT_MAX, UPSTREAM_PORT_COOLDOWN)

    async def start(self):
        transport, _ = await self.loop.create_datagram_endpoint(
            lambda: ClientProtocol(self),
            local_addr=(UDP_LISTEN_HOST, UDP_LISTEN_PORT),
        )
        self.client_transport = transport
        self.loop.create_task(self._sweeper())
        print(f"[proxy] 客户端 UDP 监听 {UDP_LISTEN_HOST}:{UDP_LISTEN_PORT}", flush=True)
        print(f"[proxy] 空闲会话超时 {SESSION_IDLE_TIMEOUT}s，当前目标 {self.store.get_target()}",
              flush=True)

    # ---- 客户端方向 ----
    def on_client_datagram(self, data, addr):
        now = time.monotonic()
        with self.lock:
            sess = self.sessions.get(addr)
            if sess is not None and sess.closed:
                sess = None
            if (sess is not None and sess.state == "open"
                    and now - sess.last_activity > SESSION_IDLE_TIMEOUT):
                self._close_session(sess, "idle-timeout")
                sess = None
            if sess is None:
                # 建会话：先持久分配会话号；失败则丢弃首包，已有会话不受影响。
                target = self.store.get_target()
                client = fmt_addr(addr)
                try:
                    sid = self.store.allocate_session_id(client=client, receiver=target)
                except sqlite3.Error as exc:
                    reason = f"会话号分配失败：{exc}"
                    self.store.log("event", client=client, receiver=target,
                                   note=f"新会话首包已丢弃，{reason}")
                    self.last_failure = {
                        "time": fmt_ts(time.time()),
                        "client": client,
                        "target": target,
                        "error": reason,
                    }
                    print(f"[proxy] {client} 新会话首包已丢弃，{reason}", flush=True)
                    return
                sess = Session(sid, addr)
                self.last_failure = None
                self.sessions[addr] = sess
                sess.pending.append(data)
                self.loop.create_task(self._open_session(sess, target))
                return
            sess.last_activity = now
            if sess.state == "opening":
                sess.pending.append(data)
                return
        self._forward(sess, data)

    async def _open_session(self, sess, target):
        host, port = RECEIVERS[target]
        client = fmt_addr(sess.client_addr)
        try:
            transport = None
            upstream_port = None
            last_err = None
            for _ in range(8):
                upstream_port = self.ports.allocate()
                try:
                    transport, proto = await self.loop.create_datagram_endpoint(
                        lambda: UpstreamProtocol(self),
                        local_addr=("0.0.0.0", upstream_port),
                        remote_addr=(host, port),  # connect：只收该接收器的回包
                    )
                    break
                except OSError as exc:
                    last_err = exc
                    self.ports.discard(upstream_port)
            if transport is None:
                raise last_err or RuntimeError("无可用上游端口")
            with self.lock:
                if sess.closed:
                    transport.close()
                    self.ports.release(upstream_port)
                    return
                sess.receiver_name = target
                sess.receiver_addr = (host, port)
                sess.upstream_port = upstream_port
                sess.transport = transport
                sess.state = "open"
                proto.session = sess
                pending, sess.pending = sess.pending, []
            self.store.finish_session(sess.id, target)
            self.store.log("event", client=client, session_id=sess.id, receiver=target,
                           note=f"会话建立，固定到接收器 {target}（上游端口 {upstream_port}）")
            for data in pending:
                self._forward(sess, data)
        except Exception as exc:
            self.store.log("event", client=client, session_id=sess.id,
                           note=f"会话建立失败: {exc}")
            self.close_session(sess, f"open-failed: {exc}")

    def _forward(self, sess, data):
        with self.lock:
            if sess.closed or sess.transport is None:
                return False
            sess.last_activity = time.monotonic()
        try:
            sess.transport.sendto(data)  # 已 connect，原样发往该会话的接收器
        except Exception as exc:
            self.store.log("event", client=fmt_addr(sess.client_addr), session_id=sess.id,
                           note=f"转发失败: {exc}")
            return True
        self.store.log("c2r", client=fmt_addr(sess.client_addr), session_id=sess.id,
                       receiver=sess.receiver_name, payload=preview(data))
        return True

    # ---- 接收器方向 ----
    def on_upstream_datagram(self, sess, data):
        now = time.monotonic()
        with self.lock:
            if sess.closed or self.sessions.get(sess.client_addr) is not sess:
                self.store.log("drop", client=fmt_addr(sess.client_addr), session_id=sess.id,
                               receiver=sess.receiver_name, payload=preview(data),
                               note="旧会话迟到的回包，已丢弃")
                return
            if now - sess.last_activity > SESSION_IDLE_TIMEOUT:
                self._close_session(sess, "idle-timeout")
                self.store.log("drop", client=fmt_addr(sess.client_addr), session_id=sess.id,
                               receiver=sess.receiver_name, payload=preview(data),
                               note="回包到达时会话已过期，已丢弃")
                return
            sess.last_activity = now
        self.client_transport.sendto(data, sess.client_addr)  # 原样送回该客户端
        self.store.log("r2c", client=fmt_addr(sess.client_addr), session_id=sess.id,
                       receiver=sess.receiver_name, payload=preview(data))

    # ---- 会话生命周期 ----
    def _close_session(self, sess, reason):
        """调用方需持有 self.lock。"""
        if sess.closed:
            return
        sess.closed = True
        sess.state = "closed"
        if self.sessions.get(sess.client_addr) is sess:
            del self.sessions[sess.client_addr]
        transport, sess.transport = sess.transport, None
        port, sess.upstream_port = sess.upstream_port, None
        if transport is not None:
            transport.close()  # 迟到的回包到此端口将被系统丢弃
        if port is not None:
            self.ports.release(port)  # 进入冷却期，冷却内不再分配
        self.store.log("event", client=fmt_addr(sess.client_addr), session_id=sess.id,
                       receiver=sess.receiver_name, note=f"会话关闭（{reason}）")

    def close_session(self, sess, reason):
        with self.lock:
            self._close_session(sess, reason)

    async def _sweeper(self):
        while True:
            await asyncio.sleep(0.25)
            now = time.monotonic()
            with self.lock:
                expired = [s for s in self.sessions.values()
                           if not s.closed and now - s.last_activity > SESSION_IDLE_TIMEOUT]
                for sess in expired:
                    self._close_session(sess, "idle-timeout")

    def snapshot_sessions(self):
        now = time.monotonic()
        with self.lock:
            return [
                {
                    "id": s.id,
                    "client": fmt_addr(s.client_addr),
                    "receiver": s.receiver_name or "?",
                    "upstream_port": s.upstream_port,
                    "state": s.state,
                    "idle": round(now - s.last_activity, 1),
                    "age": round(now - s.created, 1),
                }
                for s in sorted(self.sessions.values(), key=lambda x: x.id)
            ]


# ---------------- Flask 网页 ----------------
store = Store(DB_PATH)
state = ProxyState(store)
app = Flask(__name__)
app.secret_key = os.urandom(16)

_last_test = {}
_last_test_lock = threading.Lock()

DIRECTION_LABELS = {
    "c2r": "客户端→接收器",
    "r2c": "接收器→客户端",
    "event": "事件",
    "drop": "丢弃",
}


def _format_message(m):
    m = dict(m)
    m["ts"] = fmt_ts(m["ts"])
    m["owner_known"] = bool(m.get("owner_known", 0))
    label = DIRECTION_LABELS.get(m["direction"], m["direction"])
    m["direction"] = label
    if m["direction"] in ("事件", "丢弃") and not m["session_id"]:
        m["note"] = (m["note"] + " " if m["note"] else "") + "[不属于任何会话]"
    elif not m["owner_known"]:
        m["note"] = (m["note"] + " " if m["note"] else "") + "[升级前日志·归属未知]"
    return m


@app.get("/")
def index():
    with _last_test_lock:
        lt = dict(_last_test) if _last_test else None
    query_s = request.args.get("session_id", "").strip()
    query = None
    if query_s:
        try:
            query = {"session_id": int(query_s), "messages": [], "error": ""}
            if query["session_id"] > 0:
                query["messages"] = [
                    _format_message(m)
                    for m in store.messages_for_session(query["session_id"])
                ]
            else:
                query["error"] = "会话号必须是正整数"
        except ValueError:
            query = {"session_id": query_s, "messages": [], "error": "会话号必须是正整数"}
    return render_template(
        "index.html",
        target=store.get_target(),
        receivers={k: f"{h}:{p}" for k, (h, p) in RECEIVERS.items()},
        idle_timeout=SESSION_IDLE_TIMEOUT,
        udp_listen_port=UDP_LISTEN_PORT,
        last_test=lt,
        failure=state.last_failure,
        query=query,
    )


@app.get("/api/state")
def api_state():
    with _last_test_lock:
        lt = dict(_last_test) if _last_test else None
    return jsonify({
        "target": store.get_target(),
        "receivers": {k: f"{h}:{p}" for k, (h, p) in RECEIVERS.items()},
        "idle_timeout": SESSION_IDLE_TIMEOUT,
        "sessions": state.snapshot_sessions(),
        "messages": [_format_message(m) for m in store.recent_messages(100)],
        "last_test": lt,
        "failure": state.last_failure,
    })


@app.post("/switch")
def switch():
    target = request.form.get("target", "")
    try:
        store.set_target(target)
        store.log("event", note=f"网页切换目标为接收器 {target}")
        flash(f"已切换到接收器 {target}。新会话走 {target}，旧会话继续走原接收器直至过期。", "ok")
    except Exception as exc:
        flash(f"切换保存失败，保留原目标 {store.get_target()}。原因：{exc}", "error")
    return redirect(url_for("index"))


@app.post("/test")
def test():
    global _last_test
    result = run_test(
        payload=request.form.get("payload", "PING"),
        delay_s=request.form.get("delay", "").strip(),
        client_port_s=request.form.get("client_port", "").strip(),
        wait_s=request.form.get("wait", "10").strip(),
    )
    with _last_test_lock:
        _last_test = result
    return redirect(url_for("index"))


def run_test(payload, delay_s, client_port_s, wait_s):
    """从网页后端经代理发一条试传报文并等待回包。"""
    try:
        wait = min(max(float(wait_s), 0.5), 60.0)
    except ValueError:
        wait = 10.0
    wire = payload
    try:
        delay = float(delay_s)
        if delay > 0:
            wire = f"DELAY:{delay}:{payload}"  # 接收器识别的延迟回包指令
    except ValueError:
        pass
    data = wire.encode()
    result = {"time": fmt_ts(time.time()), "payload": wire, "ok": False,
              "reply": "", "error": "", "rtt": None, "client": "", "receiver": None,
              "session_id": None}
    sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    try:
        sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        if client_port_s:
            sock.bind(("0.0.0.0", int(client_port_s)))
        sock.settimeout(wait)
        sock.connect(("127.0.0.1", UDP_LISTEN_PORT))
        result["client"] = fmt_addr(sock.getsockname())
        t0 = time.monotonic()
        sock.send(data)
        try:
            reply = sock.recv(65535)
            result["ok"] = True
            result["rtt"] = round(time.monotonic() - t0, 3)
            result["reply"] = preview(reply)
        except socket.timeout:
            result["error"] = f"等待回包超时（{wait}s）"
    except Exception as exc:
        result["error"] = f"发送失败：{exc}"
    finally:
        sock.close()
    time.sleep(0.05)  # 等代理把日志落库
    if result["client"]:
        result["receiver"] = store.latest_receiver_for_client(result["client"])
        # 这次试传属于哪个会话：取该客户端最新一条“客户端→接收器”日志的会话号。
        for m in store.recent_messages(100):
            if m["client"] == result["client"] and m["direction"] == "c2r":
                result["session_id"] = m["session_id"]
                break
        if not result["ok"] and state.last_failure \
                and state.last_failure.get("client") == result["client"]:
            result["error"] = f"{state.last_failure['error']}（首包已丢弃）"
    return result


# ---------------- 启动：asyncio 线程 + Flask 主线程 ----------------
def _run_loop():
    loop = asyncio.new_event_loop()
    asyncio.set_event_loop(loop)
    state.loop = loop
    loop.run_until_complete(state.start())
    loop.run_forever()


def main():
    t = threading.Thread(target=_run_loop, name="udp-proxy-loop", daemon=True)
    t.start()
    print(f"[proxy] 操作网页 http://{HTTP_HOST}:{HTTP_PORT}", flush=True)
    app.run(host=HTTP_HOST, port=HTTP_PORT, threaded=True, use_reloader=False)


if __name__ == "__main__":
    main()
