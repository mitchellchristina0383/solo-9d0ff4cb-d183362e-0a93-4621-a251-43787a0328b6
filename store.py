"""IPv4 退池演练的领域模型与持久化（SQLite）。

时间以整数秒（Unix 时间戳）存储。每个写操作都在 ``BEGIN IMMEDIATE`` 事务中
执行，SQLite 串行化写者，因此“确认 / 续租 / 释放”与“登记退池 / 完成交接”
并发时，总有一方先提交，另一方依据其已提交的状态判定规则，不会两边同时越线。

退池语义（只支持一个池、一个退池区间）：

* 登记退池时，若区间内存在**到期时刻晚于交接时刻**的有效租约，则列出这些地址
  并拒绝登记；此时租约与预留都不改动。
* 登记成功后，退池即生效：
    - 区间内不再登记预留，也不再接受新申请 / 确认（旧预留同样不能确认）；
    - 已有租约继续有效，但续租最多只能延到交接时刻；
    - 区间外照常办理。
* 区间内仍有未到期的租约或邀约时，网页列出这些占用地址并拒绝交接；
  全部释放或到期后（时钟推进到其到期之后）才显示可交接。

定时续租演练（``drills`` / ``drill_attempts``）：

* 对一笔当前有效的租约启用演练后，按租约**当前剩余时长**在 1/2 与 7/8
  两个时点各排一次自动续租，时点向上取整到秒；排到到期时刻上的尝试不执行，
  先判地址失效并结束演练。
* 网页可模拟终端与 DHCP 服务断开 / 恢复：断开期间到点的尝试记为失败，
  不重排；恢复后到点的尝试走与手动续租完全相同的规则，退池段内仍受交接时刻
  封顶。只有续租确实把到期时刻推后，才从办理时刻按新租期重排两个尝试。
* 租约释放、到期或原地址被重新发给别人（租期代号 gen 变化）时演练结束；
  旧演练靠 (ip, gen) 绑定自己那一笔租约，永远不会续到后来的新租约上。
* 快进（tick）在同一个写事务内依次办完途中所有到点的尝试，因此把同一段
  时间切成不同步长快进，续租时刻与到期结果完全一致；演练进行中单次快进
  最多 7200 秒（2 小时）。
"""
import math
import re
import sqlite3
import threading
import time
from contextlib import contextmanager

DEFAULT_POOL_START = 0xC0000201  # 192.0.2.1
DEFAULT_POOL_SIZE = 254          # 192.0.2.1 - 192.0.2.254
DEFAULT_LEASE_SECONDS = 3600
OFFER_SECONDS = 300
MAX_POOL_SIZE = 65534

RETIRE_NONE = "none"
RETIRE_EFFECTIVE = "effective"

# 动作结果类型，供网页按类型着色
T_CONFIRM_RETIRED = "confirm_retired"
T_CONFIRM_OK = "confirm_ok"
T_RENEW_OK = "renew_ok"
T_RENEW_CAPPED = "renew_capped"
T_OFFER_OK = "offer_ok"
T_RELEASE_OK = "release_ok"

# 定时续租演练
DRILL_RUNNING = "running"
DRILL_ENDED = "ended"

# 单次尝试的处置结果
ATT_PENDING = "pending"     # 已排期，未到点
ATT_DONE = "done"           # 已办理（续租成功，含未延长的情况）
ATT_FAILED = "failed"       # 断线 / 规则拒绝等
ATT_SKIPPED = "skipped"     # 演练结束时还没排到，作废
# 尝试失败 / 结束原因
ATT_FAIL_DISCONNECTED = "disconnected"
ATT_FAIL_RULE = "rule_error"
END_EXPIRED = "expired"
END_RELEASED = "released"
END_REGRANTED = "regranted"

MAX_TICK_WITH_DRILL = 7200  # 演练进行中单次快进最多两小时

ATTEMPT_STATUS_TEXT = {
    ATT_PENDING: "待执行",
    ATT_DONE: "已续租",
    ATT_FAILED: "失败",
    ATT_SKIPPED: "已作废",
}
ATTEMPT_RESULT_TEXT = {
    T_RENEW_OK: "续租成功",
    T_RENEW_CAPPED: "续租成功（封顶交接时刻）",
    ATT_FAIL_DISCONNECTED: "断线失败",
    ATT_FAIL_RULE: "规则拒绝",
    END_EXPIRED: "撞上到期时刻，地址失效",
    END_REGRANTED: "原地址已重新发放",
}
END_REASON_TEXT = {
    END_EXPIRED: "租约到期，地址失效",
    END_RELEASED: "终端释放租约",
    END_REGRANTED: "原地址重新发放给新租约",
}

DEFAULT_CONFIG = {
    "pool_start": str(DEFAULT_POOL_START),
    "pool_size": str(DEFAULT_POOL_SIZE),
    "lease_seconds": str(DEFAULT_LEASE_SECONDS),
    "retire_start": "",
    "retire_end": "",
    "retire_handover": "",
    "retire_state": RETIRE_NONE,
    "handover_done": "0",
}

SCHEMA = """
CREATE TABLE IF NOT EXISTS config (
    key TEXT PRIMARY KEY,
    value TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS leases (
    ip INTEGER PRIMARY KEY,
    state TEXT NOT NULL,          -- offered | active
    expires_at INTEGER NOT NULL,
    lease_until INTEGER NOT NULL,
    client TEXT NOT NULL,
    note TEXT NOT NULL DEFAULT '',
    gen INTEGER NOT NULL DEFAULT 1   -- 同地址每次重新授予递增，演练据此绑定自己那一笔
);
CREATE TABLE IF NOT EXISTS reservations (
    ip INTEGER PRIMARY KEY,
    client TEXT NOT NULL,
    created_at INTEGER NOT NULL
);
CREATE TABLE IF NOT EXISTS events (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    at INTEGER NOT NULL,
    kind TEXT NOT NULL,
    ip INTEGER,
    detail TEXT NOT NULL DEFAULT ''
);
CREATE TABLE IF NOT EXISTS drills (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    ip INTEGER NOT NULL,
    gen INTEGER NOT NULL,
    client TEXT NOT NULL,
    status TEXT NOT NULL,         -- running | ended
    connected INTEGER NOT NULL DEFAULT 1,
    started_at INTEGER NOT NULL,
    ended_at INTEGER,
    end_reason TEXT NOT NULL DEFAULT ''
);
CREATE TABLE IF NOT EXISTS drill_attempts (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    drill_id INTEGER NOT NULL,
    stage TEXT NOT NULL,          -- half | seven_eighth
    due_at INTEGER NOT NULL,
    status TEXT NOT NULL,         -- pending | done | failed | skipped
    result TEXT NOT NULL DEFAULT '',
    detail TEXT NOT NULL DEFAULT '',
    UNIQUE(drill_id, id)
);
-- 每个 IP 的“租期代号”来源：租约删除（释放）后也不回卷，
-- 保证同一地址重新发放时 gen 一定大于旧租约，旧演练无法误续新租约。
CREATE TABLE IF NOT EXISTS ip_gens (
    ip INTEGER PRIMARY KEY,
    gen INTEGER NOT NULL
);
"""


class RuleError(Exception):
    """违反演练规则；消息直接展示给网页。"""

    def __init__(self, message, blockers=None):
        super().__init__(message)
        self.blockers = blockers or []


def fmt_ipv4(n):
    n = int(n) & 0xFFFFFFFF
    return ".".join(str((n >> s) & 0xFF) for s in (24, 16, 8, 0))


def ipv4_prefix(text):
    text = (text or "").strip()
    if "/" in text:
        text = text.split("/", 1)[0]
    parts = text.split(".")
    if len(parts) != 4:
        raise RuleError("IPv4 地址格式不当：%r" % text)
    n = 0
    for part in parts:
        if not part.isdigit() or (len(part) > 1 and part[0] == "0"):
            raise RuleError("IPv4 地址格式不当：%r" % text)
        v = int(part)
        if not 0 <= v <= 255:
            raise RuleError("IPv4 地址超出范围：%r" % text)
        n = (n << 8) | v
    return n


def parse_int(raw, name):
    raw = str(raw or "").strip()
    if not raw:
        raise RuleError("缺少%s" % name)
    try:
        return int(raw)
    except ValueError:
        raise RuleError("%s 必须是整数：%r" % (name, raw))


def normalize_datetime(raw):
    raw = (raw or "").strip().replace(" ", "T")
    if not raw:
        return ""
    if not re.fullmatch(r"\d{4}-\d{2}-\d{2}T\d{2}:\d{2}(:\d{2})?", raw):
        raise RuleError("时间格式应为 YYYY-MM-DDTHH:MM")
    return raw


def to_epoch(raw, name):
    raw = normalize_datetime(raw)
    if not raw:
        raise RuleError("缺少%s" % name)
    if len(raw) == 16:
        raw += ":00"
    return int(time.mktime(time.strptime(raw, "%Y-%m-%dT%H:%M:%S")))


def from_epoch(value):
    return time.strftime("%Y-%m-%dT%H:%M:%S", time.localtime(int(value)))


class Store:
    def __init__(self, path, default_clock=None):
        self.path = path
        self._local = threading.local()
        self._seed_clock = int(time.time() if default_clock is None else default_clock)
        conn = self._conn()
        conn.executescript(SCHEMA)
        # 旧库迁移：leases.gen 与演练表（演练表已由 CREATE TABLE IF NOT EXISTS 建好）
        cols = {r["name"] for r in conn.execute("PRAGMA table_info(leases)").fetchall()}
        if "gen" not in cols:
            conn.execute("ALTER TABLE leases ADD COLUMN gen INTEGER NOT NULL DEFAULT 1")
        if conn.execute("SELECT value FROM config WHERE key='clock'").fetchone() is None:
            for key, value in DEFAULT_CONFIG.items():
                conn.execute(
                    "INSERT OR IGNORE INTO config(key, value) VALUES(?,?)", (key, value))
            conn.execute(
                "INSERT OR REPLACE INTO config(key, value) VALUES('clock', ?)",
                (str(self._seed_clock),))

    # ------------------------------------------------------------------ 连接
    def _conn(self):
        conn = getattr(self._local, "conn", None)
        if conn is None:
            conn = sqlite3.connect(self.path, timeout=30, isolation_level=None,
                                   check_same_thread=False)
            conn.row_factory = sqlite3.Row
            conn.execute("PRAGMA journal_mode=WAL")
            conn.execute("PRAGMA busy_timeout=30000")
            self._local.conn = conn
        return conn

    @property
    def conn(self):
        return self._conn()

    @contextmanager
    def tx(self):
        """写事务：BEGIN IMMEDIATE 让退池与租约操作严格串行。"""
        conn = self._conn()
        conn.execute("BEGIN IMMEDIATE")
        try:
            yield conn
            conn.execute("COMMIT")
        except Exception:
            try:
                conn.execute("ROLLBACK")
            except Exception:
                pass
            raise

    # ------------------------------------------------------------------ 配置
    def cfg(self, key):
        row = self._conn().execute(
            "SELECT value FROM config WHERE key=?", (key,)).fetchone()
        return row["value"] if row else DEFAULT_CONFIG.get(key, "")

    def _set(self, conn, key, value):
        conn.execute("INSERT OR REPLACE INTO config(key, value) VALUES(?,?)",
                     (key, str(value)))

    def _event(self, conn, at, kind, ip=None, detail=""):
        conn.execute(
            "INSERT INTO events(at, kind, ip, detail) VALUES(?,?,?,?)",
            (int(at), kind, ip, detail))

    def _next_gen(self, conn, ip):
        """同地址每次重新授予（新邀约 / 新租约）递增租期代号。

        代号存在独立的 ip_gens 表里，租约被删除（释放）也不回卷，
        因此“释放后原地址重新发放”的新租约 gen 必定大于旧租约。
        """
        row = conn.execute("SELECT gen FROM ip_gens WHERE ip=?", (ip,)).fetchone()
        gen = (row["gen"] + 1) if row is not None else 1
        conn.execute(
            "INSERT OR REPLACE INTO ip_gens(ip, gen) VALUES(?,?)", (ip, gen))
        return gen

    def _insert_lease(self, conn, ip, state, expires_at, client, note):
        """写入一笔新租约 / 邀约并递增 gen（续租只 UPDATE，不动 gen）。"""
        gen = self._next_gen(conn, ip)
        conn.execute(
            "INSERT OR REPLACE INTO leases(ip, state, expires_at, lease_until, "
            "client, note, gen) VALUES(?,?,?,?,?,?,?)",
            (ip, state, expires_at, expires_at, client, note, gen))
        return gen

    @property
    def clock(self):
        return int(self.cfg("clock"))

    def pool(self):
        start = int(self.cfg("pool_start"))
        size = int(self.cfg("pool_size"))
        return start, start + size - 1

    def retire_range(self):
        if self.cfg("retire_state") == RETIRE_NONE:
            return None
        return int(self.cfg("retire_start")), int(self.cfg("retire_end"))

    def in_pool(self, ip):
        start, end = self.pool()
        return start <= ip <= end

    def in_retire_range(self, ip):
        rr = self.retire_range()
        return rr is not None and rr[0] <= ip <= rr[1]

    def state(self):
        start, end = self.pool()
        st = self.cfg("retire_state")
        retire = None
        if st != RETIRE_NONE:
            retire = {
                "start": int(self.cfg("retire_start")),
                "end": int(self.cfg("retire_end")),
                "handover": int(self.cfg("retire_handover")),
                "start_text": fmt_ipv4(int(self.cfg("retire_start"))),
                "end_text": fmt_ipv4(int(self.cfg("retire_end"))),
                "handover_text": from_epoch(int(self.cfg("retire_handover"))),
                "handover_done": self.cfg("handover_done") == "1",
            }
        return {
            "clock": self.clock,
            "clock_text": from_epoch(self.clock),
            "pool_start": start,
            "pool_end": end,
            "pool_start_text": fmt_ipv4(start),
            "pool_end_text": fmt_ipv4(end),
            "pool_size": end - start + 1,
            "lease_seconds": int(self.cfg("lease_seconds")),
            "retire": retire,
            "retire_state": st,
            "handover_done": self.cfg("handover_done") == "1",
        }

    # ------------------------------------------------------------------ 查询
    def reservations(self):
        rows = self._conn().execute(
            "SELECT * FROM reservations ORDER BY ip").fetchall()
        effective = self.cfg("retire_state") == RETIRE_EFFECTIVE
        return [{
            "ip": r["ip"], "ip_text": fmt_ipv4(r["ip"]), "client": r["client"],
            "created_text": from_epoch(r["created_at"]),
            "in_retire_range": self.in_retire_range(r["ip"]),
            "confirmable": not (effective and self.in_retire_range(r["ip"])),
        } for r in rows]

    def leases(self):
        """页面展示：所有租约行及其对外状态。"""
        now = self.clock
        effective = self.cfg("retire_state") == RETIRE_EFFECTIVE
        rows = []
        for r in self._conn().execute("SELECT * FROM leases ORDER BY ip").fetchall():
            if r["expires_at"] <= now:
                display = "expired"
            elif r["state"] == "offered":
                display = "offered"
            elif effective and self.in_retire_range(r["ip"]):
                display = "retired"
            else:
                display = "active"
            rows.append({
                "ip": r["ip"], "ip_text": fmt_ipv4(r["ip"]),
                "state": display, "client": r["client"],
                "expires_text": from_epoch(r["expires_at"]),
                "lease_until_text": from_epoch(r["lease_until"]),
                "in_retire_range": self.in_retire_range(r["ip"]),
                "note": r["note"],
            })
        return rows

    def occupied_in_retire_range(self):
        """仍占用退池段、会阻塞交接的租约（含未到期邀约）。"""
        rr = self.retire_range()
        if rr is None:
            return []
        now = self.clock
        rows = self._conn().execute(
            "SELECT * FROM leases WHERE ip BETWEEN ? AND ? "
            "AND state IN ('offered','active') AND expires_at>? ORDER BY ip",
            (rr[0], rr[1], now)).fetchall()
        return [{
            "ip": r["ip"], "ip_text": fmt_ipv4(r["ip"]),
            "type": "offer" if r["state"] == "offered" else "lease",
            "client": r["client"],
            "expires_text": from_epoch(r["expires_at"]),
        } for r in rows]

    def events(self, limit=100):
        rows = self._conn().execute(
            "SELECT * FROM events ORDER BY id DESC LIMIT ?", (limit,)).fetchall()
        return [{
            "at_text": from_epoch(r["at"]), "kind": r["kind"],
            "ip_text": fmt_ipv4(r["ip"]) if r["ip"] is not None else "—",
            "detail": r["detail"],
        } for r in rows]

    def handover_status(self):
        """返回 (是否可交接, 说明, 阻塞列表)。"""
        st = self.state()
        if st["retire_state"] == RETIRE_NONE:
            return False, "尚未设置退池计划", []
        if st["retire"]["handover_done"]:
            return False, "已完成交接，退池区间已交给静态设备", []
        blockers = self.occupied_in_retire_range()
        handover = st["retire"]["handover"]
        if blockers:
            return False, ("区间内仍有 %d 个地址占用，须全部释放或到期后才能交接"
                           % len(blockers)), blockers
        if st["clock"] < handover:
            return False, ("区间内已无占用；演练时钟到达交接时刻 %s 后即可交接"
                           % from_epoch(handover)), []
        return True, "区间内已无占用且已到交接时刻，可以交接", []

    # ------------------------------------------------------------------ 配置操作
    def configure_pool(self, start_raw, size_raw, lease_seconds_raw):
        start = ipv4_prefix(start_raw)
        size = parse_int(size_raw, "池大小")
        lease_seconds = parse_int(lease_seconds_raw, "租期秒数")
        if start + size - 1 > 0xFFFFFFFF:
            raise RuleError("地址池越过 IPv4 上界")
        if not 1 <= size <= MAX_POOL_SIZE:
            raise RuleError("池大小须在 1..%d" % MAX_POOL_SIZE)
        if lease_seconds <= 0:
            raise RuleError("租期秒数必须为正")
        with self.tx() as conn:
            if conn.execute("SELECT COUNT(*) FROM leases").fetchone()[0]:
                raise RuleError("已有租约记录，不能再改地址池")
            if self.cfg("retire_state") != RETIRE_NONE:
                raise RuleError("已有退池计划，不能再改地址池")
            self._set(conn, "pool_start", start)
            self._set(conn, "pool_size", size)
            self._set(conn, "lease_seconds", lease_seconds)
            self._event(conn, self.clock, "configure", None,
                        "地址池 %s - %s，共 %d 个，租期 %d 秒"
                        % (fmt_ipv4(start), fmt_ipv4(start + size - 1),
                           size, lease_seconds))

    def reserve(self, ip_raw, client):
        ip = ipv4_prefix(ip_raw)
        client = (client or "").strip() or "静态设备"
        with self.tx() as conn:
            now = int(self.cfg("clock"))
            if not self.in_pool(ip):
                raise RuleError("%s 不在地址池内" % fmt_ipv4(ip))
            if self.cfg("retire_state") == RETIRE_EFFECTIVE and self.in_retire_range(ip):
                raise RuleError("退池已生效：区间内 %s 不再预留地址" % fmt_ipv4(ip))
            active = conn.execute(
                "SELECT 1 FROM leases WHERE ip=? AND state IN ('offered','active') "
                "AND expires_at>?", (ip, now)).fetchone()
            if active:
                raise RuleError("%s 正被占用，无法预留" % fmt_ipv4(ip))
            cur = conn.execute(
                "INSERT OR IGNORE INTO reservations(ip, client, created_at) "
                "VALUES(?,?,?)", (ip, client, now))
            if not cur.rowcount:
                raise RuleError("%s 已有预留" % fmt_ipv4(ip))
            self._event(conn, now, "reserve", ip, "为 %s 预留" % client)

    def unreserve(self, ip_raw):
        ip = ipv4_prefix(ip_raw)
        with self.tx() as conn:
            now = int(self.cfg("clock"))
            cur = conn.execute("DELETE FROM reservations WHERE ip=?", (ip,))
            if not cur.rowcount:
                raise RuleError("%s 没有预留" % fmt_ipv4(ip))
            self._event(conn, now, "unreserve", ip, "取消预留")

    # ------------------------------------------------------------------ 退池
    def plan_retire(self, start_raw, end_raw, handover_raw):
        """登记退池；成功后立即生效。"""
        start = ipv4_prefix(start_raw)
        end = ipv4_prefix(end_raw)
        handover = to_epoch(handover_raw, "交接时刻")
        if start > end:
            raise RuleError("退池区间起点晚于终点")
        pool_start, pool_end = self.pool()
        if start < pool_start or end > pool_end:
            raise RuleError("退池区间必须位于地址池 %s - %s 内"
                            % (fmt_ipv4(pool_start), fmt_ipv4(pool_end)))
        with self.tx() as conn:
            now = int(self.cfg("clock"))
            if self.cfg("retire_state") != RETIRE_NONE:
                raise RuleError("已存在退池计划，请先重置演练")
            if handover <= now:
                raise RuleError("交接时刻必须晚于当前演练时钟 %s" % from_epoch(now))
            rows = conn.execute(
                "SELECT * FROM leases WHERE ip BETWEEN ? AND ? AND state='active' "
                "AND expires_at>? ORDER BY ip", (start, end, handover)).fetchall()
            blockers = [{
                "ip": r["ip"], "ip_text": fmt_ipv4(r["ip"]), "client": r["client"],
                "expires_text": from_epoch(r["expires_at"]),
            } for r in rows]
            if blockers:
                lines = ["拒绝退池：以下 %d 个地址的租约晚于交接时刻 %s 才到期。"
                         "未做任何改动，租约与预留保持不变："
                         % (len(blockers), from_epoch(handover))]
                for b in blockers:
                    lines.append("  %s（%s，到期 %s）"
                                 % (b["ip_text"], b["client"], b["expires_text"]))
                raise RuleError("\n".join(lines), blockers)
            self._set(conn, "retire_start", start)
            self._set(conn, "retire_end", end)
            self._set(conn, "retire_handover", handover)
            self._set(conn, "retire_state", RETIRE_EFFECTIVE)
            self._set(conn, "handover_done", "0")
            self._event(conn, now, "retire-effective", None,
                        "退池生效：%s - %s 停止分配，交接时刻 %s"
                        % (fmt_ipv4(start), fmt_ipv4(end), from_epoch(handover)))
        return {"start": start, "end": end, "handover": handover}

    def execute_handover(self):
        """区间内无占用时完成交接。"""
        with self.tx() as conn:
            now = int(self.cfg("clock"))
            if self.cfg("retire_state") == RETIRE_NONE:
                raise RuleError("尚未设置退池区间")
            if self.cfg("handover_done") == "1":
                raise RuleError("已经完成交接")
            handover = int(self.cfg("retire_handover"))
            if now < handover:
                raise RuleError("演练时钟尚未到达交接时刻 %s"
                                % from_epoch(handover))
            start = int(self.cfg("retire_start"))
            end = int(self.cfg("retire_end"))
            rows = conn.execute(
                "SELECT * FROM leases WHERE ip BETWEEN ? AND ? "
                "AND state IN ('offered','active') AND expires_at>? ORDER BY ip",
                (start, end, now)).fetchall()
            if rows:
                lines = ["拒绝交接：区间内仍有 %d 个地址占用，须全部释放或到期："
                         % len(rows)]
                for r in rows:
                    lines.append("  %s（%s，到期 %s）"
                                 % (fmt_ipv4(r["ip"]), r["client"],
                                    from_epoch(r["expires_at"])))
                raise RuleError("\n".join(lines))
            self._set(conn, "handover_done", "1")
            self._event(conn, now, "handover", None,
                        "交接完成：%s - %s 已交给静态设备"
                        % (fmt_ipv4(start), fmt_ipv4(end)))
        return {"start": start, "end": end}

    # ------------------------------------------------------------------ 终端
    def tick(self, seconds):
        seconds = parse_int(seconds, "推进秒数")
        if seconds < 0:
            raise RuleError("演练时钟只能向前推进")
        with self.tx() as conn:
            start = int(self.cfg("clock"))
            target = start + seconds
            running = conn.execute(
                "SELECT 1 FROM drills WHERE status=?", (DRILL_RUNNING,)).fetchone()
            if running is not None and seconds > MAX_TICK_WITH_DRILL:
                raise RuleError("演练进行中单次快进最多 %d 秒（2 小时），"
                                "请分多次推进" % MAX_TICK_WITH_DRILL)
            # 只清理“快进开始时就已过期”的邀约。BEGIN IMMEDIATE 之后别的终端
            # 新提交的邀约基于推进后的时钟，不能被本次快进误删，否则并发申请会
            # 被静默吞掉（对方只能看到快进前或快进后的完整状态）。
            stale_offers = [r["ip"] for r in conn.execute(
                "SELECT ip FROM leases WHERE state='offered' AND expires_at<=?",
                (start,)).fetchall()]
            # 途中到点的续租尝试在同一事务内按时刻依次办完，
            # 保证不同快进步长得到完全相同的续租时刻与到期结果。
            self._process_drill_window(conn, target)
            self._expire_drills(conn, target)
            self._set(conn, "clock", target)
            if stale_offers:
                conn.execute(
                    "DELETE FROM leases WHERE state='offered' "
                    "AND ip IN (%s)" % ",".join("?" * len(stale_offers)),
                    stale_offers)
            self._event(conn, target, "tick", None,
                        "演练时钟推进 %d 秒" % seconds)
        return target

    def _pick_free(self, conn, now):
        start, end = self.pool()
        for ip in range(start, end + 1):
            if self.in_retire_range(ip):
                continue
            if conn.execute(
                    "SELECT 1 FROM leases WHERE ip=? AND expires_at>?",
                    (ip, now)).fetchone():
                continue
            if conn.execute("SELECT 1 FROM reservations WHERE ip=?",
                            (ip,)).fetchone():
                continue
            return ip
        return None

    def apply(self, client, ip_raw=""):
        """终端申请（DHCPDISCOVER 类比），产生短期邀约。"""
        client = (client or "").strip() or "终端"
        requested = ipv4_prefix(ip_raw) if (ip_raw or "").strip() else None
        with self.tx() as conn:
            now = int(self.cfg("clock"))
            start, end = self.pool()
            ip = requested
            if ip is None:
                ip = self._pick_free(conn, now)
                if ip is None:
                    raise RuleError("池内没有可分配地址（区间已列入退池）")
            if not (start <= ip <= end):
                raise RuleError("%s 不在地址池内" % fmt_ipv4(ip))
            if self.in_retire_range(ip):
                raise RuleError("退池已生效：区间内 %s 不再接受申请" % fmt_ipv4(ip))
            if conn.execute(
                    "SELECT 1 FROM leases WHERE ip=? AND expires_at>?",
                    (ip, now)).fetchone():
                raise RuleError("%s 正被占用，无法申请" % fmt_ipv4(ip))
            res = conn.execute(
                "SELECT * FROM reservations WHERE ip=?", (ip,)).fetchone()
            if res is not None and res["client"] != client:
                raise RuleError("%s 已预留给 %s" % (fmt_ipv4(ip), res["client"]))
            # 邀约最多占用 min(租期, 300) 秒，之后自动失效
            expiry = now + min(int(self.cfg("lease_seconds")), OFFER_SECONDS)
            self._insert_lease(conn, ip, "offered", expiry, client,
                               "预留设备" if res else "新申请")
            self._event(conn, now, T_OFFER_OK, ip, "%s 申请到邀约" % client)
            return {"ok": True, "type": T_OFFER_OK, "ip": ip,
                    "message": "申请成功：%s 获得邀约，请在 %s 前确认"
                    % (fmt_ipv4(ip), from_epoch(expiry))}

    def confirm(self, client, ip_raw):
        client = (client or "").strip() or "终端"
        ip = ipv4_prefix(ip_raw)
        with self.tx() as conn:
            now = int(self.cfg("clock"))
            return self._confirm_locked(conn, client, ip, now)

    def _confirm_locked(self, conn, client, ip, now):
        start, end = self.pool()
        if not (start <= ip <= end):
            raise RuleError("%s 不在地址池内" % fmt_ipv4(ip))
        res = conn.execute(
            "SELECT * FROM reservations WHERE ip=?", (ip,)).fetchone()
        lease = conn.execute("SELECT * FROM leases WHERE ip=?", (ip,)).fetchone()

        if self.in_retire_range(ip):
            self._event(conn, now, T_CONFIRM_RETIRED, ip,
                        "%s 尝试确认退池区间内的地址" % client)
            if res is not None:
                return {"ok": False, "type": T_CONFIRM_RETIRED, "ip": ip,
                        "message": "退池已生效：区间内不再预留地址，"
                                   "旧预留 %s 不能确认" % fmt_ipv4(ip)}
            return {"ok": False, "type": T_CONFIRM_RETIRED, "ip": ip,
                    "message": "退池已生效：%s 属于退池区间，不能再分配"
                    % fmt_ipv4(ip)}

        if lease is not None and lease["expires_at"] > now \
                and lease["state"] == "active":
            raise RuleError("%s 已有有效租约（%s），如需延长请用续租"
                            % (fmt_ipv4(ip), lease["client"]))
        if lease is not None and lease["state"] == "offered" \
                and lease["expires_at"] > now and lease["client"] != client:
            raise RuleError("%s 的邀约属于 %s，不能由 %s 确认"
                            % (fmt_ipv4(ip), lease["client"], client))
        if res is not None and res["client"] != client:
            raise RuleError("%s 已预留给 %s，不能由 %s 确认"
                            % (fmt_ipv4(ip), res["client"], client))
        from_offer = (lease is not None and lease["state"] == "offered"
                      and lease["expires_at"] > now)
        return self._grant(conn, client, ip, now, res, from_offer)

    def _grant(self, conn, client, ip, now, res, from_offer):
        expiry = now + int(self.cfg("lease_seconds"))
        self._insert_lease(conn, ip, "active", expiry, client,
                           "预留设备" if res else ("由邀约确认" if from_offer else ""))
        self._event(conn, now, T_CONFIRM_OK, ip, "%s 确认租约" % client)
        return {"ok": True, "type": T_CONFIRM_OK, "ip": ip,
                "message": "确认成功：%s 租约至 %s"
                % (fmt_ipv4(ip), from_epoch(expiry))}

    def renew(self, client, ip_raw):
        client = (client or "").strip() or "终端"
        ip = ipv4_prefix(ip_raw)
        with self.tx() as conn:
            now = int(self.cfg("clock"))
            return self._renew_locked(conn, client, ip, now)

    def _renew_locked(self, conn, client, ip, now):
        """续租规则的唯一实现；手动续租与演练自动续租都走这里。"""
        lease = conn.execute("SELECT * FROM leases WHERE ip=?", (ip,)).fetchone()
        if lease is None:
            raise RuleError("%s 没有租约" % fmt_ipv4(ip))
        if lease["client"] != client:
            raise RuleError("%s 的租约属于 %s，不能由 %s 续租"
                            % (fmt_ipv4(ip), lease["client"], client))
        if lease["expires_at"] <= now:
            raise RuleError("%s 的租约已于 %s 到期，需重新确认"
                            % (fmt_ipv4(ip), from_epoch(lease["expires_at"])))
        if lease["state"] != "active":
            raise RuleError("%s 尚未确认，请先确认邀约" % fmt_ipv4(ip))

        duration = int(self.cfg("lease_seconds"))
        new_expiry = now + duration
        capped = False
        handover = None
        if self.in_retire_range(ip):
            # 退池生效后：续租最多延到交接时刻
            handover = int(self.cfg("retire_handover"))
            if new_expiry > handover:
                new_expiry = handover
                capped = True
        old_expiry = lease["expires_at"]
        # 封顶后的时刻也不得短于现有到期时刻：续租只能延长，不能缩短租约；
        # 没有真正延长时按“续租未延长”处理（演练不重排）。
        if new_expiry <= old_expiry:
            reason = ("（最多延到交接时刻 %s）" % from_epoch(handover)
                      if handover is not None else "")
            return {"ok": True, "type": T_RENEW_OK, "ip": ip, "extended": False,
                    "expires_at": old_expiry,
                    "message": "续租未延长：%s 租约仍至 %s%s"
                    % (fmt_ipv4(ip), from_epoch(old_expiry), reason)}
        conn.execute(
            "UPDATE leases SET expires_at=?, lease_until=? WHERE ip=?",
            (new_expiry, new_expiry, ip))
        self._event(conn, now, T_RENEW_CAPPED if capped else T_RENEW_OK, ip,
                    "%s 续租至 %s%s"
                    % (client, from_epoch(new_expiry),
                       "（止于交接时刻）" if capped else ""))
        return {"ok": True, "type": T_RENEW_CAPPED if capped else T_RENEW_OK,
                "ip": ip, "extended": True, "expires_at": new_expiry,
                "message": "续租成功：%s 租约至 %s%s"
                % (fmt_ipv4(ip), from_epoch(new_expiry),
                   "（最多延到交接时刻）" if capped else "")}

    def release(self, client, ip_raw):
        client = (client or "").strip() or "终端"
        ip = ipv4_prefix(ip_raw)
        with self.tx() as conn:
            now = int(self.cfg("clock"))
            lease = conn.execute("SELECT * FROM leases WHERE ip=?", (ip,)).fetchone()
            if lease is None:
                raise RuleError("%s 没有租约" % fmt_ipv4(ip))
            if lease["client"] != client:
                raise RuleError("%s 的租约属于 %s，不能由 %s 释放"
                                % (fmt_ipv4(ip), lease["client"], client))
            if lease["expires_at"] <= now:
                raise RuleError("%s 的租约已于 %s 到期，无需释放"
                                % (fmt_ipv4(ip), from_epoch(lease["expires_at"])))
            conn.execute("DELETE FROM leases WHERE ip=?", (ip,))
            self._event(conn, now, T_RELEASE_OK, ip, "%s 释放" % client)
            extra = "（区间内占用减少）" if self.in_retire_range(ip) else ""
            self._end_drills_for_lease(
                conn, ip, lease["gen"], now,
                END_RELEASED, "%s 主动释放，定时续租演练结束" % client)
            return {"ok": True, "type": T_RELEASE_OK, "ip": ip,
                    "message": "已释放 %s%s" % (fmt_ipv4(ip), extra)}

    # ---------------------------------------------------------- 定时续租演练
    @staticmethod
    def _attempt_offsets(remaining):
        """按剩余时长给出 1/2、7/8 两个偏移（秒），均向上取整。"""
        return (max(1, math.ceil(remaining / 2)),
                max(1, math.ceil(7 * remaining / 8)))

    def start_drill(self, client, ip_raw):
        """对一笔当前有效的租约定时续租演练。"""
        client = (client or "").strip() or "终端"
        ip = ipv4_prefix(ip_raw)
        with self.tx() as conn:
            now = int(self.cfg("clock"))
            running = conn.execute(
                "SELECT id FROM drills WHERE status=?", (DRILL_RUNNING,)).fetchone()
            if running is not None:
                raise RuleError("已有进行中的演练（#%d）；它会随租约释放或到期结束，"
                                "结束后才能开新演练" % running["id"])
            lease = conn.execute("SELECT * FROM leases WHERE ip=?", (ip,)).fetchone()
            if lease is None:
                raise RuleError("%s 没有租约，无法启用演练" % fmt_ipv4(ip))
            if lease["client"] != client:
                raise RuleError("%s 的租约属于 %s，不能由 %s 启用演练"
                                % (fmt_ipv4(ip), lease["client"], client))
            if lease["state"] != "active" or lease["expires_at"] <= now:
                raise RuleError("%s 没有有效租约（需先确认且未到期），无法启用演练"
                                % fmt_ipv4(ip))
            cur = conn.execute(
                "INSERT INTO drills(ip, gen, client, status, connected, "
                "started_at) VALUES(?,?,?,?,1,?)",
                (ip, lease["gen"], client, DRILL_RUNNING, now))
            drill_id = cur.lastrowid
            remaining = lease["expires_at"] - now
            for stage, offset in zip(("half", "seven_eighth"),
                                     self._attempt_offsets(remaining)):
                conn.execute(
                    "INSERT INTO drill_attempts(drill_id, stage, due_at, status) "
                    "VALUES(?,?,?,?)", (drill_id, stage, now + offset, ATT_PENDING))
            self._event(conn, now, "drill-start", ip,
                        "%s 的定时续租演练开始：剩余 %d 秒，将在 %d 秒（1/2）与 "
                        "%d 秒（7/8）后尝试续租"
                        % (client, remaining, *self._attempt_offsets(remaining)))
            return {"ok": True, "id": drill_id, "ip": ip,
                    "message": "定时续租演练已启用：%s（%s），剩余 %d 秒"
                    % (fmt_ipv4(ip), client, remaining)}

    def set_drill_link(self, connected):
        """模拟终端与 DHCP 服务断开（0）/ 恢复（1）。"""
        with self.tx() as conn:
            now = int(self.cfg("clock"))
            row = conn.execute(
                "SELECT * FROM drills WHERE status=? ORDER BY id DESC LIMIT 1",
                (DRILL_RUNNING,)).fetchone()
            if row is None:
                raise RuleError("没有进行中的演练，无法切换连接状态")
            wanted = 1 if connected else 0
            if row["connected"] == wanted:
                raise RuleError("终端当前已是%s状态"
                                % ("连接" if wanted else "断开"))
            conn.execute("UPDATE drills SET connected=? WHERE id=?",
                         (wanted, row["id"]))
            word = "恢复与 DHCP 服务的连接" if wanted else "与 DHCP 服务断开"
            self._event(conn, now, "drill-link", row["ip"],
                        "%s %s" % (row["client"], word))
            return {"ok": True, "connected": bool(wanted),
                    "message": "已模拟%s" % word}

    def _end_drills_for_lease(self, conn, ip, gen, now, reason, detail):
        """结束绑定到指定 (ip, gen) 租约的进行中演练，未到点的尝试作废。"""
        rows = conn.execute(
            "SELECT id FROM drills WHERE status=? AND ip=? AND gen=?",
            (DRILL_RUNNING, ip, gen)).fetchall()
        for r in rows:
            self._end_drill(conn, r["id"], now, reason, detail)

    def _end_drill(self, conn, drill_id, now, reason, detail,
                   skip_pending=True):
        conn.execute(
            "UPDATE drills SET status=?, ended_at=?, end_reason=? WHERE id=?",
            (DRILL_ENDED, now, reason, drill_id))
        if skip_pending:
            conn.execute(
                "UPDATE drill_attempts SET status=?, detail=? "
                "WHERE drill_id=? AND status=?",
                (ATT_SKIPPED, "演练结束，未到点的尝试作废", drill_id, ATT_PENDING))
        self._event(conn, now, "drill-end",
                    conn.execute("SELECT ip FROM drills WHERE id=?",
                                 (drill_id,)).fetchone()["ip"], detail)

    def _reschedule_attempts(self, conn, drill_id, now, remaining):
        """续租延长后，旧尝试作废，从办理时刻按新剩余时长重排。"""
        conn.execute(
            "UPDATE drill_attempts SET status=?, detail=? "
            "WHERE drill_id=? AND status=?",
            (ATT_SKIPPED, "租约已延长，按新时长重排", drill_id, ATT_PENDING))
        for stage, offset in zip(("half", "seven_eighth"),
                                 self._attempt_offsets(remaining)):
            conn.execute(
                "INSERT INTO drill_attempts(drill_id, stage, due_at, status) "
                "VALUES(?,?,?,?)", (drill_id, stage, now + offset, ATT_PENDING))

    def _expire_drills(self, conn, target):
        """窗口内尝试办完后兜底：租约已到期 / 原地址易主的演练一律结束。

        断线会让两个尝试都失败且不重排，之后时钟越过到期时刻时由这里收尾，
        保证“租约释放或到期就结束演练”。
        """
        for d in conn.execute(
                "SELECT * FROM drills WHERE status=?", (DRILL_RUNNING,)).fetchall():
            lease = conn.execute(
                "SELECT * FROM leases WHERE ip=?", (d["ip"],)).fetchone()
            if lease is None or lease["gen"] != d["gen"]:
                self._end_drill(
                    conn, d["id"], target, END_REGRANTED,
                    "%s 的原地址 %s 已重新发放，演练结束"
                    % (d["client"], fmt_ipv4(d["ip"])))
            elif lease["expires_at"] <= target:
                self._end_drill(
                    conn, d["id"], target, END_EXPIRED,
                    "%s 的租约 %s 已于 %s 到期，演练结束"
                    % (d["client"], fmt_ipv4(d["ip"]),
                       from_epoch(lease["expires_at"])))

    def _process_drill_window(self, conn, target):
        """快进到 target 的同一事务内，依次办完进行中演练途中所有到点尝试。

        每次循环都重新读库，因此“续租延长后重排出的新尝试落在同一窗口内”
        也能在本次快进中继续办完。
        """
        while True:
            drill = conn.execute(
                "SELECT * FROM drills WHERE status=? ORDER BY id LIMIT 1",
                (DRILL_RUNNING,)).fetchone()
            if drill is None:
                return
            attempt = conn.execute(
                "SELECT * FROM drill_attempts WHERE drill_id=? AND status=? "
                "AND due_at<=? ORDER BY due_at, id LIMIT 1",
                (drill["id"], ATT_PENDING, target)).fetchone()
            if attempt is None:
                return
            at = attempt["due_at"]
            self._set(conn, "clock", at)
            lease = conn.execute(
                "SELECT * FROM leases WHERE ip=?", (drill["ip"],)).fetchone()
            # 原地址已易主（释放后重新发给别人）：旧演练不得续新租约
            if lease is None or lease["gen"] != drill["gen"]:
                conn.execute(
                    "UPDATE drill_attempts SET status=?, result=?, detail=? "
                    "WHERE id=?",
                    (ATT_FAILED, END_REGRANTED,
                     "原地址已重新发放给别的租约，旧演练不能续它", attempt["id"]))
                self._end_drill(conn, drill["id"], at, END_REGRANTED,
                                "%s 的原地址 %s 已重新发放，演练结束"
                                % (drill["client"], fmt_ipv4(drill["ip"])))
                continue
            # 撞上到期时刻：先判地址失效，尝试本身不再办理
            if lease["expires_at"] <= at:
                conn.execute(
                    "UPDATE drill_attempts SET status=?, result=?, detail=? "
                    "WHERE id=?",
                    (ATT_FAILED, END_EXPIRED,
                     "撞上到期时刻，先判地址失效，不再续租", attempt["id"]))
                self._end_drill(conn, drill["id"], at, END_EXPIRED,
                                "%s 的租约 %s 已于 %s 到期，演练结束"
                                % (drill["client"], fmt_ipv4(drill["ip"]),
                                   from_epoch(lease["expires_at"])))
                continue
            if not drill["connected"]:
                # 断线：续租失败，不重排，原计划保留
                conn.execute(
                    "UPDATE drill_attempts SET status=?, result=?, detail=? "
                    "WHERE id=?",
                    (ATT_FAILED, ATT_FAIL_DISCONNECTED,
                     "终端与 DHCP 服务断开，续租失败（不重排）", attempt["id"]))
                self._event(conn, at, "drill-attempt", drill["ip"],
                            "定时续租失败：%s 断线，%s 的尝试未送达"
                            % (fmt_ipv4(drill["ip"]),
                               "1/2" if attempt["stage"] == "half" else "7/8"))
                continue
            try:
                result = self._renew_locked(
                    conn, drill["client"], drill["ip"], at)
            except RuleError as exc:
                conn.execute(
                    "UPDATE drill_attempts SET status=?, result=?, detail=? "
                    "WHERE id=?",
                    (ATT_FAILED, ATT_FAIL_RULE, str(exc), attempt["id"]))
                self._event(conn, at, "drill-attempt", drill["ip"],
                            "定时续租被规则拒绝：%s" % exc)
                continue
            if result.get("extended"):
                remaining = result["expires_at"] - at
                conn.execute(
                    "UPDATE drill_attempts SET status=?, result=?, detail=? "
                    "WHERE id=?",
                    (ATT_DONE, result["type"], result["message"], attempt["id"]))
                self._reschedule_attempts(
                    conn, drill["id"], at, remaining)
            else:
                # 办理了但没有延长（如封顶到交接时刻）：不重排，原计划保留
                conn.execute(
                    "UPDATE drill_attempts SET status=?, result=?, detail=? "
                    "WHERE id=?",
                    (ATT_DONE, result["type"], result["message"], attempt["id"]))

    def drills(self):
        """页面展示：演练及其尝试记录。"""
        now = self.clock
        out = []
        for d in self._conn().execute(
                "SELECT * FROM drills ORDER BY id DESC").fetchall():
            lease = self._conn().execute(
                "SELECT * FROM leases WHERE ip=?", (d["ip"],)).fetchone()
            same_gen = lease is not None and lease["gen"] == d["gen"]
            address_usable = (same_gen and lease["state"] == "active"
                              and lease["expires_at"] > now)
            attempts = []
            for a in self._conn().execute(
                    "SELECT * FROM drill_attempts WHERE drill_id=? "
                    "ORDER BY due_at, id", (d["id"],)).fetchall():
                attempts.append({
                    "stage": a["stage"],
                    "stage_text": {"half": "1/2",
                                   "seven_eighth": "7/8"}.get(a["stage"], a["stage"]),
                    "due_at": a["due_at"], "due_text": from_epoch(a["due_at"]),
                    "status": a["status"],
                    "status_text": ATTEMPT_STATUS_TEXT.get(a["status"], a["status"]),
                    "result": a["result"],
                    "result_text": ATTEMPT_RESULT_TEXT.get(a["result"],
                                                           a["result"] or "—"),
                    "detail": a["detail"],
                })
            latest = next((a for a in reversed(attempts)
                           if a["status"] in (ATT_DONE, ATT_FAILED)), None)
            out.append({
                "id": d["id"], "ip": d["ip"], "ip_text": fmt_ipv4(d["ip"]),
                "client": d["client"], "gen": d["gen"],
                "status": d["status"],
                "status_text": "进行中" if d["status"] == DRILL_RUNNING else "已结束",
                "connected": bool(d["connected"]),
                "started_text": from_epoch(d["started_at"]),
                "ended_text": from_epoch(d["ended_at"]) if d["ended_at"] else "",
                "end_reason": d["end_reason"],
                "end_reason_text": END_REASON_TEXT.get(d["end_reason"],
                                                       d["end_reason"] or "—"),
                "address_usable": address_usable,
                "address_gone": not same_gen,
                "expires_text": from_epoch(lease["expires_at"])
                                if lease is not None and same_gen else "",
                "attempts": attempts,
                "latest": latest,
            })
        return out

    def auto_renew(self, client):
        client = (client or "").strip() or "终端"
        with self.tx() as conn:
            row = conn.execute(
                "SELECT ip FROM leases WHERE client=? AND state='active' "
                "AND expires_at>? ORDER BY ip LIMIT 1",
                (client, int(self.cfg("clock")))).fetchone()
            if row is None:
                raise RuleError("%s 没有可续租的有效租约" % client)
            ip = row["ip"]
        return self.renew(client, fmt_ipv4(ip))

    def auto_release(self, client):
        client = (client or "").strip() or "终端"
        with self.tx() as conn:
            row = conn.execute(
                "SELECT ip FROM leases WHERE client=? AND state='active' "
                "AND expires_at>? ORDER BY ip LIMIT 1",
                (client, int(self.cfg("clock")))).fetchone()
            if row is None:
                raise RuleError("%s 没有可释放的有效租约" % client)
            ip = row["ip"]
        return self.release(client, fmt_ipv4(ip))

    def reset(self):
        """清空演练数据，恢复默认配置与当前时钟。"""
        with self.tx() as conn:
            for table in ("leases", "reservations", "events",
                          "drills", "drill_attempts", "ip_gens"):
                conn.execute("DELETE FROM %s" % table)
            for key, value in DEFAULT_CONFIG.items():
                self._set(conn, key, value)
            self._set(conn, "clock", int(time.time()))
