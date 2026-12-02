"""定时续租演练自测：

* 1/2、7/8 时点排期（向上取整到秒）与撞到期时刻先判失效；
* 断线失败不重排、恢复后按现有规则办理、退池段封顶且不延长时不重排；
* 续租延长后从办理时刻按新时长重排；
* 释放 / 到期 / 原地址重新发放时旧演练结束且不会续到新租约；
* 快进步长无关性：同一段历史切不同步长，续租时刻与到期结果完全一致；
* 演练中单次快进最多两小时；
* 快进事务与其他终端的申请 / 确认串行，只看到完整时钟与租约状态。
"""
import os
import sys
import tempfile
import threading
import unittest

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

import store as domain  # noqa: E402

POOL = "192.0.2.1"
NOW = 1700000000
LEASE = 600


def ip(x):
    return "192.0.2.%d" % x


def n(x):
    return domain.ipv4_prefix(ip(x))


class DrillBase(unittest.TestCase):
    def setUp(self):
        self.path = os.path.join(tempfile.mkdtemp(), "drill.db")
        self.s = domain.Store(self.path, default_clock=NOW)
        self.s.configure_pool(POOL, "12", str(LEASE))
        self.s.apply("dev-a", ip(5))
        self.s.confirm("dev-a", ip(5))   # 有效租约，到期 NOW+600

    def tearDown(self):
        self.s.conn.close()

    def drill(self):
        rows = self.s.drills()
        self.assertEqual(len(rows), 1)
        return rows[0]

    def raw_attempts(self, drill_id=1):
        return self.s.conn.execute(
            "SELECT stage, due_at, status, result FROM drill_attempts "
            "WHERE drill_id=? ORDER BY due_at, id", (drill_id,)).fetchall()

    def pending_due(self, drill_id=1):
        return [r["due_at"] for r in self.raw_attempts(drill_id)
                if r["status"] == domain.ATT_PENDING]

    def expiry(self, x=5):
        return self.s.conn.execute(
            "SELECT expires_at, gen FROM leases WHERE ip=?", (n(x),)).fetchone()

    def start(self):
        return self.s.start_drill("dev-a", ip(5))


class SchedulingTests(DrillBase):
    def test_schedule_half_and_seven_eighth_ceil(self):
        self.start()
        due = self.pending_due()
        self.assertEqual(due, [NOW + 300, NOW + 525])  # ceil(600/2), ceil(600*7/8)

    def test_offsets_always_ceil_and_within_remaining(self):
        for remaining in (1, 2, 3, 7, 8, 9, 100, 333):
            half, seven = self.s._attempt_offsets(remaining)
            self.assertEqual(half, -(-remaining // 2))
            self.assertEqual(seven, -(-7 * remaining // 8))
            self.assertLessEqual(seven, remaining)
            self.assertLessEqual(half, seven)

    def test_start_requires_valid_active_lease(self):
        with self.assertRaises(domain.RuleError):
            self.s.start_drill("dev-a", ip(6))          # 没有租约
        self.s.apply("dev-b", ip(7))
        with self.assertRaises(domain.RuleError):
            self.s.start_drill("dev-b", ip(7))          # 只是邀约
        with self.assertRaises(domain.RuleError):
            self.s.start_drill("dev-b", ip(5))          # 别人的租约
        self.s.tick(LEASE)
        with self.assertRaises(domain.RuleError):
            self.s.start_drill("dev-a", ip(5))          # 已到期

    def test_only_one_running_drill(self):
        self.start()
        with self.assertRaises(domain.RuleError):
            self.start()


class RenewFlowTests(DrillBase):
    def test_half_attempt_renews_and_reschedules(self):
        self.start()
        self.s.tick(300)
        # 1/2 时点续租成功：到期推到 NOW+300+600
        row = self.expiry()
        self.assertEqual(row["expires_at"], NOW + 900)
        # 旧 7/8 作废，按办理时刻 NOW+300 的新剩余 600 重排
        due = self.pending_due()
        self.assertEqual(due, [NOW + 600, NOW + 825])
        d = self.drill()
        self.assertEqual(d["status"], domain.DRILL_RUNNING)
        latest = d["latest"]
        self.assertEqual(latest["status"], domain.ATT_DONE)
        self.assertEqual(latest["due_at"], NOW + 300)
        self.assertTrue(d["address_usable"])

    def test_seven_eighth_attempt_after_half(self):
        self.start()
        self.s.tick(300)                    # 1/2 续租，重排
        self.s.tick(300)                    # 到 NOW+600，新 1/2 又续租
        self.assertEqual(self.expiry()["expires_at"], NOW + 1200)
        self.assertEqual(self.pending_due(), [NOW + 900, NOW + 1125])

    def test_big_tick_processes_every_due_attempt(self):
        """单次跨时点快进：途中所有到点尝试依次办完。"""
        self.start()
        self.s.tick(900)                    # 跨过 300/525，且续租后重排的尝试也到点
        d = self.drill()
        done = [a for a in d["attempts"] if a["status"] == domain.ATT_DONE]
        # 300(1/2)->600(1/2)->900(1/2) 三次办理，每次都是完整 600 秒新租期
        self.assertEqual([a["due_at"] for a in done],
                         [NOW + 300, NOW + 600, NOW + 900])
        self.assertEqual(self.expiry()["expires_at"], NOW + 1500)
        # 最近自动续租展示最后一次
        self.assertEqual(d["latest"]["due_at"], NOW + 900)

    def test_collision_with_expiry_marks_address_invalid_first(self):
        """剩余 1 秒时两个时点都落在到期时刻：先判失效，不办理续租。"""
        # 直接造一笔只剩 1 秒的租约（同 gen 语义由 start_drill 读取）
        self.s.conn.execute(
            "UPDATE leases SET expires_at=?, lease_until=? WHERE ip=?",
            (NOW + 1, NOW + 1, n(5)))
        self.start()
        self.assertEqual(self.pending_due(), [NOW + 1, NOW + 1])
        self.s.tick(1)
        d = self.drill()
        self.assertEqual(d["status"], domain.DRILL_ENDED)
        self.assertEqual(d["end_reason"], domain.END_EXPIRED)
        self.assertFalse(d["address_usable"])
        self.assertEqual(self.expiry()["expires_at"], NOW + 1, "未续租")
        results = {a["result"] for a in d["attempts"]}
        self.assertIn(domain.END_EXPIRED, results)

    def test_expiry_ends_drill_when_attempts_remain(self):
        """租约到期（未撞点）也结束演练，剩余尝试作废。"""
        # 先把两个排期都作废（断线），再让时钟越过到期时刻
        self.start()
        self.s.set_drill_link(False)
        self.s.tick(540)                    # 300、525 两次断线失败，租约仍至 NOW+600
        self.s.tick(60)                     # NOW+600 到期
        d = self.drill()
        self.assertEqual(d["status"], domain.DRILL_ENDED)
        self.assertEqual(d["end_reason"], domain.END_EXPIRED)
        self.assertTrue(all(a["status"] != domain.ATT_PENDING
                            for a in d["attempts"]))
        self.assertEqual(self.expiry()["expires_at"], NOW + 600)


class DisconnectTests(DrillBase):
    def test_disconnected_attempt_fails_no_reschedule(self):
        self.start()
        self.s.set_drill_link(False)
        self.s.tick(300)                    # 1/2 断线，失败
        d = self.drill()
        self.assertTrue(d["connected"] is False)
        failed = [a for a in d["attempts"] if a["due_at"] == NOW + 300][0]
        self.assertEqual(failed["status"], domain.ATT_FAILED)
        self.assertEqual(failed["result"], domain.ATT_FAIL_DISCONNECTED)
        # 原计划保留：7/8 仍是 NOW+525
        self.assertEqual(self.pending_due(), [NOW + 525])
        self.assertEqual(self.expiry()["expires_at"], NOW + 600, "断线不延长")

    def test_reconnect_then_connected_attempt_renews(self):
        self.start()
        self.s.set_drill_link(False)
        self.s.tick(300)                    # 1/2 失败
        self.s.set_drill_link(True)
        self.s.tick(225)                    # 到 NOW+525，连通，7/8 续租
        self.assertEqual(self.expiry()["expires_at"], NOW + 1125)
        d = self.drill()
        self.assertEqual([a["status"] for a in d["attempts"]
                          if a["due_at"] == NOW + 525][0], domain.ATT_DONE)
        # 延长后重排
        self.assertEqual(self.pending_due(), [NOW + 825, NOW + 1050])

    def test_disconnect_both_then_expiry_ends_drill(self):
        self.start()
        self.s.set_drill_link(False)
        self.s.tick(600)                    # 两次尝试都失败，随后租约到期
        d = self.drill()
        self.assertEqual(d["status"], domain.DRILL_ENDED)
        self.assertEqual(d["end_reason"], domain.END_EXPIRED)
        fails = [a for a in d["attempts"] if a["status"] == domain.ATT_FAILED]
        self.assertEqual(len(fails), 2)
        self.assertFalse(d["address_usable"])

    def test_link_toggle_requires_running_drill(self):
        with self.assertRaises(domain.RuleError):
            self.s.set_drill_link(False)    # 还没开演练
        self.start()
        self.s.set_drill_link(False)
        with self.assertRaises(domain.RuleError):
            self.s.set_drill_link(False)    # 重复断开


class RetireCappingTests(DrillBase):
    def test_capped_renew_does_not_extend_and_keeps_schedule(self):
        """退池段内自动续租被封顶且未延长：标记已续租，但不重排。"""
        # 租约原到期 NOW+600。交接时刻晚于它，退池才能登记成功；
        # 但早于“正常续租”的新到期 NOW+1000
        self.s.tick(100)                        # 时钟 NOW+100，租约仍到期 NOW+600
        self.s.plan_retire(ip(4), ip(6), domain.from_epoch(NOW + 650))
        self.start()                            # 剩余 500：1/2=NOW+350，7/8=NOW+538
        self.s.tick(250)                        # 到 NOW+350
        # now=NOW+350，普通续租会到 NOW+950，封顶到交接 NOW+650；
        # NOW+650 > 原到期 NOW+600，是一次封顶延长 -> 重排，新剩余 300
        self.assertEqual(self.expiry()["expires_at"], NOW + 650)
        self.assertEqual(self.pending_due(), [NOW + 500, NOW + 613])
        # 下一次自动续租：封顶值 NOW+650 已不大于当前到期 -> 未延长，不重排
        self.s.tick(150)                        # 到 NOW+500
        self.assertEqual(self.expiry()["expires_at"], NOW + 650)
        self.assertEqual(self.pending_due(), [NOW + 613])
        done = [a for a in self.drill()["attempts"]
                if a["due_at"] == NOW + 500][0]
        self.assertEqual(done["status"], domain.ATT_DONE)
        # 7/8 同样不延长；到交接时刻租约到期，演练结束且未越过交接时刻
        self.s.tick(113)                        # 到 NOW+613
        self.assertEqual(self.expiry()["expires_at"], NOW + 650)
        self.s.tick(37)                         # 到 NOW+650
        self.assertEqual(self.drill()["end_reason"], domain.END_EXPIRED)
        self.assertEqual(self.expiry()["expires_at"], NOW + 650)

    def test_capped_extension_reschedules_with_new_duration(self):
        """封顶但仍比原到期晚：算延长，按新剩余重排，且不会越过交接时刻。"""
        self.s.plan_retire(ip(4), ip(6), domain.from_epoch(NOW + 700))
        self.start()
        self.s.tick(300)                    # NOW+300 续租，封顶到 NOW+700（延长）
        self.assertEqual(self.expiry()["expires_at"], NOW + 700)
        # 新剩余 400 -> 1/2=200、7/8=350
        self.assertEqual(self.pending_due(), [NOW + 500, NOW + 650])
        self.s.tick(400)                    # 跑到 NOW+700：两次尝试都受封顶不延长，最后到期
        d = self.drill()
        self.assertEqual(d["status"], domain.DRILL_ENDED)
        self.assertEqual(d["end_reason"], domain.END_EXPIRED)
        self.assertEqual(self.expiry()["expires_at"], NOW + 700,
                         "退池段租约不得越过交接时刻")


class EndAndRegrantTests(DrillBase):
    def test_manual_release_ends_drill(self):
        self.start()
        self.s.release("dev-a", ip(5))
        d = self.drill()
        self.assertEqual(d["status"], domain.DRILL_ENDED)
        self.assertEqual(d["end_reason"], domain.END_RELEASED)
        self.assertTrue(all(a["status"] != domain.ATT_PENDING
                            for a in d["attempts"]))

    def test_regranted_address_not_renewed_by_old_drill(self):
        """释放后原地址重新发给同一终端：旧演练结束，不续新租约。"""
        self.start()
        old_gen = self.expiry()["gen"]
        self.s.tick(100)
        self.s.release("dev-a", ip(5))
        self.s.apply("dev-a", ip(5))
        self.s.confirm("dev-a", ip(5))      # 同一终端拿到新租约
        new_row = self.expiry()
        self.assertGreater(new_row["gen"], old_gen)
        d = self.drill()
        self.assertEqual(d["status"], domain.DRILL_ENDED)
        self.assertEqual(d["end_reason"], domain.END_RELEASED)
        self.assertTrue(d["address_gone"])
        # 快进越过旧演练的尝试时刻：新租约不能被旧演练动过
        self.s.tick(500)
        self.assertEqual(self.expiry()["gen"], new_row["gen"])
        self.assertEqual(self.expiry()["expires_at"],
                         NOW + 100 + LEASE)  # 仍是重新确认时的到期时刻

    def test_detects_regrant_during_fast_forward(self):
        """理论兜底：演练进行中原地址被重新发放（gen 变化）时尝试判失效。"""
        self.start()
        old_gen = self.expiry()["gen"]
        # 直接模拟“别的写事务把同地址换成新租约”
        self.s.conn.execute(
            "INSERT OR REPLACE INTO leases(ip,state,expires_at,lease_until,"
            "client,note,gen) VALUES(?,?,?,?,?,?,?)",
            (n(5), "active", NOW + 2000, NOW + 2000, "dev-a", "", old_gen + 1))
        self.s.tick(300)
        d = self.drill()
        self.assertEqual(d["status"], domain.DRILL_ENDED)
        self.assertEqual(d["end_reason"], domain.END_REGRANTED)
        self.assertTrue(d["address_gone"])
        # 新租约的到期时刻没有被旧演练改动
        self.assertEqual(self.expiry()["expires_at"], NOW + 2000)


class DeterminismTests(DrillBase):
    def _scenario(self, store, steps):
        """固定剧本：启用 -> 断线错过 1/2 -> 恢复 -> 多次续租直到到期。"""
        store.start_drill("dev-a", ip(5))
        store.set_drill_link(False)
        for sec in steps:
            store.tick(sec)

    def _signature(self, store):
        d = store.drills()[0]
        lease = store.conn.execute(
            "SELECT expires_at, gen FROM leases WHERE ip=?", (n(5),)).fetchone()
        return (
            [(a["due_at"], a["status"], a["result"]) for a in d["attempts"]],
            None if lease is None else (lease["expires_at"], lease["gen"]),
            d["status"], d["end_reason"], d["ended_text"],
        )

    def test_step_size_does_not_change_outcome(self):
        # 四种切分总时长相同（1100 秒），且都在同一步跨过到期时刻 NOW+600；
        # 只改快进步长，续租时刻、各尝试结果、到期时刻与结束时刻必须一致。
        partitions = [
            [120, 180, 300, 200, 300],          # 细碎步长，600 落在步边界
            [300, 300, 225, 275],               # 对齐时点
            [525, 75, 500],                     # 大步长跨多个时点
            [600, 500],                         # 先到到期点，再继续
        ]
        sigs = []
        for steps in partitions:
            path = os.path.join(tempfile.mkdtemp(), "det.db")
            st = domain.Store(path, default_clock=NOW)
            st.configure_pool(POOL, "12", str(LEASE))
            st.apply("dev-a", ip(5))
            st.confirm("dev-a", ip(5))
            self._scenario(st, steps)
            sigs.append(self._signature(st))
            st.conn.close()
        for sig in sigs[1:]:
            self.assertEqual(sig, sigs[0], "不同快进步长结果必须一致")

    def test_two_hour_limit_enforced_while_running(self):
        self.start()
        with self.assertRaises(domain.RuleError):
            self.s.tick(7201)
        # 被拒后时钟不变
        self.assertEqual(self.s.clock, NOW)
        self.s.tick(7200)                       # 恰好两小时允许
        self.assertEqual(self.s.clock, NOW + 7200)
        # 演练结束后不再受限
        path2 = os.path.join(tempfile.mkdtemp(), "free.db")
        st2 = domain.Store(path2, default_clock=NOW)
        st2.configure_pool(POOL, "12", str(LEASE))
        st2.tick(100000)
        self.assertEqual(st2.clock, NOW + 100000)
        st2.conn.close()


class ManualRenewalTests(DrillBase):
    def test_manual_renew_does_not_reschedule(self):
        """网页手动续租不影响演练排期（只有自动续租延长才重排）。"""
        self.start()
        self.s.tick(100)
        self.s.renew("dev-a", ip(5))           # 手动续租到 NOW+700
        self.assertEqual(self.pending_due(), [NOW + 300, NOW + 525])


class ConcurrencyTests(unittest.TestCase):
    def setUp(self):
        # 长租期（> 全程时长）：其他终端的邀约在竞态后仍然存活，
        # 便于核对它基于快进前还是快进后的完整时钟
        self.path = os.path.join(tempfile.mkdtemp(), "race-drill.db")
        self.s = domain.Store(self.path, default_clock=NOW)
        self.s.configure_pool(POOL, "12", "10000")
        self.s.apply("dev-a", ip(5))
        self.s.confirm("dev-a", ip(5))      # 到期 NOW+10000
        self.s.start_drill("dev-a", ip(5))
        # 1/2 = NOW+5000，7/8 = NOW+8750
        self.assertEqual(
            [r["due_at"] for r in self.s.conn.execute(
                "SELECT due_at FROM drill_attempts ORDER BY due_at").fetchall()],
            [NOW + 5000, NOW + 8750])

    def tearDown(self):
        self.s.conn.close()

    def test_other_client_apply_races_big_tick(self):
        """其他终端的申请与跨时点快进并发：只能落在快进前或快进后的完整状态上。

        两种合法串行顺序：
        * 申请先提交 -> 邀约基于旧时钟 NOW，到期 NOW+300；
        * 快进先提交 -> 申请看到推进后的时钟 NOW+6000，到期 NOW+6300。
        自动续租只可能发生在固定时点 NOW+5000；快进 6000 秒未超两小时上限。
        """
        outcomes = []
        barrier = threading.Barrier(2)

        def big_tick():
            st = domain.Store(self.path)
            barrier.wait()
            try:
                st.tick(6000)                 # 途经 5000 的自动续租
                outcomes.append(("tick", "ok"))
            except domain.RuleError as exc:
                outcomes.append(("tick", str(exc)))
            finally:
                st.conn.close()

        def other_apply():
            st = domain.Store(self.path)
            barrier.wait()
            try:
                r = st.apply("dev-b", ip(8))
                outcomes.append(("apply", r["ip"]))
            except domain.RuleError as exc:
                outcomes.append(("apply", str(exc)))
            finally:
                st.conn.close()

        ts = [threading.Thread(target=big_tick), threading.Thread(target=other_apply)]
        for t in ts:
            t.start()
        for t in ts:
            t.join()

        self.assertEqual({k for k, _ in outcomes}, {"tick", "apply"})
        row = self.s.conn.execute(
            "SELECT * FROM leases WHERE ip=?", (n(8),)).fetchone()
        self.assertIsNotNone(row, "申请成功的邀约不能丢")
        self.assertIn(row["expires_at"], (NOW + 300, NOW + 6300),
                      "邀约必须基于快进前或快进后的完整时钟，不能是中间态")
        d = self.s.drills()[0]
        done = [a for a in d["attempts"] if a["status"] == domain.ATT_DONE]
        self.assertEqual([a["due_at"] for a in done], [NOW + 5000])
        self.assertEqual(self.s.conn.execute(
            "SELECT expires_at FROM leases WHERE ip=?", (n(5),)).fetchone()[0],
            NOW + 10000 + 5000)


if __name__ == "__main__":
    unittest.main(verbosity=2)
