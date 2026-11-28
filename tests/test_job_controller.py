import os
import sys
import unittest

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from job_controller import (
    AttemptState,
    JobController,
    JobState,
    NodeLost,
    NodeRecovered,
    NodeUnreachable,
    ProcessExit,
)


class TestNodeLossIsEviction(unittest.TestCase):
    """情况一：节点丢失 -> 平台驱逐，只消耗 eviction 额度。"""

    def test_node_lost_charges_eviction_bucket_only(self):
        c = JobController("j1", max_app_retries=2, max_eviction_retries=3,
                          max_unknown_retries=1)
        c.start(now=0, node_id="n1")

        # 首次启动 + 3 次 eviction 重试：第 4 次驱逐时额度耗尽
        c.handle(NodeLost("n1"), now=10)                          # 重试 1
        c.handle(NodeLost(c.current.node_id), now=20)             # 重试 2
        c.handle(NodeLost(c.current.node_id), now=30)             # 重试 3
        c.handle(NodeLost(c.current.node_id), now=40)             # 无额度

        self.assertEqual(c.state, JobState.FAILED)
        self.assertIn("eviction", c.fail_reason)
        self.assertEqual(c.eviction_retries_used, 3)
        self.assertEqual(c.app_retries_used, 0)
        self.assertEqual(c.unknown_retries_used, 0)
        self.assertEqual(len(c.attempts), 4)
        self.assertTrue(all(a.state == AttemptState.EVICTED
                            for a in c.attempts))

    def test_exit_before_node_lost_charges_app_bucket(self):
        """已有确凿退出证据时，后来的节点丢失不能改判为驱逐。"""
        c = JobController("j2")
        c.start(now=0, node_id="n1")
        first = c.current

        c.handle(ProcessExit(first.exec_id, exit_code=1), now=5)
        c.handle(NodeLost("n1"), now=6)

        self.assertEqual(first.state, AttemptState.FAILED)
        self.assertEqual(c.app_retries_used, 1)
        self.assertEqual(c.eviction_retries_used, 0)

    def test_node_lost_without_victims_is_noop(self):
        c = JobController("j3")
        c.start(now=0, node_id="n1")
        c.handle(NodeLost("other-node"), now=1)
        self.assertEqual(c.state, JobState.RUNNING)
        self.assertEqual(c.eviction_retries_used, 0)


class TestDuplicateExit(unittest.TestCase):
    """情况二：同一进程的退出通知重复，第一条生效、其余幂等丢弃。"""

    def test_duplicate_exit_notifications(self):
        c = JobController("j4", max_app_retries=2)
        c.start(now=0, node_id="n1")
        e1 = c.current.exec_id

        c.handle(ProcessExit(e1, exit_code=1), now=1)   # 生效，app 重试 1 次
        c.handle(ProcessExit(e1, exit_code=1), now=2)   # 重复
        c.handle(ProcessExit(e1, exit_code=1), now=3)   # 重复

        self.assertEqual(c.duplicate_exits, 2)
        self.assertEqual(c.app_retries_used, 1)
        self.assertEqual(len(c.attempts), 2)

        # 新代次正常失败两次后，app 额度耗尽
        e2 = c.current.exec_id
        c.handle(ProcessExit(e2, exit_code=2), now=4)
        e3 = c.current.exec_id
        c.handle(ProcessExit(e3, exit_code=3), now=5)
        c.handle(ProcessExit(e3, exit_code=3), now=6)   # 终结代次的重复

        self.assertEqual(c.state, JobState.FAILED)
        self.assertEqual(c.app_retries_used, 2)
        self.assertEqual(c.duplicate_exits, 3)
        self.assertEqual(len(c.attempts), 3)

    def test_orphan_exit_is_counted_not_applied(self):
        c = JobController("j5")
        c.start(now=0)
        c.handle(ProcessExit(999, exit_code=0), now=1)
        self.assertEqual(c.orphan_events, 1)
        self.assertEqual(c.state, JobState.RUNNING)


class TestLateSuccessCatchesNewGeneration(unittest.TestCase):
    """情况三：旧代次的迟到成功通知赶上新一轮投机启动。"""

    def test_late_success_cancels_speculative_retry_and_refunds(self):
        c = JobController("j6", max_app_retries=2, max_eviction_retries=3,
                          max_unknown_retries=1, grace_period=30)
        c.start(now=0, node_id="n1")
        old = c.current

        # 心跳丢失 -> 宽限期内等待，不记账
        c.handle(NodeUnreachable("n1"), now=10)
        self.assertEqual(c.current.state, AttemptState.UNKNOWN)
        self.assertEqual(c.unknown_retries_used, 0)

        # 宽限期满仍无证据 -> 投机重试，扣 unknown 额度，旧代次保持 UNKNOWN
        c.tick(now=45)
        self.assertEqual(c.unknown_retries_used, 1)
        self.assertEqual(len(c.attempts), 2)
        new_attempt = c.current
        self.assertEqual(new_attempt.state, AttemptState.RUNNING)
        self.assertEqual(c.attempts[0].state, AttemptState.UNKNOWN)

        # 旧代次的迟到成功到达
        c.handle(ProcessExit(old.exec_id, exit_code=0), now=50)

        self.assertEqual(c.state, JobState.SUCCEEDED)
        self.assertEqual(c.attempts[0].state, AttemptState.SUCCEEDED)
        self.assertEqual(c.attempts[1].state, AttemptState.CANCELLED)
        # 投机重试占用的 unknown 额度被退还
        self.assertEqual(c.unknown_retries_used, 0)
        self.assertEqual(c.refunds, 1)
        # app / eviction 额度自始至终未被动用
        self.assertEqual(c.app_retries_used, 0)
        self.assertEqual(c.eviction_retries_used, 0)

    def test_late_success_after_node_lost_also_wins(self):
        """驱逐已触发 eviction 重试，迟到成功同样应取消后继并退还。"""
        c = JobController("j7", max_eviction_retries=3)
        c.start(now=0, node_id="n1")
        old = c.current

        c.handle(NodeLost("n1"), now=10)
        self.assertEqual(c.eviction_retries_used, 1)
        successor = c.current

        c.handle(ProcessExit(old.exec_id, exit_code=0), now=20)
        self.assertEqual(c.state, JobState.SUCCEEDED)
        self.assertEqual(c.attempts[0].state, AttemptState.SUCCEEDED)
        self.assertEqual(successor.state, AttemptState.CANCELLED)
        self.assertEqual(c.eviction_retries_used, 0)
        self.assertEqual(c.refunds, 1)


class TestWaitForEvidence(unittest.TestCase):
    """什么时候应该继续等证据：UNKNOWN 宽限期内只等待，不重试、不记账。"""

    def test_recovered_with_alive_process_resumes_running(self):
        c = JobController("j8", grace_period=30)
        c.start(now=0, node_id="n1")

        c.handle(NodeUnreachable("n1"), now=10)
        self.assertEqual(c.current.state, AttemptState.UNKNOWN)

        # 宽限期内反复 tick，不能提前重试
        c.tick(now=20)
        c.tick(now=35)
        self.assertEqual(len(c.attempts), 1)
        self.assertEqual(c.unknown_retries_used, 0)

        c.handle(NodeRecovered("n1", alive=True), now=38)
        self.assertEqual(c.current.state, AttemptState.RUNNING)
        self.assertIsNone(c.current.grace_deadline)

        # 恢复后再 tick 不应触发任何重试
        c.tick(now=100)
        self.assertEqual(len(c.attempts), 1)
        self.assertEqual(c.state, JobState.RUNNING)

    def test_recovered_but_dead_keeps_waiting_for_exit_evidence(self):
        c = JobController("j9", grace_period=30)
        c.start(now=0, node_id="n1")
        c.handle(NodeUnreachable("n1"), now=10)
        c.handle(NodeRecovered("n1", alive=False), now=20)
        self.assertEqual(c.current.state, AttemptState.UNKNOWN)
        # 随后退出通知到达，按应用失败正常记账（并触发 app 重试）
        c.handle(ProcessExit(c.current.exec_id, exit_code=1), now=25)
        self.assertEqual(c.attempts[0].state, AttemptState.FAILED)
        self.assertEqual(c.app_retries_used, 1)
        self.assertEqual(c.unknown_retries_used, 0)

    def test_node_lost_during_grace_rebills_as_eviction(self):
        """宽限期内拿到确认丢失的证据：改判驱逐，且不产生 unknown 计费。"""
        c = JobController("j10", grace_period=30)
        c.start(now=0, node_id="n1")
        c.handle(NodeUnreachable("n1"), now=10)
        c.handle(NodeLost("n1"), now=20)

        self.assertEqual(c.attempts[0].state, AttemptState.EVICTED)
        self.assertEqual(c.eviction_retries_used, 1)
        self.assertEqual(c.unknown_retries_used, 0)

    def test_grace_expiry_without_budget_is_unresolved_not_failed(self):
        """证据始终缺失且 unknown 额度耗尽：UNRESOLVED，不能谎报 FAILED。"""
        c = JobController("j11", max_unknown_retries=0, grace_period=30)
        c.start(now=0, node_id="n1")
        c.handle(NodeUnreachable("n1"), now=10)
        c.tick(now=45)

        self.assertEqual(c.state, JobState.UNRESOLVED)
        self.assertEqual(c.app_retries_used, 0)
        self.assertEqual(c.eviction_retries_used, 0)

    def test_normal_success_path(self):
        c = JobController("j12")
        c.start(now=0, node_id="n1")
        c.handle(ProcessExit(c.current.exec_id, exit_code=0), now=1)
        self.assertEqual(c.state, JobState.SUCCEEDED)
        self.assertEqual(c.app_retries_used, 0)


if __name__ == "__main__":
    unittest.main(verbosity=2)
