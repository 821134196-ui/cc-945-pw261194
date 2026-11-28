#!/usr/bin/env python3
"""三个场景的端到端演示：打印事件日志、最终结果与重试额度对账。"""

import os
import sys

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

from job_controller import (
    JobController,
    NodeLost,
    NodeRecovered,
    NodeUnreachable,
    ProcessExit,
)


def show(title, controller):
    print(f"\n{'=' * 72}\n{title}\n{'=' * 72}")
    for line in controller.log:
        print(" ", line)
    s = controller.summary()
    print("\n  最终结果:", s["state"],
          f"（{s['fail_reason']}）" if s["fail_reason"] else "")
    print("  尝试代次:")
    for a in s["attempts"]:
        extra = f" exit_code={a['exit_code']}" if a["exit_code"] is not None else ""
        charge = f" charged_to={a['charged_to']}" if a["charged_to"] else ""
        print(f"    exec_id={a['exec_id']} node={a['node_id']:<7} "
              f"state={a['state']:<10}{extra}{charge}")
    print("  重试额度消耗:", s["retries_used"])
    print("  退还笔数:", s["refunds"],
          "| 重复退出:", s["duplicate_exits"],
          "| 孤儿事件:", s["orphan_events"])


def scenario_1_node_lost():
    """节点丢失：平台驱逐，消耗 eviction 额度，app 额度原封不动。"""
    c = JobController("batch-A", max_app_retries=2,
                      max_eviction_retries=3, max_unknown_retries=1)
    c.start(now=0, node_id="node-1")
    c.handle(NodeLost("node-1"), now=10)
    c.handle(NodeLost(c.current.node_id), now=20)
    c.handle(NodeLost(c.current.node_id), now=30)
    c.handle(NodeLost(c.current.node_id), now=40)
    show("场景一：节点丢失（平台驱逐）", c)


def scenario_2_duplicate_exit():
    """同一进程退出通知重复：第一条生效，重复通知幂等丢弃。"""
    c = JobController("batch-B", max_app_retries=2)
    c.start(now=0, node_id="node-1")
    e1 = c.current.exec_id
    c.handle(ProcessExit(e1, exit_code=1), now=1)
    c.handle(ProcessExit(e1, exit_code=1), now=2)   # 重复
    c.handle(ProcessExit(e1, exit_code=1), now=3)   # 重复
    show("场景二：同一进程的重复退出通知", c)


def scenario_3_late_success():
    """迟到成功赶上新一轮：取消投机后继、退还 unknown 额度、判成功。"""
    c = JobController("batch-C", max_app_retries=2,
                      max_eviction_retries=3, max_unknown_retries=1,
                      grace_period=30)
    c.start(now=0, node_id="node-1")
    old = c.current

    c.handle(NodeUnreachable("node-1"), now=10)     # 心跳丢失，先等证据
    c.tick(now=45)                                   # 宽限期满，投机重试
    c.handle(ProcessExit(old.exec_id, 0), now=50)    # 旧代次迟到成功
    show("场景三：迟到的成功通知赶上新一轮启动", c)


def scenario_wait_for_evidence():
    """对照：宽限期内节点恢复且进程存活 -> 继续等是对的，零重试消耗。"""
    c = JobController("batch-D", grace_period=30)
    c.start(now=0, node_id="node-1")
    c.handle(NodeUnreachable("node-1"), now=10)
    c.tick(now=20)
    c.tick(now=35)
    c.handle(NodeRecovered("node-1", alive=True), now=38)
    c.tick(now=100)
    show("对照：宽限期内恢复存活，继续等证据（无重试）", c)


if __name__ == "__main__":
    scenario_1_node_lost()
    scenario_2_duplicate_exit()
    scenario_3_late_success()
    scenario_wait_for_evidence()
