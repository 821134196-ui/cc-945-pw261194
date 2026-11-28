"""小型批处理作业控制器。

核心问题：应用退出、平台驱逐、状态未知是三种语义不同的结果，
绝不能共用一笔重试额度，否则一次节点宕机就会耗尽应用的容错预算。

设计要点
--------
1. 每次尝试（attempt）拥有唯一 exec_id / generation。所有事件按
   exec_id 路由，迟到事件落到旧代次上，不会被当成当前尝试的证据。
2. 三笔独立额度：
   - app_retries      : 进程真实退出且非零码（应用自身失败）
   - eviction_retries : 节点丢失 / 平台驱逐（基础设施失败）
   - unknown_retries  : 宽限期内等不到任何证据，被迫做投机重试
3. NodeUnreachable 只让尝试进入 UNKNOWN 等待态并启动宽限定时器，
   不立即重试、不立即记账；定时器到期才发起投机重试并扣 unknown 额度。
4. 旧尝试的迟到成功可以"追上"新一轮：取消投机启动的后继尝试、
   退还它占用的额度，作业整体判定成功。
"""

from __future__ import annotations

from dataclasses import dataclass, field
from enum import Enum
from typing import List, Optional


class JobState(str, Enum):
    PENDING = "PENDING"
    RUNNING = "RUNNING"
    SUCCEEDED = "SUCCEEDED"
    FAILED = "FAILED"              # 有确凿失败证据且额度耗尽
    UNRESOLVED = "UNRESOLVED"      # 证据始终缺失且未知额度耗尽


class AttemptState(str, Enum):
    RUNNING = "RUNNING"
    UNKNOWN = "UNKNOWN"            # 心跳丢失，宽限期内等证据
    SUCCEEDED = "SUCCEEDED"
    FAILED = "FAILED"              # 进程真实退出且非零码
    EVICTED = "EVICTED"            # 平台确认节点丢失
    CANCELLED = "CANCELLED"        # 被迟到成功的旧代次取代


@dataclass(frozen=True)
class ProcessExit:
    """进程退出通知：带退出码的确凿进程级证据。"""

    exec_id: int
    exit_code: int


@dataclass(frozen=True)
class NodeLost:
    """节点状态报告：节点被平台确认丢失，上面的尝试按驱逐处理。"""

    node_id: str


@dataclass(frozen=True)
class NodeUnreachable:
    """节点心跳超时：尚未确认丢失，进入 UNKNOWN 宽限期等证据。"""

    node_id: str


@dataclass(frozen=True)
class NodeRecovered:
    """节点恢复通信；alive 表示平台确认进程仍然存活。"""

    node_id: str
    alive: bool


@dataclass
class Attempt:
    exec_id: int
    generation: int
    node_id: str
    state: AttemptState
    exit_code: Optional[int] = None
    grace_deadline: Optional[float] = None
    # 该尝试作为"重试"时占用的额度桶；首次启动为 None
    charged_to: Optional[str] = None


class JobController:
    def __init__(
        self,
        job_id: str,
        *,
        max_app_retries: int = 2,
        max_eviction_retries: int = 3,
        max_unknown_retries: int = 1,
        grace_period: float = 30.0,
    ) -> None:
        self.job_id = job_id
        self.max_app_retries = max_app_retries
        self.max_eviction_retries = max_eviction_retries
        self.max_unknown_retries = max_unknown_retries
        self.grace_period = grace_period

        self.state: JobState = JobState.PENDING
        self.attempts: List[Attempt] = []
        self.fail_reason: Optional[str] = None

        # 三笔独立的重试额度（已用次数）
        self.app_retries_used = 0
        self.eviction_retries_used = 0
        self.unknown_retries_used = 0

        # 对账统计：迟到证据推翻投机重试时发生的退还
        self.refunds = 0
        # 同一 exec_id 的重复退出通知次数
        self.duplicate_exits = 0
        # 找不到对应代次的孤儿事件次数
        self.orphan_events = 0

        self._seq = 0
        self._node_seq = 0
        self.log: List[str] = []

    # ------------------------------------------------------------------ #
    # 基础操作
    # ------------------------------------------------------------------ #
    @property
    def current(self) -> Optional[Attempt]:
        return self.attempts[-1] if self.attempts else None

    def _log(self, msg: str) -> None:
        self.log.append(msg)

    def _next_node(self) -> str:
        self._node_seq += 1
        return f"node-{self._node_seq}"

    def _launch(self, now: float, node_id: Optional[str] = None,
                charged_to: Optional[str] = None) -> Attempt:
        self._seq += 1
        attempt = Attempt(
            exec_id=self._seq,
            generation=self._seq,
            node_id=node_id or self._next_node(),
            state=AttemptState.RUNNING,
            charged_to=charged_to,
        )
        self.attempts.append(attempt)
        self.state = JobState.RUNNING
        bucket = f"{charged_to} 额度" if charged_to else "首次启动"
        self._log(f"[t={now:g}] 启动 exec_id={attempt.exec_id} "
                  f"节点={attempt.node_id}（{bucket}）")
        return attempt

    def start(self, now: float, node_id: Optional[str] = None) -> Attempt:
        if self.state != JobState.PENDING:
            raise RuntimeError("作业已启动")
        return self._launch(now, node_id=node_id)

    # ------------------------------------------------------------------ #
    # 事件入口
    # ------------------------------------------------------------------ #
    def handle(self, event, now: float) -> None:
        if isinstance(event, ProcessExit):
            self._on_process_exit(event, now)
        elif isinstance(event, NodeLost):
            self._on_node_lost(event, now)
        elif isinstance(event, NodeUnreachable):
            self._on_node_unreachable(event, now)
        elif isinstance(event, NodeRecovered):
            self._on_node_recovered(event, now)
        else:
            raise TypeError(f"未知事件类型: {type(event).__name__}")

    def tick(self, now: float) -> None:
        """推进宽限定时器。UNKNOWN 尝试超时后做投机重试。"""
        cur = self.current
        if (cur is None or cur.state != AttemptState.UNKNOWN
                or cur.grace_deadline is None):
            return
        if now < cur.grace_deadline:
            return

        cur.grace_deadline = None
        self._log(f"[t={now:g}] exec_id={cur.exec_id} 宽限期满仍无证据，"
                  f"保留 UNKNOWN 并发起投机重试")
        if self.unknown_retries_used >= self.max_unknown_retries:
            self.state = JobState.UNRESOLVED
            self.fail_reason = "状态未知且 unknown 重试额度耗尽"
            self._log(f"[t={now:g}] unknown 额度耗尽，作业标记 UNRESOLVED（不判失败）")
            return
        self.unknown_retries_used += 1
        self._launch(now, charged_to="unknown")

    # ------------------------------------------------------------------ #
    # 进程退出通知
    # ------------------------------------------------------------------ #
    def _on_process_exit(self, event: ProcessExit, now: float) -> None:
        attempt = next((a for a in self.attempts
                        if a.exec_id == event.exec_id), None)
        if attempt is None:
            self.orphan_events += 1
            self._log(f"[t={now:g}] 孤儿退出通知 exec_id={event.exec_id}，忽略")
            return

        # 同一 exec_id 的重复退出通知：第一条生效，其余幂等丢弃
        if attempt.exit_code is not None:
            self.duplicate_exits += 1
            self._log(f"[t={now:g}] exec_id={event.exec_id} 重复退出通知"
                      f"（已记录 code={attempt.exit_code}），忽略")
            return

        is_current = attempt is self.current
        if not is_current and attempt.state in (
                AttemptState.SUCCEEDED, AttemptState.FAILED,
                AttemptState.EVICTED, AttemptState.CANCELLED):
            # 已终结代次的迟到通知
            self._log(f"[t={now:g}] exec_id={event.exec_id} 的迟到退出通知"
                      f"（code={event.exit_code}），按旧代次对账")

        attempt.exit_code = event.exit_code

        if event.exit_code == 0:
            self._apply_success(attempt, now, is_current)
        else:
            self._apply_app_failure(attempt, now, is_current)

    def _apply_success(self, attempt: Attempt, now: float,
                       is_current: bool) -> None:
        attempt.state = AttemptState.SUCCEEDED
        self._log(f"[t={now:g}] exec_id={attempt.exec_id} 成功证据到达")

        if is_current:
            self.state = JobState.SUCCEEDED
            return

        # 迟到成功追上了新一轮：取消投机启动的后继尝试并退还其额度
        self._cancel_successors(attempt, now, reason="旧代次迟到成功")
        self.state = JobState.SUCCEEDED
        self._log(f"[t={now:g}] 迟到成功被采纳，作业整体判定 SUCCEEDED")

    def _apply_app_failure(self, attempt: Attempt, now: float,
                           is_current: bool) -> None:
        # 若该尝试之前按驱逐/未知记过账，先退还旧桶，再按应用失败重新对账
        if attempt.state == AttemptState.EVICTED:
            self._refund("eviction", now, attempt)
        elif attempt.state == AttemptState.UNKNOWN:
            self._refund("unknown", now, attempt)

        attempt.state = AttemptState.FAILED
        self._log(f"[t={now:g}] exec_id={attempt.exec_id} 应用退出"
                  f"（code={attempt.exit_code}），计入 app 额度")

        if self.state != JobState.RUNNING:
            # 作业已终结，迟到失败仅记录，不再启动重试
            self._log(f"[t={now:g}] 作业已终结，迟到失败仅记录不重试")
            return
        if not is_current:
            # 已有更新的代次在飞行（投机重试）：本次失败只做对账，
            # 不新增重试、不重复扣桶
            self._log(f"[t={now:g}] 后继代次已在运行，不额外启动重试")
            return

        # 统一计费点：为这次失败决定是否启动 app 重试
        if self.app_retries_used >= self.max_app_retries:
            self.state = JobState.FAILED
            self.fail_reason = "应用失败且 app 重试额度耗尽"
            self._log(f"[t={now:g}] app 额度耗尽，作业 FAILED")
            return
        self.app_retries_used += 1
        self._launch(now, charged_to="app")

    # ------------------------------------------------------------------ #
    # 节点状态报告
    # ------------------------------------------------------------------ #
    def _on_node_lost(self, event: NodeLost, now: float) -> None:
        victims = [a for a in self.attempts
                   if a.node_id == event.node_id
                   and a.state in (AttemptState.RUNNING, AttemptState.UNKNOWN)]
        if not victims:
            self._log(f"[t={now:g}] 节点 {event.node_id} 丢失，但无受影响的活跃尝试")
            return

        for attempt in victims:
            self._evict(attempt, now)

    def _evict(self, attempt: Attempt, now: float) -> None:
        is_current = attempt is self.current

        # UNKNOWN 宽限期内收到确认丢失：若投机重试已记账则先退还
        if attempt.state == AttemptState.UNKNOWN:
            self._refund("unknown", now, attempt)
            attempt.grace_deadline = None

        attempt.state = AttemptState.EVICTED
        self._log(f"[t={now:g}] exec_id={attempt.exec_id} 被平台驱逐"
                  f"（节点 {attempt.node_id} 丢失），计入 eviction 额度")

        if self.state != JobState.RUNNING:
            return
        if not is_current:
            # 投机后继已在飞行，驱逐只做对账
            return

        # 统一计费点：为这次驱逐决定是否启动 eviction 重试
        if self.eviction_retries_used >= self.max_eviction_retries:
            self.state = JobState.FAILED
            self.fail_reason = "平台驱逐且 eviction 重试额度耗尽"
            self._log(f"[t={now:g}] eviction 额度耗尽，作业 FAILED")
            return
        self.eviction_retries_used += 1
        self._launch(now, charged_to="eviction")

    def _on_node_unreachable(self, event: NodeUnreachable, now: float) -> None:
        attempt = self.current
        if attempt is None or attempt.node_id != event.node_id:
            self._log(f"[t={now:g}] 节点 {event.node_id} 不可达报告与当前尝试不符，忽略")
            return
        if attempt.state != AttemptState.RUNNING:
            self._log(f"[t={now:g}] exec_id={attempt.exec_id} 已处于"
                      f"{attempt.state.value}，不可达报告忽略")
            return

        attempt.state = AttemptState.UNKNOWN
        attempt.grace_deadline = now + self.grace_period
        self._log(f"[t={now:g}] exec_id={attempt.exec_id} 节点心跳丢失，"
                  f"进入 UNKNOWN 宽限（至 t={attempt.grace_deadline:g}），"
                  f"不重试、不记账，等待退出/恢复/确认丢失的证据")

    def _on_node_recovered(self, event: NodeRecovered, now: float) -> None:
        attempt = self.current
        if attempt is None or attempt.node_id != event.node_id:
            return
        if attempt.state != AttemptState.UNKNOWN:
            return

        if event.alive:
            attempt.state = AttemptState.RUNNING
            attempt.grace_deadline = None
            self._log(f"[t={now:g}] 节点恢复且进程存活，exec_id={attempt.exec_id}"
                      f"回到 RUNNING，取消宽限")
        else:
            self._log(f"[t={now:g}] 节点恢复但进程不在，继续等待退出证据")

    # ------------------------------------------------------------------ #
    # 对账辅助
    # ------------------------------------------------------------------ #
    def _refund(self, bucket: str, now: float, attempt: Attempt) -> None:
        attr = f"{bucket}_retries_used"
        if getattr(self, attr) > 0:
            setattr(self, attr, getattr(self, attr) - 1)
            self.refunds += 1
            self._log(f"[t={now:g}] 退还 exec_id={attempt.exec_id} 占用的 "
                      f"{bucket} 额度（共退还 {self.refunds} 笔）")

    def _cancel_successors(self, attempt: Attempt, now: float, *,
                           reason: str) -> None:
        idx = self.attempts.index(attempt)
        for succ in self.attempts[idx + 1:]:
            if succ.state in (AttemptState.SUCCEEDED, AttemptState.FAILED,
                              AttemptState.EVICTED, AttemptState.CANCELLED):
                continue
            succ.state = AttemptState.CANCELLED
            if succ.charged_to is not None:
                self._refund(succ.charged_to, now, succ)
            self._log(f"[t={now:g}] 取消后继 exec_id={succ.exec_id}（{reason}）")

    # ------------------------------------------------------------------ #
    # 结果快照
    # ------------------------------------------------------------------ #
    def summary(self) -> dict:
        return {
            "job_id": self.job_id,
            "state": self.state.value,
            "fail_reason": self.fail_reason,
            "attempts": [
                {
                    "exec_id": a.exec_id,
                    "generation": a.generation,
                    "node_id": a.node_id,
                    "state": a.state.value,
                    "exit_code": a.exit_code,
                    "charged_to": a.charged_to,
                }
                for a in self.attempts
            ],
            "retries_used": {
                "app": self.app_retries_used,
                "eviction": self.eviction_retries_used,
                "unknown": self.unknown_retries_used,
            },
            "refunds": self.refunds,
            "duplicate_exits": self.duplicate_exits,
            "orphan_events": self.orphan_events,
        }
