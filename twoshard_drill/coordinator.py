"""2PC 协调者。

事务日志（fsync 持久化）：BEGIN -> COMMITTING(seq, 决策) -> DONE。
- 收到全部 YES 后写 COMMITTING 再广播 COMMIT；
- 支持注入崩溃点 exit_after_first_ack：发出 COMMIT 后只收到一个确认即“死亡”，
  此时决策已落盘但第二个分片可能仍停在 PREPARED；
- 重启时回放日志：COMMITTING 未 DONE 的事务重发 COMMIT 补齐；只到 PREPARING
  （投票阶段崩溃、无决策记录）的事务补 ABORT。
"""
from __future__ import annotations

from dataclasses import dataclass, field

from .durable import DurableLog
from .network import Envelope, Network, RpcTimeout


@dataclass
class TxnState:
    txn: str
    participants: list[str]
    ops: dict
    votes: dict[str, dict] = field(default_factory=dict)
    phase: str = "INIT"  # INIT / PREPARING / COMMITTING / DONE / ABORTED
    seq: int | None = None


class Coordinator:
    def __init__(self, name: str, datadir: str, net: Network,
                 shards: list[str], exit_after_first_ack: bool = False):
        self.name = name
        self.net = net
        self.shards = shards
        # 崩溃注入：commit 阶段收到第一个 COMMIT_ACK 后立即退出
        self.exit_after_first_ack = exit_after_first_ack
        self.tlog = DurableLog(f"{datadir}/{name}.tlog")
        self.txns: dict[str, TxnState] = {}
        self.pending_acks: dict[tuple[str, str], dict] = {}
        self._next_seq = 0
        self._replay()

    def _replay(self) -> None:
        for rec in self.tlog.all():
            t = rec["txn"]
            event = rec["event"]
            if event == "BEGIN":
                self.txns[t] = TxnState(t, rec["participants"], rec["ops"], phase="PREPARING")
            elif event == "COMMITTING":
                self.txns[t].phase = "COMMITTING"
                self.txns[t].seq = rec["seq"]
                self._next_seq = max(self._next_seq, rec["seq"])
            elif event == "DONE":
                self.txns[t].phase = "DONE"
            elif event == "ABORTED":
                self.txns[t].phase = "ABORTED"
            # COORDINATOR_EXIT 只是故障痕迹，回放时无需特殊处理

    def begin_txn(self, txn: str, ops: dict) -> None:
        self.tlog.append(
            {"event": "BEGIN", "txn": txn, "participants": self.shards, "ops": ops}
        )
        self.txns[txn] = TxnState(txn, self.shards, ops, phase="PREPARING")

    # ---------- 第一阶段：PREPARE ----------
    def run_prepare(self, txn: str) -> dict:
        st = self.txns[txn]
        for shard in self.shards:
            self.net.send(
                Envelope(
                    src=self.name,
                    dst=shard,
                    type="PREPARE",
                    payload={"op": st.ops[shard]},
                    txn=txn,
                )
            )
        self.net.run_until_idle()
        if len(st.votes) < len(self.shards):
            return {"outcome": "INCOMPLETE_VOTES", "votes": st.votes}
        if any(v.get("vote") != "YES" for v in st.votes.values()):
            self._abort_txn(txn)
            return {"outcome": "ABORTED", "votes": st.votes}
        return {"outcome": "ALL_YES", "votes": st.votes}

    # ---------- 第二阶段：COMMIT（含崩溃注入） ----------
    def run_commit(self, txn: str) -> dict:
        st = self.txns[txn]
        self._next_seq += 1
        seq = self._next_seq
        # 决策先落盘：这是“全局提交”唯一权威的持久证据
        self.tlog.append({"event": "COMMITTING", "txn": txn, "seq": seq})
        st.phase = "COMMITTING"
        st.seq = seq

        # 先广播全部 COMMIT，再统一投递一轮（真实 2PC 的异步广播语义）
        for shard in self.shards:
            self.net.send(
                Envelope(
                    src=self.name,
                    dst=shard,
                    type="COMMIT",
                    payload={"seq": seq},
                    txn=txn,
                )
            )
        # 分片处理 COMMIT 时把 COMMIT_ACK 投递回协调者收件箱，需再投递一轮
        self.net.tick()
        self.net.tick()
        acks: dict[str, dict | None] = {
            shard: self.pending_acks.pop((txn, shard), None) for shard in self.shards
        }
        if self.exit_after_first_ack:
            received = [s for s, ack in acks.items() if ack is not None]
            # 崩溃痕迹先落盘，再标记进程死亡；决策日志 COMMITTING 已持久。
            # 配一次性丢包规则即可精确制造“只有一个分片收到 COMMIT”。
            self.tlog.append(
                {
                    "event": "COORDINATOR_EXIT",
                    "txn": txn,
                    "acks_received": received,
                    "note": "仅收到部分提交确认即退出（注入故障）",
                }
            )
            self.net.kill(self.name)
            return {
                "outcome": "COORDINATOR_EXITED_AFTER_ONE_ACK",
                "acks": acks,
                "seq": seq,
            }

        self.tlog.append({"event": "DONE", "txn": txn})
        st.phase = "DONE"
        return {"outcome": "COMMITTED", "acks": acks, "seq": seq}

    def _abort_txn(self, txn: str) -> None:
        st = self.txns[txn]
        self.tlog.append({"event": "ABORTED", "txn": txn})
        for shard in self.shards:
            self.net.send(
                Envelope(
                    src=self.name,
                    dst=shard,
                    type="ABORT",
                    payload={"op": st.ops.get(shard)},
                    txn=txn,
                )
            )
        self.net.run_until_idle()
        st.phase = "ABORTED"

    # ---------- 消息处理 ----------
    def handle(self, env: Envelope, net: Network) -> None:
        if env.type == "VOTE":
            self.txns[env.txn].votes[env.src] = env.payload
        elif env.type in ("COMMIT_ACK", "ABORT_ACK"):
            self.pending_acks[(env.txn, env.src)] = env.payload
        elif env.type == "GET_DECISION":
            self._on_get_decision(env)

    def _on_get_decision(self, env: Envelope) -> None:
        """未决参与者取证入口：只依据持久化的事务日志回答。"""
        st = self.txns.get(env.txn)
        if st is None:
            env.reply(self.net, "DECISION", {"decision": None, "reason": "无事务记录"})
        elif st.phase in ("COMMITTING", "DONE"):
            env.reply(self.net, "DECISION", {"decision": "COMMIT", "seq": st.seq})
        elif st.phase == "ABORTED":
            env.reply(self.net, "DECISION", {"decision": "ABORT"})
        else:
            # 日志只有 BEGIN、没有决策记录：协调者尚未决定，不能给 COMMIT
            env.reply(self.net, "DECISION", {"decision": None, "reason": "决策尚未形成"})

    # ---------- 崩溃重启后的恢复 ----------
    def recover(self) -> dict:
        """回放后重放未完成事务：COMMITTING -> 重发 COMMIT；PREPARING -> ABORT。"""
        committed, aborted = [], []
        for t, st in self.txns.items():
            if st.phase == "COMMITTING":
                acks = {}
                for shard in self.shards:
                    try:
                        acks[shard] = self.net.call(
                            self.name, shard, "COMMIT",
                            {"seq": st.seq}, txn=t,
                        )
                    except RpcTimeout:
                        acks[shard] = {"ok": False, "reason": "不可达"}
                committed.append({"txn": t, "seq": st.seq, "acks": acks})
                self.tlog.append({"event": "DONE", "txn": t})
                st.phase = "DONE"
            elif st.phase == "PREPARING":
                for shard in self.shards:
                    try:
                        self.net.call(
                            self.name, shard, "ABORT",
                            {"op": st.ops.get(shard)}, txn=t,
                        )
                    except RpcTimeout:
                        pass
                self.tlog.append({"event": "ABORTED", "txn": t})
                st.phase = "ABORTED"
                aborted.append(t)
        return {"recommitted": committed, "aborted_in_doubt": aborted}

    def status(self) -> dict:
        return {
            t: {"phase": st.phase, "seq": st.seq, "votes": st.votes}
            for t, st in self.txns.items()
        }
