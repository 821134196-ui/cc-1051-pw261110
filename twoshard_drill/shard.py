"""参与者分片。

A 分片存正向记录 (key -> value)，B 分片存可查询的反向索引 (rev_key -> key)。
状态机：PREPARED -> COMMITTED | ABORTED，全部转换先 fsync 到 WAL 再应答。
崩溃重启时回放 WAL 重建内存状态；PREPARED 未决事务可向协调者或同伴分片取证。
"""
from __future__ import annotations

from .durable import DurableLog
from .network import Envelope, Network, RpcTimeout


class InDoubtBlocked(Exception):
    """同伴取证也无法决定未决事务：既没有决策证据，也联系不上协调者。"""

    def __init__(self, report: dict):
        super().__init__(report["why"])
        self.report = report


class Shard:
    def __init__(self, name: str, datadir: str, net: Network, vote_override: str | None = None):
        self.name = name
        self.net = net
        # vote_override 用于演示中止路径：强制该分片对 PREPARE 投 NO
        self.vote_override = vote_override
        self.wal = DurableLog(f"{datadir}/{name}.wal")
        self.txns: dict[str, dict] = {}
        self.store: dict[str, str] = {}
        self._replay()

    # ---------- 恢复：回放 WAL ----------
    def _replay(self) -> None:
        for rec in self.wal.all():
            t = rec["txn"]
            kind = rec["event"]
            if kind == "PREPARED":
                self.txns[t] = {
                    "state": "PREPARED",
                    "op": rec["op"],
                    "seq": rec.get("seq"),
                }
            elif kind == "COMMITTED":
                self._apply_committed(t, rec["op"], rec["seq"])
            elif kind == "ABORTED":
                self.txns[t] = {"state": "ABORTED", "op": rec["op"], "seq": None}

    def _apply_committed(self, t: str, op: dict, seq: int) -> None:
        if op["kind"] == "PUT":
            # 反向索引分片：值是 target（正向键）；普通正向分片：值是 value
            self.store[op["key"]] = op.get("target", op.get("value"))
        self.txns[t] = {"state": "COMMITTED", "op": op, "seq": seq}

    # ---------- 本分片已持久化的提交水位 ----------
    def durable_commit_watermark(self) -> int:
        seqs = [
            meta["seq"]
            for meta in self.txns.values()
            if meta["state"] == "COMMITTED" and meta.get("seq") is not None
        ]
        return max(seqs, default=0)

    # ---------- 消息处理 ----------
    def handle(self, env: Envelope, net: Network) -> None:
        {
            "PREPARE": self._on_prepare,
            "COMMIT": self._on_commit,
            "ABORT": self._on_abort,
            "GET_STATE": self._on_get_state,
            "GET_CHANGES": self._on_get_changes,
        }[env.type](env)

    def _on_prepare(self, env: Envelope) -> None:
        t = env.txn
        op = env.payload["op"]
        if t in self.txns:  # 幂等：重发 PREPARE
            state = self.txns[t]["state"]
            if state == "PREPARED":
                env.reply(self.net, "VOTE", {"vote": "YES"})
            else:
                env.reply(self.net, "VOTE", {"vote": "NO", "reason": f"本分片已处于 {state}"})
            return
        if self.vote_override:
            self.wal.append({"event": "ABORTED", "txn": t, "op": op, "reason": "投票 NO"})
            self.txns[t] = {"state": "ABORTED", "op": op, "seq": None}
            env.reply(self.net, "VOTE", {"vote": "NO", "reason": self.vote_override})
            return
        self.wal.append({"event": "PREPARED", "txn": t, "op": op})
        self.txns[t] = {"state": "PREPARED", "op": op, "seq": None}
        env.reply(self.net, "VOTE", {"vote": "YES"})

    def _on_commit(self, env: Envelope) -> None:
        env.reply(
            self.net,
            "COMMIT_ACK",
            self._commit(env.txn, env.payload["seq"]),
        )

    def _on_abort(self, env: Envelope) -> None:
        env.reply(self.net, "ABORT_ACK", self._abort(env.txn, env.payload.get("op")))

    def _commit(self, t: str, seq: int) -> dict:
        meta = self.txns.get(t)
        if meta is None:
            # 收到 COMMIT 却没有 PREPARED 痕迹：不能擅自提交
            return {"ok": False, "reason": "本分片无该事务的 PREPARED 记录，拒绝提交"}
        if meta["state"] == "COMMITTED":  # 幂等重发
            return {"ok": True, "duplicate": True}
        if meta["state"] == "ABORTED":
            return {"ok": False, "reason": "本分片已 ABORT，与 COMMIT 决策冲突"}
        self.wal.append({"event": "COMMITTED", "txn": t, "op": meta["op"], "seq": seq})
        self._apply_committed(t, meta["op"], seq)
        return {"ok": True}

    def _abort(self, t: str, op: dict | None = None) -> dict:
        meta = self.txns.get(t)
        if meta is not None and meta["state"] in ("ABORTED", "COMMITTED"):
            return {"ok": True, "duplicate": True}
        op = op or (meta["op"] if meta else {})
        self.wal.append({"event": "ABORTED", "txn": t, "op": op})
        self.txns[t] = {"state": "ABORTED", "op": op, "seq": None}
        return {"ok": True}

    def _on_get_state(self, env: Envelope) -> None:
        """两类查询：
        - payload.all=True：返回本分片整体提交水位与全部未决事务（副本观测用）；
        - 否则按 txn 返回单个事务状态（同伴取证 / 外部诊断用）。
        """
        if env.payload.get("all"):
            env.reply(
                self.net,
                "STATE",
                {
                    "commit_watermark": self.durable_commit_watermark(),
                    "prepared": [t for t, m in self.txns.items() if m["state"] == "PREPARED"],
                    "committed": [t for t, m in self.txns.items() if m["state"] == "COMMITTED"],
                    "aborted": [t for t, m in self.txns.items() if m["state"] == "ABORTED"],
                },
            )
            return
        meta = self.txns.get(env.txn)
        if meta is None:
            env.reply(self.net, "STATE", {"state": "UNKNOWN"})
        else:
            env.reply(
                self.net,
                "STATE",
                {"state": meta["state"], "seq": meta.get("seq")},
            )

    def _on_get_changes(self, env: Envelope) -> None:
        """反向索引副本增量拉取：返回 seq > since 的已提交变更。"""
        since = env.payload.get("since", 0)
        changes = []
        ordered = sorted(
            ((t, m) for t, m in self.txns.items() if m.get("seq")),
            key=lambda kv: kv[1]["seq"],
        )
        for _t, meta in ordered:
            if meta["state"] == "COMMITTED" and meta["seq"] > since:
                op = meta["op"]
                if op["kind"] == "PUT":
                    changes.append(
                        {
                            "seq": meta["seq"],
                            "key": op.get("target", op.get("value")),
                            "rev_key": op["rev_key"],
                        }
                    )
        env.reply(self.net, "CHANGES", {"changes": changes})

    # ---------- 崩溃重启后解决未决（PREPARED）事务 ----------
    def resolve_indoubt(self, coordinator_name: str, peer_name: str) -> list[dict]:
        """对所有 PREPARED 事务：先问协调者决策；不可达则向同伴取证。

        同伴已 COMMITTED 即构成全局提交决策的充分证据——2PC 中 COMMIT 只可能
        来自协调者，说明决策日志已持久化——可据此补提交。两边都拿不到决策
        证据时抛 InDoubtBlocked，明确报告“暂不可查”及原因，绝不凭单边的
        PREPARED/数据记录推定全局完成。
        """
        reports = []
        prepared = [t for t, m in self.txns.items() if m["state"] == "PREPARED"]
        for t in prepared:
            decision, seq = self._ask_coordinator(coordinator_name, t)
            evidence = "coordinator"
            if decision is None:
                decision, seq = self._ask_peer(peer_name, t)
                evidence = "peer"
            if decision is None:
                raise InDoubtBlocked(
                    {
                        "txn": t,
                        "shard": self.name,
                        "local_state": "PREPARED",
                        "why": (
                            f"分片 {self.name} 上事务 {t} 处于 PREPARED（未决）："
                            f"协调者 {coordinator_name} 不可达，同伴 {peer_name} "
                            "也没有 COMMITTED/ABORTED 决策证据。未决事务不能按提交"
                            "处理，因此该提交令牌暂不可查。"
                        ),
                    }
                )
            if decision == "COMMIT":
                self._commit(t, seq)
            else:
                self._abort(t)
            reports.append({"txn": t, "decision": decision, "evidence": evidence})
        return reports

    def _ask_coordinator(self, coordinator_name: str, t: str) -> tuple[str | None, int | None]:
        try:
            resp = self.net.call(self.name, coordinator_name, "GET_DECISION", {}, txn=t)
            return resp.get("decision"), resp.get("seq")
        except RpcTimeout:
            return None, None

    def _ask_peer(self, peer_name: str, t: str) -> tuple[str | None, int | None]:
        try:
            resp = self.net.call(self.name, peer_name, "GET_STATE", {}, txn=t)
        except RpcTimeout:
            return None, None
        state = resp.get("state")
        if state == "COMMITTED":
            return "COMMIT", resp.get("seq")
        if state == "ABORTED":
            return "ABORT", None
        return None, None  # UNKNOWN / 同为 PREPARED：没有决策证据
