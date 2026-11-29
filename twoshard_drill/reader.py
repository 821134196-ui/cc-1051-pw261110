"""反向索引只读副本。

允许滞后，但必须能明确说明自己“能提供到哪一次提交的结果”：
- refresh() 同时从两个分片拉取已提交 seq 与 B 的增量变更；
- 可读水位 safe_watermark = min(两个分片各自的持久化提交 seq)，
  因为只有两个分片都已持久化的提交，其正向记录与反向索引才同时可见；
- read(token) 严格按提交令牌校验：令牌高于水位一律拒绝，并给出结构化原因，
  绝不根据 B 分片上的单边记录推定全局完成。
"""
from __future__ import annotations

from dataclasses import dataclass, field

from .network import Network, RpcTimeout


@dataclass
class ReadReplica:
    name: str
    net: Network
    shard_a: str
    shard_b: str
    last_seq: int = 0
    rev_index: dict[str, str] = field(default_factory=dict)
    # 最近一次 refresh 观察到的两个分片水位与未决事务
    observed: dict = field(default_factory=dict)

    def refresh(self) -> dict:
        """一轮观测：两个分片的提交水位 + B 的增量反向索引。任一不可达则本轮失败。"""
        try:
            a = self.net.call(self.name, self.shard_a, "GET_STATE", {"all": True})
            b = self.net.call(self.name, self.shard_b, "GET_STATE", {"all": True})
            changes = self.net.call(
                self.name, self.shard_b, "GET_CHANGES", {"since": self.last_seq}
            )
        except RpcTimeout as exc:
            return {"ok": False, "reason": f"观测轮失败（分片不可达）：{exc}"}

        for ch in changes["changes"]:
            self.rev_index[ch["rev_key"]] = ch["key"]
            self.last_seq = max(self.last_seq, ch["seq"])

        self.observed = {
            "A_watermark": a.get("commit_watermark", 0),
            "B_watermark": b.get("commit_watermark", 0),
            "A_prepared": a.get("prepared", []),
            "B_prepared": b.get("prepared", []),
            "replica_applied_seq": self.last_seq,
        }
        return {"ok": True, **self.observed, "safe_watermark": self.safe_watermark()}

    def safe_watermark(self) -> int:
        """全局可读水位：两个分片持久化提交水位的最小值。"""
        if not self.observed:
            return 0
        return min(self.observed["A_watermark"], self.observed["B_watermark"])

    def queryable(self, token_seq: int) -> dict:
        """判断提交令牌当前是否可查，返回结构化结论（含“为什么不能推定”的说明）。"""
        if not self.observed:
            return {
                "ok": False,
                "reason": "副本尚未完成任何一轮观测，不知道分片状态，暂不可查。",
            }
        wm = self.safe_watermark()
        if token_seq <= wm:
            return {"ok": True, "safe_watermark": wm}

        # 令牌高于水位：区分滞后 / 单边已提交 / 未决 三种情况分别说明
        a_wm, b_wm = self.observed["A_watermark"], self.observed["B_watermark"]
        prepared = self.observed["A_prepared"] + self.observed["B_prepared"]
        if token_seq > max(a_wm, b_wm):
            why = (
                f"提交令牌 seq={token_seq} 高于两个分片的任何持久化提交"
                f"（A={a_wm}, B={b_wm}），该事务在任何分片上都没有提交证据，"
                "无从推定全局完成。"
            )
        elif a_wm != b_wm or self.last_seq < token_seq:
            lagging = []
            if a_wm < token_seq:
                lagging.append(f"A 仅到 {a_wm}")
            if b_wm < token_seq:
                lagging.append(f"B 仅到 {b_wm}")
            if self.last_seq < token_seq:
                lagging.append(f"副本自身只应用到 {self.last_seq}")
            why = (
                f"提交令牌 seq={token_seq} 暂不可查：{'，'.join(lagging)}。"
                "反向索引查询要求两个分片都已持久化该提交（可读水位取两者最小值 "
                f"{wm}）。不能仅凭单边记录推定全局完成：单个分片上的 COMMITTED "
                "记录只能证明协调者做出过全局提交决策，不能证明另一个分片也已落盘——"
                "另一边可能仍处于 PREPARED 未决或 COMMIT 消息尚未到达，因此在水位"
                "追平之前不得给出该令牌的查询结果。"
            )
        else:
            why = (
                f"提交令牌 seq={token_seq} 存在未决事务（{prepared}），"
                "PREPARED 只是参与者的本地意向，既可能提交也可能中止，"
                "在拿到全局决策证据前不得按已提交处理。"
            )
        return {
            "ok": False,
            "token_seq": token_seq,
            "safe_watermark": wm,
            "observed": dict(self.observed),
            "reason": why,
        }

    def read(self, rev_key: str, token_seq: int, wait_rounds: int = 0) -> dict:
        """按提交令牌查询反向关系。wait_rounds>0 时自动 refresh 等待可见。"""
        last = None
        for i in range(wait_rounds + 1):
            if i > 0:
                self.refresh()
            verdict = self.queryable(token_seq)
            last = verdict
            if verdict["ok"]:
                return {
                    "ok": True,
                    "rev_key": rev_key,
                    "key": self.rev_index.get(rev_key),
                    "token_seq": token_seq,
                    "served_at_watermark": self.safe_watermark(),
                }
        return {"ok": False, "rev_key": rev_key, "token_seq": token_seq, "report": last}
