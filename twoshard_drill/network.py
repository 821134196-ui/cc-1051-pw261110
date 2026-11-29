"""确定性的进程内消息总线。

- 所有节点单线程驱动，tick() 一轮投递当前所有收件箱消息，顺序确定可复现；
- 支持节点崩溃（kill / 重新 register 同名节点模拟重启）；
- 支持有向网络分区与一次性丢包规则（用于精确制造“COMMIT 只到达一个分片”）；
- call() 提供带 corr_id 的请求/响应 RPC，超时抛 RpcTimeout。
"""
from __future__ import annotations

import uuid
from dataclasses import dataclass, field
from typing import Any, Callable


@dataclass
class Envelope:
    src: str
    dst: str
    type: str
    payload: dict = field(default_factory=dict)
    txn: str | None = None
    corr_id: str | None = None
    is_reply: bool = False

    def reply(self, net: "Network", rtype: str, rpayload: dict | None = None) -> None:
        net.send(
            Envelope(
                src=self.dst,
                dst=self.src,
                type=rtype,
                payload=rpayload or {},
                txn=self.txn,
                corr_id=self.corr_id,
                is_reply=True,
            )
        )


class RpcTimeout(Exception):
    """RPC 在限定轮次内没有收到响应（对端崩溃或网络分区）。"""


class Network:
    def __init__(self) -> None:
        self.nodes: dict[str, Any] = {}
        self.inboxes: dict[str, list[Envelope]] = {}
        self.dead: set[str] = set()
        self.blocked: set[tuple[str, str]] = set()
        # 元素为 [谓词, 是否一次性]
        self.drop_rules: list[list[Any]] = []
        self.dropped: list[Envelope] = []
        self._futures: dict[str, dict] = {}

    def register(self, node: Any) -> None:
        """注册节点；同名重新注册即模拟进程重启（死亡标记清除）。"""
        self.nodes[node.name] = node
        self.inboxes.setdefault(node.name, [])
        self.dead.discard(node.name)

    def kill(self, name: str) -> None:
        self.dead.add(name)

    def partition(self, a: str, b: str) -> None:
        self.blocked.add((a, b))
        self.blocked.add((b, a))

    def heal_all(self) -> None:
        self.blocked.clear()
        self.drop_rules.clear()

    def drop_next(self, predicate: Callable[[Envelope], bool]) -> None:
        """下一条满足谓词的消息直接丢弃（一次性规则）。"""
        self.drop_rules.append([predicate, True])

    def send(self, env: Envelope) -> None:
        if env.src in self.dead or env.dst in self.dead:
            self.dropped.append(env)
            return
        if (env.src, env.dst) in self.blocked:
            self.dropped.append(env)
            return
        for rule in self.drop_rules[:]:
            predicate, one_shot = rule
            if predicate(env):
                self.dropped.append(env)
                if one_shot:
                    self.drop_rules.remove(rule)
                return
        self.inboxes.setdefault(env.dst, []).append(env)

    def tick(self) -> int:
        """投递一轮消息，返回本轮处理的消息数。"""
        snapshot = {dst: list(queue) for dst, queue in self.inboxes.items()}
        for queue in self.inboxes.values():
            queue.clear()
        delivered = 0
        for dst, queue in snapshot.items():
            for env in queue:
                # 节点可能在本轮处理消息的过程中崩溃
                if dst in self.dead:
                    self.dropped.append(env)
                    continue
                # RPC 响应（reply() 发出、且能命中等待中的 future）直接兑现，
                # 不交给节点 handle——否则两个真实节点互调时，响应会被对端当成
                # 未知请求分发（如 STATE 回到发起方触发 KeyError）。
                is_rpc_reply = (
                    env.is_reply
                    and env.corr_id is not None
                    and env.corr_id in self._futures
                )
                if is_rpc_reply:
                    self._futures.pop(env.corr_id)["reply"] = env.payload
                    delivered += 1
                    continue

                dst_node = self.nodes.get(dst)
                if dst_node is not None and hasattr(dst_node, "handle"):
                    dst_node.handle(env, self)
                delivered += 1
        return delivered

    def run_until_idle(self, max_ticks: int = 100) -> None:
        for _ in range(max_ticks):
            if self.tick() == 0:
                return
        raise RuntimeError("消息总线在限定轮次内未空闲，可能存在消息循环")

    def call(
        self,
        src: str,
        dst: str,
        mtype: str,
        payload: dict | None = None,
        txn: str | None = None,
        timeout: int = 20,
    ) -> dict:
        corr = uuid.uuid4().hex
        future: dict = {}
        self._futures[corr] = future
        self.send(Envelope(src, dst, mtype, payload or {}, txn, corr))
        for _ in range(timeout):
            self.tick()
            if "reply" in future:
                return future["reply"]
        self._futures.pop(corr, None)
        raise RpcTimeout(f"RPC 超时：{src} -> {dst} 的 {mtype} 无响应")
