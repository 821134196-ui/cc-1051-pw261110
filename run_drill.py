#!/usr/bin/env python3
"""端到端演练：双分片事务 + 反向索引查询 + 崩溃恢复。

场景 A：正常双分片事务，副本允许滞后并自报可读水位
场景 B：协调者发出 COMMIT 后只收到一个确认便退出；读者按令牌查询被拒；
        分片重启演示未决持久性；协调者恢复补齐后查询可见
场景 C：协调者在投票后死亡（无决策），分片通过同伴取证解决未决；
        同伴也不可达时明确报告“暂不可查”
场景 D：参与者投票 NO 的中止路径
"""
from __future__ import annotations

import json
import os
import tempfile

from twoshard_drill.coordinator import Coordinator
from twoshard_drill.network import Network, RpcTimeout
from twoshard_drill.reader import ReadReplica
from twoshard_drill.shard import InDoubtBlocked, Shard

COORD = "coordinator"
SHARD_A = "shard_A_forward"
SHARD_B = "shard_B_reverse"
REPLICA = "reverse_read_replica"


# ----------------------------- 输出辅助 -----------------------------
def hr(title: str) -> None:
    print("\n" + "=" * 74)
    print(f"  {title}")
    print("=" * 74)


def step(text: str) -> None:
    print(f"\n── {text}")


def show(label: str, obj) -> None:
    print(f"  {label}: {json.dumps(obj, ensure_ascii=False)}")


def check(cond: bool, text: str) -> None:
    mark = "PASS" if cond else "FAIL"
    print(f"  [{mark}] {text}")
    if not cond:
        raise AssertionError(text)


def safe_state(net: Network, src: str, dst: str) -> dict:
    try:
        return net.call(src, dst, "GET_STATE", {"all": True})
    except RpcTimeout as exc:
        return {"unreachable": str(exc)}


def put_ops(key: str, value: str, rev_key: str) -> dict:
    # A：正向记录 key -> value；B：反向索引 rev_key -> 正向键 key（target）
    return {
        SHARD_A: {"kind": "PUT", "key": key, "value": value},
        SHARD_B: {"kind": "PUT", "key": rev_key, "target": key, "rev_key": rev_key},
    }


# ----------------------------- 场景 A -----------------------------
def scenario_a(net: Network, datadir: str) -> None:
    hr("场景 A：正常双分片事务 + 滞后副本的可读水位")
    coord = Coordinator(COORD, datadir, net, [SHARD_A, SHARD_B])
    shard_a = Shard(SHARD_A, datadir, net)
    shard_b = Shard(SHARD_B, datadir, net)
    for node in (coord, shard_a, shard_b):
        net.register(node)
    replica = ReadReplica(REPLICA, net, SHARD_A, SHARD_B)
    # 副本作为 RPC 发起端点注册（无 handle 逻辑，回复按 corr_id 直达 future）
    net.register(replica)

    step("T1：正向记录 user:42 -> alice 落 A；反向索引 email:alice@x -> user:42 落 B")
    coord.begin_txn("T1", put_ops("user:42", "alice", "email:alice@x"))
    show("prepare", coord.run_prepare("T1"))
    show("commit ", coord.run_commit("T1"))

    step("T2：第二次提交 user:43 -> bob / email:bob@x -> user:43")
    coord.begin_txn("T2", put_ops("user:43", "bob", "email:bob@x"))
    show("prepare", coord.run_prepare("T2"))
    show("commit ", coord.run_commit("T2"))

    step("副本尚未刷新：按令牌 seq=1 查询必须拒绝（不知道自己能服务到哪）")
    r = replica.read("email:alice@x", token_seq=1)
    show("read(seq=1)", r)
    check(r["ok"] is False, "未观测的副本拒绝查询并说明原因")

    step("副本只做一轮观测，确认水位 = min(A, B) = 2，两条反向关系都可查")
    show("refresh", replica.refresh())
    check(replica.safe_watermark() == 2, "可读水位为两个分片持久化提交的最小值")
    r1 = replica.read("email:alice@x", token_seq=1)
    r2 = replica.read("email:bob@x", token_seq=2)
    show("read(seq=1)", r1)
    show("read(seq=2)", r2)
    check(r1["ok"] and r1["key"] == "user:42", "按令牌 1 查到反向关系 user:42")
    check(r2["ok"] and r2["key"] == "user:43", "按令牌 2 查到反向关系 user:43")

    step("超前令牌 seq=3 必须拒绝：任何分片都没有该提交，不能推定完成")
    r3 = replica.read("email:nobody@x", token_seq=3)
    show("read(seq=3)", r3)
    check(r3["ok"] is False and "无从推定" in r3["report"]["reason"], "超前令牌被拒并给出原因")

    step("正向分片 A 上的实际记录")
    show("shard_A.store", shard_a.store)
    show("shard_B.store", shard_b.store)


# ----------------------------- 场景 B -----------------------------
def scenario_b(net: Network, datadir: str) -> tuple[Coordinator, Shard, Shard]:
    hr("场景 B：COMMIT 只到达一个分片，协调者收到一个确认即退出")
    coord = Coordinator(COORD, datadir, net, [SHARD_A, SHARD_B], exit_after_first_ack=True)
    shard_a = Shard(SHARD_A, datadir, net)
    shard_b = Shard(SHARD_B, datadir, net)
    for node in (coord, shard_a, shard_b):
        net.register(node)
    replica = ReadReplica(REPLICA, net, SHARD_A, SHARD_B)
    net.register(replica)

    step("T3 两分片都 PREPARED（投票阶段正常）")
    coord.begin_txn("T3", put_ops("user:77", "carol", "email:carol@x"))
    show("prepare", coord.run_prepare("T3"))
    check(coord.txns["T3"].phase == "PREPARING", "T3 完成投票，等待全局决策")

    step("注入黑洞：丢弃所有发给 B 的 COMMIT；协调者收到 A 的确认后立即退出")
    net.drop_next(lambda e: e.type == "COMMIT" and e.dst == SHARD_B)
    result = coord.run_commit("T3")
    show("commit", result)
    token = result["seq"]
    check(result["outcome"] == "COORDINATOR_EXITED_AFTER_ONE_ACK", "协调者只收到一个确认便退出")
    check(COORD in net.dead, "协调者进程已死亡")

    step("现场快照：A=COMMITTED(seq=%d)，B=PREPARED（未决）；协调者决策日志已 fsync" % token)
    show("A 状态", safe_state(net, REPLICA, SHARD_A))
    show("B 状态", safe_state(net, REPLICA, SHARD_B))
    check(safe_state(net, REPLICA, SHARD_A)["commit_watermark"] == token, f"A 已持久化提交 seq={token}")
    check(safe_state(net, REPLICA, SHARD_B)["prepared"] == ["T3"], "B 仍是 PREPARED 未决")

    step(f"读者按提交令牌 seq={token} 查反向关系：必须报暂不可查")
    show("refresh", replica.refresh())
    r = replica.read("email:carol@x", token_seq=token)
    show(f"read(seq={token})", r)
    check(r["ok"] is False, "单边已提交时查询被拒绝")
    check("不能仅凭单边记录推定全局完成" in r["report"]["reason"], "报告说明为何不能凭 A 的记录推定完成")
    check(replica.safe_watermark() == token - 1, f"可读水位停在前一次提交 {token - 1}（B 未持久化 T3）")

    step("B 分片崩溃再重启：WAL 回放后 T3 仍是 PREPARED，未决状态跨进程存活")
    net.kill(SHARD_B)
    shard_b_restarted = Shard(SHARD_B, datadir, net)
    net.register(shard_b_restarted)  # 同名注册 = 重启，WAL 自动回放
    show("B 重启后状态", safe_state(net, REPLICA, SHARD_B))
    check(safe_state(net, REPLICA, SHARD_B)["prepared"] == ["T3"], "重启后未决事务仍在（持久性）")

    step("协调者重启：回放事务日志，重发 COMMIT 补齐 B（幂等，A 收到重复 COMMIT）")
    coord_restarted = Coordinator(COORD, datadir, net, [SHARD_A, SHARD_B])
    net.register(coord_restarted)
    show("recover", coord_restarted.recover())
    show("A 状态", safe_state(net, REPLICA, SHARD_A))
    show("B 状态", safe_state(net, REPLICA, SHARD_B))
    check("T3" in safe_state(net, REPLICA, SHARD_B)["committed"], "B 补提交完成")

    step(f"网络恢复后副本重新观测：水位推进到 {token}，按令牌查询成功")
    net.heal_all()
    show("refresh", replica.refresh())
    r = replica.read("email:carol@x", token_seq=token)
    show(f"read(seq={token})", r)
    check(r["ok"] and r["key"] == "user:77", "恢复后反向关系可查")
    return coord_restarted, shard_a, shard_b_restarted


# ----------------------------- 场景 C -----------------------------
def scenario_c(net: Network, datadir: str) -> None:
    hr("场景 C：协调者死亡后的未决恢复——阻断报告 / 协调者中止 / 同伴取证提交")
    shard_a = Shard(SHARD_A, datadir, net)
    shard_b = Shard(SHARD_B, datadir, net)
    coord = Coordinator(COORD, datadir, net, [SHARD_A, SHARD_B])
    for node in (coord, shard_a, shard_b):
        net.register(node)
    replica = ReadReplica(REPLICA, net, SHARD_A, SHARD_B)
    net.register(replica)

    # ---------- C1：无决策证据，必须阻断，再由新协调者补 ABORT ----------
    step("C1-T4 完成投票；协调者在写 COMMITTING 决策日志之前崩溃（无全局决策）")
    coord.begin_txn("T4", put_ops("user:88", "dave", "email:dave@x"))
    show("prepare", coord.run_prepare("T4"))
    net.kill(COORD)
    check(
        all(r["event"] != "COMMITTING" for r in coord.tlog.all() if r["txn"] == "T4"),
        "不存在 T4 的全局提交决策记录",
    )

    step("隔离 A 后让 B 崩溃重启：B 上 T4 为 PREPARED，协调者与同伴 A 都不可达")
    net.partition(SHARD_B, SHARD_A)
    net.kill(SHARD_B)
    shard_b = Shard(SHARD_B, datadir, net)
    net.register(shard_b)
    try:
        shard_b.resolve_indoubt(COORD, SHARD_A)
        raise AssertionError("应当阻断而不是擅自决定")
    except InDoubtBlocked as blocked:
        show("恢复程序报告", blocked.report)
        check("暂不可查" in blocked.report["why"], "无决策证据时明确报告暂不可查")

    step("恢复网络但协调者仍死：B 向 A 取证，A 同为 PREPARED，依旧没有决策证据")
    net.heal_all()
    try:
        shard_b.resolve_indoubt(COORD, SHARD_A)
        raise AssertionError("同伴同为 PREPARED 时不能推定任何结果")
    except InDoubtBlocked as blocked:
        show("恢复程序报告", blocked.report)

    step("新协调者上线：日志只有 BEGIN（投票期未决），按中止处理并广播 ABORT")
    coord_new = Coordinator(COORD, datadir, net, [SHARD_A, SHARD_B])
    net.register(coord_new)
    show("recover", coord_new.recover())
    show("A 状态", safe_state(net, REPLICA, SHARD_A))
    show("B 状态", safe_state(net, REPLICA, SHARD_B))
    check("T4" in safe_state(net, REPLICA, SHARD_B)["aborted"], "B 已依据协调者决策中止 T4")
    # 幂等：未决列表已空，再次恢复立即返回空报告
    check(shard_b.resolve_indoubt(COORD, SHARD_A) == [], "无未决事务时恢复为空操作")

    # ---------- C2：协调者死亡，但 A 已 COMMITTED，B 凭同伴证据补提交 ----------
    step("C2-T6：新协调者带崩溃注入，COMMIT 只送达 A 后死亡（决策日志已持久）")
    coord_exit = Coordinator(COORD, datadir, net, [SHARD_A, SHARD_B],
                             exit_after_first_ack=True)
    net.register(coord_exit)
    coord_exit.begin_txn("T6", put_ops("user:91", "frank", "email:frank@x"))
    show("prepare", coord_exit.run_prepare("T6"))
    net.drop_next(lambda e: e.type == "COMMIT" and e.dst == SHARD_B)
    commit_result = coord_exit.run_commit("T6")
    token6 = commit_result["seq"]
    show("commit", commit_result)
    check(COORD in net.dead, "协调者再次死亡，B 停在 PREPARED")
    show("A 状态", safe_state(net, REPLICA, SHARD_A))
    show("B 状态", safe_state(net, REPLICA, SHARD_B))
    check(safe_state(net, REPLICA, SHARD_B)["prepared"] == ["T6"], "B 上 T6 未决")

    step("B 崩溃重启后做未决恢复：协调者不可达，但 A 上有 COMMITTED 决策证据")
    net.kill(SHARD_B)
    shard_b = Shard(SHARD_B, datadir, net)
    net.register(shard_b)
    reports = shard_b.resolve_indoubt(COORD, SHARD_A)
    show("B.resolve_indoubt", reports)
    check(reports == [{"txn": "T6", "decision": "COMMIT", "evidence": "peer"}],
          "B 仅凭同伴的 COMMITTED 证据补提交（2PC 中该状态蕴含全局决策）")
    show("B 状态", safe_state(net, REPLICA, SHARD_B))
    check(safe_state(net, REPLICA, SHARD_B)["commit_watermark"] == token6,
          f"B 补提交后水位推进到 {token6}")

    step("副本观测：两个分片水位齐平，T6 的反向关系按令牌可查；T4 中止不产生令牌")
    show("refresh", replica.refresh())
    r = replica.read("email:frank@x", token_seq=token6)
    show(f"read(seq={token6})", r)
    check(r["ok"] and r["key"] == "user:91", "同伴取证恢复后反向关系可查")


# ----------------------------- 场景 D -----------------------------
def scenario_d(net: Network, datadir: str) -> None:
    hr("场景 D：参与者投票 NO，事务全局中止")
    coord = Coordinator(COORD, datadir, net, [SHARD_A, SHARD_B])
    shard_a = Shard(SHARD_A, datadir, net)
    # B 模拟拒绝写入（如反向键冲突 / 校验失败）
    shard_b = Shard(SHARD_B, datadir, net, vote_override="NO: 反向键冲突模拟")
    for node in (coord, shard_a, shard_b):
        net.register(node)
    replica = ReadReplica(REPLICA, net, SHARD_A, SHARD_B)
    net.register(replica)

    step("T5：A 投 YES，B 投 NO")
    coord.begin_txn("T5", put_ops("user:99", "erin", "email:erin@x"))
    show("prepare", coord.run_prepare("T5"))
    show("协调者状态", coord.status()["T5"])
    check(coord.txns["T5"].phase == "ABORTED", "协调者决定全局中止")

    step("两个分片都留下 ABORTED 记录，没有任何 COMMITTED，也不会分配提交序号")
    show("A 状态", safe_state(net, REPLICA, SHARD_A))
    show("B 状态", safe_state(net, REPLICA, SHARD_B))
    check("T5" in safe_state(net, REPLICA, SHARD_A)["aborted"], "A 已中止")
    check("T5" in safe_state(net, REPLICA, SHARD_B)["aborted"], "B 已中止")
    check(safe_state(net, REPLICA, SHARD_A)["commit_watermark"] == 4,
          "中止不产生提交序号，水位不前进")


# ----------------------------- 主入口 -----------------------------
def main() -> None:
    datadir = tempfile.mkdtemp(prefix="twoshard-", dir="/workspace")
    print(f"持久化目录（真实 fsync WAL，可事后检查）：{datadir}")

    scenario_a(Network(), datadir)
    scenario_b(Network(), datadir)
    scenario_c(Network(), datadir)
    scenario_d(Network(), datadir)

    hr("落盘证据：各节点 WAL / 事务日志全文")
    for fname in sorted(os.listdir(datadir)):
        path = os.path.join(datadir, fname)
        print(f"\n--- {fname} ---")
        with open(path, encoding="utf-8") as fh:
            for line in fh:
                print("  " + line.rstrip())

    hr("全部断言通过")
    print(f"\n数据目录保留在：{datadir}（重跑会创建新目录，旧目录可手动删除）")


if __name__ == "__main__":
    main()
