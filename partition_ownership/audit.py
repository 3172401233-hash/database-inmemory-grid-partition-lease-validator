"""Conflict detection and recovery-order planning.

The state machine decides *legality* slice by slice; this module turns the
resulting audit trail into the three reportable outputs requested by the
task:

* ``conflicting_writes``  - fork / stale-fence / misroute incidents;
* ``wrong_owner_writes``  - the flat per-write audit list (on the result);
* ``recovery_order``      - an ordered, evidence-driven remediation plan.
"""

from __future__ import annotations

from collections import defaultdict
from typing import Dict, List, Optional, Sequence

from .models import (
    ConflictFinding,
    ConflictKind,
    PartitionState,
    RecoveryCode,
    RecoveryStep,
    Transition,
    Violation,
    WriteAudit,
)


# Canonical safety ordering of recovery actions.  Every scenario plan is a
# subsequence of this order; tests assert the relative ordering.
RECOVERY_ORDER = [
    RecoveryCode.OBSERVE_FAULT,
    RecoveryCode.FREEZE_WRITE_PATH,
    RecoveryCode.WAIT_LEASE_EXPIRY,
    RecoveryCode.FENCE_OLD_OWNER,
    RecoveryCode.PROMOTE_BACKUP,
    RecoveryCode.REJECT_STALE_WRITES,
    RecoveryCode.QUARANTINE_ROGUE_WRITES,
    RecoveryCode.RECONCILE_VERSION,
    RecoveryCode.REBUILD_OLD_OWNER_AS_BACKUP,
    RecoveryCode.UPDATE_CLIENT_ROUTING,
    RecoveryCode.RESUME_WRITES,
]

_TITLES = {
    RecoveryCode.OBSERVE_FAULT: "观测并确认故障",
    RecoveryCode.FREEZE_WRITE_PATH: "冻结写入路径",
    RecoveryCode.WAIT_LEASE_EXPIRY: "等待旧 lease 到期",
    RecoveryCode.FENCE_OLD_OWNER: "用新 epoch 隔离旧主",
    RecoveryCode.PROMOTE_BACKUP: "提升 backup 为新 owner",
    RecoveryCode.REJECT_STALE_WRITES: "拒绝旧版本/旧 epoch 写",
    RecoveryCode.QUARANTINE_ROGUE_WRITES: "隔离错误 owner 分支写",
    RecoveryCode.RECONCILE_VERSION: "对账并合并数据版本",
    RecoveryCode.REBUILD_OLD_OWNER_AS_BACKUP: "旧主降级为 backup 并追日志",
    RecoveryCode.UPDATE_CLIENT_ROUTING: "刷新客户端路由与 epoch",
    RecoveryCode.RESUME_WRITES: "恢复客户端写入",
}


def detect_conflicts(
    states: Dict[str, PartitionState],
    audits: Sequence[WriteAudit],
) -> List[ConflictFinding]:
    """Group write audits into conflict incidents per partition."""
    findings: List[ConflictFinding] = []
    by_partition: Dict[str, List[WriteAudit]] = defaultdict(list)
    for audit in audits:
        by_partition[audit.write.partition].append(audit)

    for partition in sorted(by_partition):
        partition_audits = by_partition[partition]

        # 1) Causal fork: writes sharing the same client base_version but
        #    landing on different routed nodes => dual-master split brain.
        base_groups: Dict[Optional[int], List[WriteAudit]] = defaultdict(list)
        for audit in partition_audits:
            if audit.write.base_version is not None:
                base_groups[audit.write.base_version].append(audit)

        for base_version in sorted(
            (b for b in base_groups if b is not None),
            key=lambda value: int(value),
        ):
            group = base_groups[base_version]
            nodes = sorted({item.write.routed_node for item in group})
            if len(nodes) < 2:
                continue
            branches: Dict[str, List[str]] = defaultdict(list)
            legal_ids: List[str] = []
            for item in group:
                branches[item.write.routed_node].append(item.write.write_id)
                if item.legal:
                    legal_ids.append(item.write.write_id)
            findings.append(
                ConflictFinding(
                    kind=ConflictKind.SPLIT_BRAIN_FORK.value,
                    partition=partition,
                    title=(
                        "分区 %s 在 base_version=%s 上发生双主分叉"
                        % (partition, base_version)
                    ),
                    write_ids=[item.write.write_id for item in group],
                    nodes=nodes,
                    detail={
                        "base_version": base_version,
                        "branches": dict(branches),
                        "canonical_write_ids": legal_ids,
                    },
                )
            )

        # 2) Stale writes carrying an epoch older than the current term.
        stale = [
            item
            for item in partition_audits
            if Violation.EPOCH_FENCED.value in item.violations
        ]
        if stale:
            detail = {}
            for item in stale:
                detail[item.write.write_id] = {
                    "tick": item.tick,
                    "node": item.write.routed_node,
                    "writer_epoch": item.write.epoch,
                    "current_epoch": item.legal_epoch,
                    "payload": item.write.payload,
                }
            findings.append(
                ConflictFinding(
                    kind=ConflictKind.STALE_FENCED_WRITE.value,
                    partition=partition,
                    title=(
                        "分区 %s 收到旧 lease epoch 的落后版本写"
                        % partition
                    ),
                    write_ids=[item.write.write_id for item in stale],
                    nodes=sorted({item.write.routed_node for item in stale}),
                    detail=detail,
                )
            )

        # 3) Writes routed to a node that is not the legal owner, but without
        #    an epoch mismatch (typical early-B-acceptance during migration).
        misrouted = [
            item
            for item in partition_audits
            if Violation.WRONG_OWNER.value in item.violations
            and Violation.EPOCH_FENCED.value not in item.violations
        ]
        if misrouted:
            findings.append(
                ConflictFinding(
                    kind=ConflictKind.MISROUTED_WRITE.value,
                    partition=partition,
                    title=(
                        "分区 %s 的写被路由到非合法 owner 节点" % partition
                    ),
                    write_ids=[item.write.write_id for item in misrouted],
                    nodes=sorted({item.write.routed_node for item in misrouted}),
                    detail={
                        item.write.write_id: {
                            "tick": item.tick,
                            "routed_node": item.write.routed_node,
                            "legal_node": item.legal_node,
                            "writer_epoch": item.write.epoch,
                            "legal_epoch": item.legal_epoch,
                        }
                        for item in misrouted
                    },
                )
            )

    return findings


def _transition_kinds(
    transitions: Sequence[Transition], partition: str
) -> List[Transition]:
    return [t for t in transitions if t.partition == partition]


def build_recovery_plan(
    states: Dict[str, PartitionState],
    audits: Sequence[WriteAudit],
    conflicts: Sequence[ConflictFinding],
    transitions: Sequence[Transition],
) -> List[RecoveryStep]:
    """Build the ordered recovery checklist for every faulty partition."""
    plan: List[RecoveryStep] = []
    order = 0

    for partition in sorted(states):
        state = states[partition]
        partition_audits = [a for a in audits if a.write.partition == partition]
        partition_conflicts = [c for c in conflicts if c.partition == partition]
        partition_transitions = _transition_kinds(transitions, partition)

        illegal = [a for a in partition_audits if not a.legal]
        has_fault = bool(
            illegal
            or partition_conflicts
            or state.renewal_failures
            or state.expiry_ticks
            or any(
                t.kind
                in (
                    "lease_renew_failed",
                    "lease_expired",
                    "migration_commit_failed",
                    "backup_promoted",
                    "migration_committed",
                )
                for t in partition_transitions
            )
        )
        if not has_fault:
            continue

        produced: List[RecoveryStep] = []

        def add(code: RecoveryCode, detail: str, refs: Optional[List[str]] = None) -> None:
            nonlocal order
            order += 1
            produced.append(
                RecoveryStep(
                    order=order,
                    code=code.value,
                    title=_TITLES[code],
                    detail=detail,
                    partition=partition,
                    refs=refs or [],
                )
            )

        stale_ids = [
            a.write.write_id
            for a in illegal
            if Violation.EPOCH_FENCED.value in a.violations
            or Violation.LEASE_EXPIRED.value in a.violations
        ]
        rogue_ids = [
            a.write.write_id
            for a in illegal
            if Violation.WRONG_OWNER.value in a.violations
        ]
        switch_transitions = [
            t
            for t in partition_transitions
            if t.kind in ("backup_promoted", "migration_committed")
        ]
        old_owners = sorted(
            {
                t.node
                for t in switch_transitions
                if t.node is not None and t.node != state.owner
            }
            | set(state.pending_fence.keys())
            | set(state.fenced_nodes)
        )
        canonical_chain = [
            "%s@v%s" % (a.write.write_id, a.assigned_version)
            for a in partition_audits
            if a.legal
        ]
        client_routes = sorted({r.client for r in state.route_updates})

        add(
            RecoveryCode.OBSERVE_FAULT,
            "汇总证据：续期失败 tick=%s，租约到期 tick=%s，冲突 %d 起，非法写 %d 条。"
            % (
                state.renewal_failures or "[]",
                state.expiry_ticks or "[]",
                len(partition_conflicts),
                len(illegal),
            ),
            refs=[c.write_ids[0] for c in partition_conflicts if c.write_ids],
        )

        add(
            RecoveryCode.FREEZE_WRITE_PATH,
            "将分区 %s 切到只读/恢复模式，拒绝新的客户端写，直到 ownership 与版本对账完成。"
            % partition,
        )

        if state.renewal_failures or state.expiry_ticks:
            add(
                RecoveryCode.WAIT_LEASE_EXPIRY,
                "确认旧 owner 的 lease 已到期（旧 expires_at=%s，到期 tick=%s）；"
                "在租约未到期且无法送达 fencing 时不得强制切换。"
                % (state.expired_lease_expires_at or "[]",
                   state.expiry_ticks or "[]"),
                refs=["tick:%d" % t for t in state.expiry_ticks],
            )

        if switch_transitions or state.pending_fence or state.fenced_nodes:
            epoch = state.epoch
            add(
                RecoveryCode.FENCE_OLD_OWNER,
                "用单调递增 lease epoch=%d 作为 fencing token 隔离旧主 %s；"
                "未送达的 fence 在网络恢复后补发（pending=%s）。"
                % (epoch, old_owners or "?", dict(state.pending_fence)),
                refs=old_owners,
            )

        if any(t.kind == "backup_promoted" for t in switch_transitions):
            add(
                RecoveryCode.PROMOTE_BACKUP,
                "提升 backup %s 为分区 %s 的唯一 owner，授予新 lease 与 epoch=%d；"
                "切换点之后只有该节点的写合法。"
                % (state.owner, partition, state.epoch),
                refs=[t.node or "" for t in switch_transitions if t.kind == "backup_promoted"],
            )

        if stale_ids:
            add(
                RecoveryCode.REJECT_STALE_WRITES,
                "丢弃/拒绝携带旧 epoch 或租约已过期的写：%s；它们不进入规范数据版本链。"
                % ", ".join(stale_ids),
                refs=stale_ids,
            )

        if rogue_ids:
            add(
                RecoveryCode.QUARANTINE_ROGUE_WRITES,
                "把错误 owner 节点上已落地的非法写 %s 移入隔离分支，"
                "禁止其版本号进入规范链。" % ", ".join(rogue_ids),
                refs=rogue_ids,
            )

        if partition_conflicts or illegal:
            add(
                RecoveryCode.RECONCILE_VERSION,
                "按合法提交链 %s 对账；对分叉写按 ownership/epoch 有效性取舍，"
                "业务上仍需要的写由客户端携带新 epoch 重试。"
                % (" -> ".join(canonical_chain) or "(空)"),
                refs=[wid for c in partition_conflicts for wid in c.write_ids],
            )

        if old_owners and switch_transitions:
            gaps = {
                node: state.backup_versions.get(node)
                for node in old_owners
                if node in state.backup_versions
            }
            add(
                RecoveryCode.REBUILD_OLD_OWNER_AS_BACKUP,
                "把旧主 %s 降级为 backup，从新 owner %s 流式追赶至 data_version=%d"
                "（已记录检查点=%s），追赶完成前不接收客户端路由。"
                % (old_owners, state.owner, state.data_version, gaps or "未知"),
                refs=old_owners,
            )

        if client_routes or switch_transitions:
            add(
                RecoveryCode.UPDATE_CLIENT_ROUTING,
                "向客户端 %s 下发新路由表：partition=%s owner=%s epoch=%d，"
                "并使旧缓存路由失效。"
                % (client_routes or "全部", partition, state.owner, state.epoch),
                refs=client_routes,
            )

        add(
            RecoveryCode.RESUME_WRITES,
            "对账与路由刷新完成后，解除冻结，允许客户端向 %s（epoch=%d）写入。"
            % (state.owner, state.epoch),
        )

        # Re-order produced steps according to the global safety sequence while
        # keeping the already-assigned display order values replaced below.
        rank = {code.value: index for index, code in enumerate(RECOVERY_ORDER)}
        produced.sort(key=lambda step: rank.get(step.code, len(rank)))
        for new_order, step in enumerate(produced, start=len(plan) + 1):
            step.order = new_order
        plan.extend(produced)

    return plan
