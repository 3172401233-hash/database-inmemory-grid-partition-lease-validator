"""Runnable demo of the partition ownership state machine.

Run from the repository root::

    python3 -m partition_ownership.demo

The scenario is the prompt's story: A's lease has not expired yet, B has
already started accepting writes, and the recovered old A submits a stale
version.  **Every node is an in-process simulation.**
"""

from __future__ import annotations

from typing import List

from .machine import run_scenario
from .models import SimulationResult
from .scenarios import split_brain_trace


SIMULATION_NOTICE = (
    "模拟声明：本演示不连接任何真实内存网格/数据库/网络；"
    "A、B、协调器与客户端 c1/c2/c3 全部是进程内模拟节点，"
    "时间为离散整数时间片 tick。"
)


def build_demo_result() -> SimulationResult:
    configs, events = split_brain_trace()
    return run_scenario(configs, events)


def _render_slices(result: SimulationResult) -> List[str]:
    lines = ["", "== 每个时间片的合法写节点与数据版本 =="]
    for report in result.slices:
        legal = (
            "%s(epoch=%s)" % (report.legal_node, report.legal_epoch)
            if report.legal_node
            else "无合法写节点"
        )
        lines.append(
            "t=%-2d partition=%s phase=%-14s legal=%-14s "
            "lease_expires_at=%-3s data_version=%d"
            % (
                report.tick,
                report.partition,
                report.phase,
                legal,
                report.lease_expires_at,
                report.data_version,
            )
        )
        for audit in report.writes:
            write = audit.write
            if audit.legal:
                outcome = "ACCEPTED -> canonical v%s" % audit.assigned_version
            else:
                outcome = "REJECTED [%s]" % ",".join(audit.violations)
            lines.append(
                "      write %-3s client=%-3s route=%s epoch=%d base=%s "
                "payload=%-22s %s"
                % (
                    write.write_id,
                    write.client,
                    write.routed_node,
                    write.epoch,
                    write.base_version,
                    write.payload,
                    outcome,
                )
            )
        for note in report.notes:
            lines.append("      note: %s" % note)
    return lines


def _render_conflicts(result: SimulationResult) -> List[str]:
    lines = ["", "== 冲突写 (conflicting_writes) =="]
    if not result.conflicting_writes:
        lines.append("(none)")
        return lines
    for index, conflict in enumerate(result.conflicting_writes, start=1):
        lines.append(
            "%d. [%s] %s | writes=%s nodes=%s"
            % (
                index,
                conflict.kind,
                conflict.title,
                ", ".join(conflict.write_ids),
                ", ".join(conflict.nodes),
            )
        )
        if conflict.kind == "SPLIT_BRAIN_FORK":
            branches = conflict.detail.get("branches", {})
            branch_text = " ; ".join(
                "%s -> %s" % (node, ",".join(ids))
                for node, ids in sorted(branches.items())
            )
            lines.append("      base_version=%s branches: %s"
                         % (conflict.detail.get("base_version"), branch_text))
        elif conflict.kind == "STALE_FENCED_WRITE":
            for write_id, info in conflict.detail.items():
                lines.append(
                    "      %s: t=%s node=%s writer_epoch=%s current_epoch=%s"
                    % (
                        write_id,
                        info["tick"],
                        info["node"],
                        info["writer_epoch"],
                        info["current_epoch"],
                    )
                )
    return lines


def _render_wrong_owner(result: SimulationResult) -> List[str]:
    lines = ["", "== 错误 owner 写 (wrong_owner_writes) =="]
    wrong = result.wrong_owner_writes()
    if not wrong:
        lines.append("(none)")
        return lines
    for audit in wrong:
        write = audit.write
        lines.append(
            "%s @t=%s routed=%s(epoch=%d) but legal=%s(epoch=%s) "
            "violations=[%s]"
            % (
                write.write_id,
                audit.tick,
                write.routed_node,
                write.epoch,
                audit.legal_node,
                audit.legal_epoch,
                ",".join(audit.violations),
            )
        )
    return lines


def _render_recovery(result: SimulationResult) -> List[str]:
    lines = ["", "== 恢复顺序 (recovery_order) =="]
    if not result.recovery_order:
        lines.append("(no recovery needed)")
        return lines
    for step in result.recovery_order:
        lines.append(
            "%2d. [%-38s] %s" % (step.order, step.code, step.title)
        )
        lines.append("     %s" % step.detail)
    return lines


def render_text(result: SimulationResult) -> str:
    lines = [
        "内存网格分区 Ownership 状态机演示（Python 3.8.2 兼容）",
        SIMULATION_NOTICE,
        "split_brain_trace: A 租约未过期时 B 提前接受写，A 恢复后提交落后版本",
    ]
    lines.extend(_render_slices(result))
    lines.extend(_render_conflicts(result))
    lines.extend(_render_wrong_owner(result))
    lines.extend(_render_recovery(result))
    lines.append("")
    lines.append(
        "结论：规范数据版本链为 %s；双主分叉=%s，双主节点=%s。"
        % (
            " -> ".join(
                "%s@v%s" % (a.write.write_id, a.assigned_version)
                for a in result.accepted_writes()
            ),
            result.has_split_brain("P"),
            result.split_brain_nodes("P"),
        )
    )
    return "\n".join(lines)


def main() -> None:
    print(render_text(build_demo_result()))


if __name__ == "__main__":
    main()
