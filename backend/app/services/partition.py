"""分组路由领域服务：登记队列/分组键/消费组别，并把并行上限同步到投递队列。

启用分组时按「队列 + 分组键」写入投递队列的分组路由；改组只替换该键的
消费组别与上限，其余键的路由和进行中的占用保持不变。撤回记录时如果该键
仍属于本次登记的消费组别，才撤下投递队列里的路由。
"""
from __future__ import annotations

from typing import Any

from app.dispatch_feature import register_partition_route, withdraw_partition_route
from app.services.base import BaseModuleService
from app.store import store


class PartitionService(BaseModuleService):
    MODULE = "partition"
    ENTITY = "分组路由"
    OPERATION_TERM = "启用分组"
    ACTION_HOLD = None
    LIST_FIELDS = ["队列编号", "分组字段", "消费组别", "并行上限", "登记编号", "负责人", "生效版本", "附注"]
    REQUIRED_FIELDS = ["队列编号", "分组字段", "消费组别"]
    STATUS_ORDER = ["草稿", "待确认", "已确认", "已撤回"]
    ACTION_RULES = {"启用分组": "已确认", "提交确认": "待确认", "撤回记录": "已撤回"}
    NEGATIVE_ACTIONS = ["撤回记录"]

    def _create_entry(self, values: dict[str, Any]) -> tuple[dict[str, Any] | None, list[str]]:
        entry, missing = super()._create_entry(values)
        if entry is not None:
            entry["并行上限"] = self._limit(values)
        return entry, missing

    def _run_action(self, entry_id: int, action: str) -> tuple[dict[str, Any] | None, str]:
        entry = store.find(self.MODULE, entry_id)
        if entry is None or action not in self.ACTION_RULES:
            return super()._run_action(entry_id, action)
        if action == "撤回记录":
            # 只撤下仍属于本次登记消费组的路由，避免误撤已改派给新组的键。
            withdraw_partition_route(
                queue=entry.get("队列编号"),
                group_key=entry.get("分组字段"),
                consumer_group=entry.get("消费组别"),
            )
            return super()._run_action(entry_id, action)
        result = super()._run_action(entry_id, action)
        updated = result[0]
        if updated is not None and action == self.OPERATION_TERM:
            updated["并行上限"] = self._limit(
                {"并行上限": updated.get("并行上限", 1)}
            )
            register_partition_route(
                queue=updated.get("队列编号"),
                group_key=updated.get("分组字段"),
                consumer_group=updated.get("消费组别"),
                limit=updated["并行上限"],
            )
        return result

    def _limit(self, values: dict[str, Any]) -> int:
        raw = values.get("并行上限", 1)
        if raw is None or str(raw).strip() == "":
            return 1
        return max(0, int(raw))
