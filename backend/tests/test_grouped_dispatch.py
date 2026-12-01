"""分组路由与分组占用凭证的契约测试。

场景按需求逐条落成用例：队列 Q 上 K1 上限 2、K2 有空位；分组变更期间
两笔 K1 在执行，新的同键投递与其中一笔的迟到回执同时到达；K1 占满后改组
并重放两份 K1 回执；组外节点不得取得同键排队项。
"""

import os
from pathlib import Path
import tempfile
import threading
import unittest
from unittest.mock import patch

from app.dispatch_feature import (
    Delivery,
    Lease,
    Receipt,
    RouteRule,
    acknowledge,
    claim,
    claimable,
    enqueue,
    jobs,
    register_partition_route,
    register_route,
    routes,
    withdraw_route,
)
from fastapi import HTTPException


QUEUE = "Q"
K1, K2 = "K1", "K2"


class GroupedDispatchTests(unittest.TestCase):
    def setUp(self):
        temp = self.enterContext(tempfile.TemporaryDirectory())
        self.db = str(Path(temp) / "deliveries.db")
        self.enterContext(
            patch.dict(os.environ, {"DISPATCH_DB": self.db})
        )

    # -- helpers ---------------------------------------------------------
    def deliver(self, reference, key, queue=QUEUE):
        return enqueue(Delivery(reference=reference, message=reference,
                                queue=queue, group_key=key))

    def lease(self, worker, group, queue=QUEUE, key=None, delivery_id=None):
        return claim(Lease(worker=worker, group=group, queue=queue,
                           group_key=key, delivery_id=delivery_id))

    def route(self, queue, key, group, limit):
        return register_route(RouteRule(queue=queue, group_key=key,
                                       consumer_group=group, limit=limit))

    def fill_k1(self, group="G", count=2):
        """在 K1 上限 2 内占满两笔执行，返回两笔租约。"""
        for index in range(count):
            self.deliver(f"k1-fill-{index}", K1)
        first = self.lease("worker-a", group)
        second = self.lease("worker-b", group)
        self.assertEqual(first["group_key"], K1)
        self.assertEqual(second["group_key"], K1)
        return [first, second]

    def leases_for(self, group, queue=QUEUE):
        """领取至无可领为止，返回 [(lease, error)]。"""
        results = []
        while True:
            try:
                results.append((self.lease(f"w-{len(results)}", group, queue), None))
            except HTTPException as error:
                results.append((None, error))
                return results

    # -- 1. 路由登记 ------------------------------------------------------
    def test_partition_registration_records_limit_and_credential(self):
        route = self.route(QUEUE, K1, "G", 2)
        self.assertEqual(route["limit"], 2)
        self.assertEqual(route["consumer_group"], "G")
        self.assertTrue(route["credential"])
        self.assertEqual(route["available"], 2)
        self.assertEqual(len(routes()), 1)

    def test_parallel_limit_is_per_key_within_same_queue(self):
        """K1 上限 2、K2 有空位；K1 占满不影响 K2。"""
        self.route(QUEUE, K1, "G", 2)
        self.route(QUEUE, K2, "G", 2)
        self.fill_k1()
        for index in range(2):
            self.deliver(f"k2-{index}", K2)
        k2 = [self.lease("worker-c", "G"), self.lease("worker-d", "G")]
        self.assertEqual([item["group_key"] for item in k2], [K2, K2])
        with self.assertRaises(HTTPException):
            self.lease("worker-e", "G")

    def test_limit_of_other_key_does_not_block_unrelated_queues(self):
        """某分组键的并行上限只约束自己的队列。"""
        self.route(QUEUE, K1, "G", 1)
        self.route("Q2", K1, "G", 5)
        self.deliver("q2-k1", K1, queue="Q2")
        self.deliver("q-k1", K1, queue=QUEUE)
        self.route(QUEUE, K2, "G", 1)
        self.deliver("q-k2", K2)
        first = self.lease("w1", "G", queue=QUEUE, key=K1)
        self.assertEqual(first["group_key"], K1)
        with self.assertRaises(HTTPException):
            self.lease("w2", "G", queue=QUEUE, key=K1)
        second = self.lease("w3", "G", queue=QUEUE, key=K2)
        self.assertEqual(second["group_key"], K2)
        other = self.lease("w4", "G", queue="Q2", key=K1)
        self.assertEqual(other["queue"], "Q2")

    def test_ungrouped_delivery_is_not_counted_against_key(self):
        """无分组键的投递由全局领取，不占任何分组键名额。"""
        self.route(QUEUE, K1, "G", 1)
        self.deliver("plain", None)
        self.deliver("keyed", K1)
        plain = claim(Lease(worker="w1"))
        self.assertEqual(plain["group_key"], None)
        keyed = self.lease("w2", "G")
        self.assertEqual(keyed["group_key"], K1)

    def test_group_outside_route_cannot_take_queued_key(self):
        """组外节点重试不得取得同键排队项。"""
        self.route(QUEUE, K1, "G", 2)
        self.deliver("queued-k1", K1)
        with self.assertRaises(HTTPException) as error:
            self.lease("outside", "H")
        self.assertEqual(error.exception.status_code, 409)
        # 不带凭证的全局领取也不应越过路由把同键投递领走。
        with self.assertRaises(HTTPException) as error:
            claim(Lease(worker="outside-global"))
        self.assertEqual(error.exception.status_code, 409)
        taken = self.lease("inside", "G")
        self.assertEqual(taken["group_key"], K1)

    def test_credential_and_group_must_match_route(self):
        route = self.route(QUEUE, K1, "G", 1)
        self.deliver("k1", K1)
        mismatched = Lease(worker="w", group="H", credential=route["credential"])
        with self.assertRaises(HTTPException):
            claim(mismatched)
        self.deliver("k1b", K1)
        scoped = claim(Lease(worker="w", credential=route["credential"]))
        self.assertEqual(scoped["group_key"], K1)

    # -- 2. 领取响应与查询 ------------------------------------------------
    def test_claim_response_carries_original_delivery_key(self):
        self.route(QUEUE, K1, "G", 2)
        self.deliver("k1", K1)
        lease = self.lease("w", "G")
        self.assertEqual(lease["id"], 1)
        self.assertEqual(lease["group_key"], K1)
        self.assertEqual(lease["queue"], QUEUE)
        self.assertEqual(lease["consumer_group"], "G")
        self.assertEqual(lease["group_limit"], 2)
        self.assertEqual(lease["group_active"], 1)
        self.assertTrue(lease["group_credential"])
        self.assertIn(lease["group_credential"],
                      [slot["credential"] for slot in
                       __import__("app.dispatch_feature", fromlist=["occupancy"]).occupancy()])

    def test_consumer_queries_pending_with_retry_credential(self):
        route = self.route(QUEUE, K1, "G", 2)
        self.deliver("k1-a", K1)
        self.deliver("k1-b", K1)
        listing = claimable(credential=route["credential"])
        self.assertEqual(listing["consumer_group"], "G")
        self.assertEqual([item["id"] for item in listing["items"]], [1, 2])
        self.assertEqual(listing["items"][0]["available"], 2)
        with self.assertRaises(HTTPException):
            claimable(credential="not-a-credential")
        # 组外查询看不到该组的待办。
        self.assertEqual(claimable(group="H")["items"], [])

    def test_claimable_shows_key_availability_after_expiry(self):
        route = self.route(QUEUE, K1, "G", 1)
        self.deliver("k1-a", K1)
        self.deliver("k1-b", K1)
        first = self.lease("w", "G")
        self.assertEqual(claimable(credential=route["credential"])["items"], [])
        import time
        from app.dispatch_feature import database
        with database() as conn:
            conn.execute("UPDATE deliveries SET expires=? WHERE id=?",
                         (time.time() - 1, first["id"]))
        listing = claimable(credential=route["credential"])
        # 逾期租约不再占名额，两笔待办重新出现且共享同一个空位。
        self.assertEqual([item["id"] for item in listing["items"]], [1, 2])
        self.assertEqual(listing["items"][0]["group_active"], 0)
        self.assertEqual(listing["items"][0]["available"], 1)
        # 领走逾期的旧投递（原地复用其名额）后，另一笔仍只能排队。
        retried = self.lease("w-retry", "G", delivery_id=first["id"])
        self.assertEqual(claimable(credential=route["credential"])["items"], [])
        self.assertEqual(retried["group_active"], 1)

    # -- 3. 并发：超额租约与迟到回执 --------------------------------------
    def _scene(self, limit):
        """独立库上重建 Q/K1 的改组现场：两笔旧执行 + 一笔新投递。"""
        self.route(QUEUE, K1, "G", 2)
        self.deliver("k1-old-a", K1)
        self.deliver("k1-old-b", K1)
        old_a = self.lease("old-a", "G")
        old_b = self.lease("old-b", "G")
        self.deliver("k1-new-a", K1)
        self.deliver("k1-new-b", K1)
        self.route(QUEUE, K1, "H", limit)   # 改组：同键换组并收缩上限
        return old_a, old_b

    def _isolated_db(self):
        """为每一种竞态次序换一个全新的库，避免上一轮残留影响判定。"""
        temp = self.enterContext(tempfile.TemporaryDirectory())
        self.enterContext(
            patch.dict(os.environ, {"DISPATCH_DB": str(Path(temp) / "race.db")})
        )

    def _assert_no_oversubscription(self, limit):
        from app.dispatch_feature import database
        with database() as conn:
            active = conn.execute(
                "SELECT COUNT(*) FROM group_slots AS s "
                "JOIN deliveries AS d ON d.id = s.delivery_id "
                "WHERE s.queue=? AND s.group_key=? AND s.active=1 "
                "AND d.done=0 AND d.expires > ?",
                (QUEUE, K1, __import__("time").time()),
            ).fetchone()[0]
        self.assertLessEqual(active, limit)

    def test_racing_ack_and_claim_never_overgrant(self):
        """同键新投递与其中一笔迟到回执同时到达，两种次序都不超额。"""
        for ordering in ("ack-first", "claim-first"):
            with self.subTest(ordering=ordering):
                self._isolated_db()
                old_a, _old_b = self._scene(limit=1)
                outcomes = {}

                def late_ack(result=outcomes):
                    try:
                        acknowledge(old_a["id"], Receipt(token=old_a["token"]))
                        result["ack"] = "ok"
                    except HTTPException as error:
                        result["ack"] = error.status_code

                def claim_new(result=outcomes):
                    try:
                        result["claim"] = self.lease("new-w", "H")["id"]
                    except HTTPException as error:
                        result["claim"] = error.status_code

                tasks = ([late_ack, claim_new] if ordering == "ack-first"
                         else [claim_new, late_ack])
                threads = [threading.Thread(target=task) for task in tasks]
                for thread in threads:
                    thread.start()
                for thread in threads:
                    thread.join()
                self.assertIn(outcomes["ack"], ("ok", 409))
                # 新组上限 1：无论回执先后，最多只有一个 K1 在执行。
                self._assert_no_oversubscription(1)
                self.assertIsNotNone(outcomes["claim"])

    def test_concurrent_claims_respect_limit_after_regroup(self):
        """改组后两个节点同时领取同键，上限 1 时只能成功一个。"""
        from app.dispatch_feature import database
        for _round in range(5):
            self._isolated_db()
            self.route(QUEUE, K1, "H", 1)
            self.deliver("k1-a", K1)
            self.deliver("k1-b", K1)
            barrier = threading.Barrier(3)
            outcomes = []

            def grab(worker):
                barrier.wait()
                try:
                    outcomes.append(self.lease(worker, "H"))
                except HTTPException as error:
                    outcomes.append(error.status_code)

            threads = [threading.Thread(target=grab, args=(f"w{i}",)) for i in range(2)]
            for thread in threads:
                thread.start()
            barrier.wait()
            for thread in threads:
                thread.join()
            successes = [item for item in outcomes if isinstance(item, dict)]
            self.assertEqual(len(successes), 1, f"第 {_round} 轮 {outcomes}")
            with database() as conn:
                active = conn.execute(
                    "SELECT COUNT(*) FROM group_slots WHERE queue=? AND group_key=? "
                    "AND active=1",
                    (QUEUE, K1),
                ).fetchone()[0]
            self.assertEqual(active, 1)

    # -- 4. 租约重试/逾期换人只占一个名额 --------------------------------
    def test_retry_of_same_delivery_uses_one_slot(self):
        self.route(QUEUE, K1, "G", 1)
        self.deliver("k1-a", K1)
        first = self.lease("w1", "G")
        second = self.lease("w1-retry", "G", delivery_id=first["id"])
        self.assertEqual(first["id"], second["id"])
        self.assertNotEqual(first["token"], second["token"])
        self.assertNotEqual(first["group_credential"], second["group_credential"])
        self.assertEqual(second["group_active"], 1)
        # 旧令牌既不能确认，也不能归还新执行的占用。
        with self.assertRaises(HTTPException):
            acknowledge(first["id"], Receipt(token=first["token"]))
        ack = acknowledge(second["id"], Receipt(token=second["token"]))
        self.assertTrue(ack["released"])
        self.assertEqual(self.route(QUEUE, K1, "G", 1)["available"], 1)

    def test_expired_reclaim_keeps_single_slot(self):
        import app.dispatch_feature as feature
        self.route(QUEUE, K1, "G", 1)
        self.deliver("k1-a", K1)
        with patch.object(feature, "LEASE_SECONDS", 1):
            first = self.lease("w1", "G")
            with patch.object(feature.time, "time", return_value=first["expires"] + 1):
                second = self.lease("w2", "G", delivery_id=first["id"])
        self.assertEqual(second["id"], first["id"])
        self.assertEqual(second["group_active"], 1)
        with self.assertRaises(HTTPException):
            acknowledge(first["id"], Receipt(token=first["token"]))
        acknowledge(second["id"], Receipt(token=second["token"]))
        self.assertEqual(self.route(QUEUE, K1, "G", 1)["available"], 1)

    def test_expired_reclaim_cannot_skip_full_key(self):
        """逾期行不计名额；若空位已被同键新执行领走，逾期换人不得再开一个。"""
        import time
        self.route(QUEUE, K1, "G", 1)
        self.deliver("k1-old", K1)
        first = self.lease("w1", "G")
        from app.dispatch_feature import database
        with database() as conn:
            conn.execute("UPDATE deliveries SET expires=? WHERE id=?",
                         (time.time() - 1, first["id"]))
        other_delivery = self.deliver("k1-new", K1)
        # 新执行显式领走逾期释放出的唯一名额。
        fresh = self.lease("w2", "G", delivery_id=other_delivery["id"])
        self.assertEqual(fresh["id"], other_delivery["id"])
        # 逾期换人回来时名额已被新执行占用，不得顶替或超额。
        with self.assertRaises(HTTPException):
            self.lease("w3", "G", delivery_id=first["id"])
        with self.assertRaises(HTTPException):
            self.lease("w4", "G")                 # 正常领取也拿不到第二笔
        acknowledge(fresh["id"], Receipt(token=fresh["token"]))
        reused = self.lease("w5", "G")
        self.assertEqual(reused["id"], first["id"])
        self.assertEqual(reused["group_active"], 1)

    def test_old_execution_released_before_new_one_claims(self):
        """旧执行回执与新执行领取交错：占用行分别结算，不互相顶替。"""
        self.route(QUEUE, K1, "G", 1)
        self.deliver("k1-old", K1)
        old = self.lease("w1", "G")
        from app.dispatch_feature import database
        import time
        with database() as conn:
            conn.execute("UPDATE deliveries SET expires=? WHERE id=?",
                         (time.time() - 1, old["id"]))
        new = self.lease("w2", "G", delivery_id=old["id"])
        acknowledge(new["id"], Receipt(token=new["token"]))
        # 旧令牌迟到：既不能确认（新令牌已换），也不影响已经结算的占用。
        with self.assertRaises(HTTPException):
            acknowledge(old["id"], Receipt(token=old["token"]))
        self.assertEqual(self.route(QUEUE, K1, "G", 1)["available"], 1)

    def test_ack_replay_releases_once_per_execution(self):
        self.route(QUEUE, K1, "G", 2)
        self.deliver("k1-a", K1)
        self.deliver("k1-b", K1)
        one = self.lease("w1", "G")
        two = self.lease("w2", "G")
        first = acknowledge(one["id"], Receipt(token=one["token"]))
        self.assertTrue(first["released"])
        self.assertEqual(self.route(QUEUE, K1, "G", 2)["available"], 1)
        replay = [acknowledge(one["id"], Receipt(token=one["token"])) for _ in range(3)]
        self.assertTrue(all(item["replayed"] and not item["released"]
                            for item in replay))
        self.assertEqual(self.route(QUEUE, K1, "G", 2)["available"], 1)
        acknowledge(two["id"], Receipt(token=two["token"]))
        self.assertEqual(self.route(QUEUE, K1, "G", 2)["available"], 2)
        # 旧凭证已在执行结束时作废，不能用来重复结算。
        self.deliver("k1-c", K1)
        other = self.lease("w3", "G")
        with self.assertRaises(HTTPException):
            acknowledge(other["id"], Receipt(
                token=other["token"], credential=one["group_credential"]))

    def test_retry_target_errors_are_explicit(self):
        self.route(QUEUE, K1, "G", 1)
        self.deliver("k1-a", K1)
        first = self.lease("w1", "G")
        with self.assertRaises(HTTPException) as error:
            self.lease("w2", "G", delivery_id=99)
        self.assertEqual(error.exception.status_code, 404)
        acknowledge(first["id"], Receipt(token=first["token"]))
        with self.assertRaises(HTTPException) as error:
            self.lease("w3", "G", delivery_id=first["id"])
        self.assertEqual(error.exception.status_code, 409)
        with self.assertRaises(HTTPException) as error:
            self.lease("w4", "G", queue="Q2", delivery_id=first["id"])
        self.assertEqual(error.exception.status_code, 409)

    # -- 5. 改组与回执重放 ------------------------------------------------
    def test_regroup_then_replay_ack_caps_new_group_at_one(self):
        """K1 已占满后改组，并把一份 K1 回执重放两次；新组最多领出一个 K1。"""
        self.route(QUEUE, K1, "G", 2)
        self.route(QUEUE, K2, "H", 2)
        leases = self.fill_k1()
        self.assertEqual(self.route(QUEUE, K1, "G", 2)["available"], 0)

        self.route(QUEUE, K1, "H", 2)   # 改组：K1 改由 H 消费，K2 仍归 H
        self.deliver("k1-new-a", K1)
        self.deliver("k1-new-b", K1)
        self.deliver("k2-pending", K2)

        # 只重放第一笔 K1 回执两次：同一执行只归还一次名额。
        ack = acknowledge(leases[0]["id"], Receipt(token=leases[0]["token"]))
        self.assertTrue(ack["released"])
        ack = acknowledge(leases[0]["id"], Receipt(token=leases[0]["token"]))
        self.assertTrue(ack["replayed"])
        self.assertFalse(ack["released"])

        # 另一笔 K1 仍占着名额：新组只剩一个空位，最多领出一个 K1。
        first = self.lease("h1", "H", key=K1)
        self.assertEqual(first["group_key"], K1)
        self.assertEqual(self.route(QUEUE, K1, "H", 2)["available"], 0)
        with self.assertRaises(HTTPException):
            self.lease("h2", "H", key=K1)
        # K2 不受 K1 改组与名额影响，仍可正常领取。
        k2 = self.lease("h3", "H", key=K2)
        self.assertEqual(k2["group_key"], K2)
        with self.assertRaises(HTTPException):
            self.lease("h4", "H", key=K1)

        # 第二笔旧回执到达后，K1 才重新出现一个空位。
        acknowledge(leases[1]["id"], Receipt(token=leases[1]["token"]))
        second = self.lease("h5", "H", key=K1)
        self.assertEqual(second["group_key"], K1)

    def test_regroup_only_swaps_target_key(self):
        self.route(QUEUE, K1, "G", 1)
        self.route(QUEUE, K2, "G", 3)
        self.deliver("k2", K2)
        self.route(QUEUE, K1, "H", 1)
        taken = self.lease("g-worker", "G")
        self.assertEqual(taken["group_key"], K2)      # K2 仍在 G 名下
        with self.assertRaises(HTTPException):
            self.lease("g-worker", "G", key=K1)       # K1 已改归 H

    def test_withdraw_route_frees_key_for_new_group_only(self):
        self.route(QUEUE, K1, "G", 2)
        withdraw_route(queue=QUEUE, group_key=K1, consumer_group="G")
        self.assertEqual(routes(), [])
        self.deliver("k1", K1)
        self.route(QUEUE, K1, "H", 1)
        taken = self.lease("h", "H")
        self.assertEqual(taken["group_key"], K1)
        with self.assertRaises(HTTPException):
            withdraw_route(queue=QUEUE, group_key=K1, consumer_group="G")

    def test_partition_module_action_syncs_route_and_limit(self):
        from app.services.partition import PartitionService
        service = PartitionService()
        with patch.dict(os.environ, {"DISPATCH_DB": self.db}):
            entry, missing = service.create_entry({
                "队列编号": QUEUE, "分组字段": K1, "消费组别": "G", "并行上限": 2,
            })
        self.assertEqual(missing, [])
        self.assertEqual(entry["并行上限"], 2)
        with patch.dict(os.environ, {"DISPATCH_DB": self.db}):
            entry, message = service.run_action(entry["id"], "启用分组")
        self.assertEqual(entry["status"], "已确认")
        route = register_partition_route(queue=QUEUE, group_key=K1,
                                          consumer_group="G", limit=2)
        self.assertEqual(route["limit"], 2)
        self.deliver("k1", K1)
        self.assertEqual(self.lease("w", "G")["group_key"], K1)


if __name__ == "__main__":
    unittest.main()
