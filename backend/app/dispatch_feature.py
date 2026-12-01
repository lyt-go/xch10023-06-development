"""Durable handoff queue with group-aware occupancy.

每次领取和每次回执都在一个 `BEGIN IMMEDIATE` 事务里完成。分组路由把
「队列 + 分组键」映射到消费组别和并行上限；领取时按消费组的分组占用凭证
筛选本组待办，并在同一事务里核对该分组键的在执行名额，因此并发的领取与
迟到的回执无论谁先完成都不会开出超额租约。

一次领取在分组键上至多占一个名额：同一投递的租约重试或逾期换人只更新
原有占用行及其凭证，旧令牌既不能确认新执行，也不能归还新执行占用的名额。
"""

from contextlib import contextmanager
import os
from pathlib import Path
import sqlite3
import time
from uuid import uuid4

from fastapi import APIRouter, HTTPException
from pydantic import AliasChoices, BaseModel, ConfigDict, Field

router = APIRouter(prefix="/api/dispatch", tags=["投递"])

LEASE_SECONDS = 60


class Delivery(BaseModel):
    model_config = ConfigDict(populate_by_name=True, extra="ignore")

    reference: str = Field(min_length=1, max_length=100, pattern=r"\S")
    message: str = Field(min_length=1, max_length=2000, pattern=r"\S")
    queue: str = Field(
        default="default",
        min_length=1,
        max_length=100,
        pattern=r"\S",
        validation_alias=AliasChoices("queue", "队列编号", "队列"),
    )
    group_key: str | None = Field(
        default=None,
        max_length=100,
        validation_alias=AliasChoices("group_key", "key", "分组键", "分组字段"),
    )


class Lease(BaseModel):
    """领取请求：凭证指向消费组，queue/group_key 可进一步限定范围。"""

    model_config = ConfigDict(populate_by_name=True, extra="ignore")

    worker: str = Field(min_length=1, max_length=100, pattern=r"\S")
    group: str | None = Field(
        default=None,
        validation_alias=AliasChoices("group", "consumer_group", "消费组别", "消费组"),
    )
    credential: str | None = Field(
        default=None,
        validation_alias=AliasChoices(
            "credential", "consumer_credential", "凭证", "分组占用凭证"
        ),
    )
    queue: str | None = Field(
        default=None,
        validation_alias=AliasChoices("queue", "队列编号", "队列"),
    )
    group_key: str | None = Field(
        default=None,
        validation_alias=AliasChoices("group_key", "key", "分组键", "分组字段"),
    )
    delivery_id: int | None = Field(
        default=None,
        validation_alias=AliasChoices("delivery_id", "id", "投递编号"),
    )


class Receipt(BaseModel):
    model_config = ConfigDict(populate_by_name=True, extra="ignore")

    token: str = Field(min_length=1, max_length=100)
    credential: str | None = Field(
        default=None,
        validation_alias=AliasChoices(
            "credential", "group_credential", "occupancy_credential", "分组占用凭证"
        ),
    )


class RouteRule(BaseModel):
    """分组路由登记：队列 Q 上的分组键 K 交给消费组 G，并行上限 N。"""

    model_config = ConfigDict(populate_by_name=True, extra="ignore")

    queue: str = Field(
        default="default",
        min_length=1,
        max_length=100,
        pattern=r"\S",
        validation_alias=AliasChoices("queue", "队列编号", "队列"),
    )
    group_key: str = Field(
        min_length=1,
        max_length=100,
        validation_alias=AliasChoices("group_key", "key", "分组键", "分组字段"),
    )
    consumer_group: str = Field(
        min_length=1,
        max_length=100,
        validation_alias=AliasChoices("consumer_group", "group", "消费组别", "消费组"),
    )
    limit: int = Field(
        default=1,
        ge=0,
        validation_alias=AliasChoices("limit", "max_parallel", "并行上限"),
    )


SCHEMA = {
    "deliveries": (
        "CREATE TABLE IF NOT EXISTS deliveries ("
        "id INTEGER PRIMARY KEY, reference TEXT UNIQUE NOT NULL, message TEXT NOT NULL, "
        "queue TEXT NOT NULL DEFAULT 'default', group_key TEXT, "
        "worker TEXT, token TEXT, expires REAL, done INTEGER NOT NULL DEFAULT 0)"
    ),
    "group_routes": (
        "CREATE TABLE IF NOT EXISTS group_routes ("
        "queue TEXT NOT NULL, group_key TEXT NOT NULL, consumer_group TEXT NOT NULL, "
        "max_parallel INTEGER NOT NULL, credential TEXT NOT NULL, "
        "PRIMARY KEY (queue, group_key))"
    ),
    "group_credentials": (
        "CREATE TABLE IF NOT EXISTS group_credentials ("
        "credential TEXT PRIMARY KEY, consumer_group TEXT NOT NULL, issued REAL NOT NULL)"
    ),
    "group_slots": (
        "CREATE TABLE IF NOT EXISTS group_slots ("
        "id INTEGER PRIMARY KEY, delivery_id INTEGER NOT NULL UNIQUE, "
        "queue TEXT NOT NULL, group_key TEXT NOT NULL, consumer_group TEXT, "
        "worker TEXT NOT NULL, credential TEXT NOT NULL, "
        "active INTEGER NOT NULL DEFAULT 1, created REAL NOT NULL, released REAL)"
    ),
}

INDEXES = (
    "CREATE INDEX IF NOT EXISTS deliveries_ready "
    "ON deliveries(done, expires, id)",
    "CREATE INDEX IF NOT EXISTS group_slots_active "
    "ON group_slots(queue, group_key, active)",
    "CREATE INDEX IF NOT EXISTS group_credentials_group "
    "ON group_credentials(consumer_group)",
)


@contextmanager
def database():
    path = Path(os.environ.get("DISPATCH_DB", "runtime/dispatch.sqlite3"))
    path.parent.mkdir(parents=True, exist_ok=True)
    conn = sqlite3.connect(path, timeout=10)
    conn.row_factory = sqlite3.Row
    try:
        conn.isolation_level = None
        # 建表/迁移也放在同一个写事务里：首次并发访问时不会看到半成品结构。
        conn.execute("BEGIN IMMEDIATE")
        try:
            _ensure_schema(conn)
            yield conn
        except BaseException:
            conn.execute("ROLLBACK")
            raise
        conn.execute("COMMIT")
    finally:
        conn.close()


def _ensure_schema(conn):
    """建表并兼容旧库：早期投递表没有 queue / group_key 列。"""
    conn.execute(SCHEMA["deliveries"])
    existing = {row["name"] for row in conn.execute("PRAGMA table_info(deliveries)")}
    if "queue" not in existing:
        conn.execute(
            "ALTER TABLE deliveries ADD COLUMN queue TEXT NOT NULL DEFAULT 'default'"
        )
    if "group_key" not in existing:
        conn.execute("ALTER TABLE deliveries ADD COLUMN group_key TEXT")
    for table in ("group_routes", "group_credentials", "group_slots"):
        conn.execute(SCHEMA[table])
    for statement in INDEXES:
        conn.execute(statement)


def public(row):
    state = (
        "已完成"
        if row["done"]
        else "执行中"
        if (row["expires"] or 0) > time.time()
        else "待领取"
    )
    return dict(
        id=row["id"],
        reference=row["reference"],
        message=row["message"],
        queue=row["queue"],
        group_key=row["group_key"],
        state=state,
        worker=row["worker"],
    )


def _consumer_credential(conn, consumer_group):
    row = conn.execute(
        "SELECT credential FROM group_credentials WHERE consumer_group=? "
        "ORDER BY rowid LIMIT 1",
        (consumer_group,),
    ).fetchone()
    if row:
        return row["credential"]
    credential = uuid4().hex
    conn.execute(
        "INSERT INTO group_credentials(credential, consumer_group, issued) VALUES (?,?,?)",
        (credential, consumer_group, time.time()),
    )
    return credential


def _group_for_credential(conn, credential):
    row = conn.execute(
        "SELECT consumer_group FROM group_credentials WHERE credential=?",
        (credential,),
    ).fetchone()
    return row["consumer_group"] if row else None


def _upsert_route(conn, queue, group_key, consumer_group, limit):
    credential = _consumer_credential(conn, consumer_group)
    conn.execute(
        "INSERT INTO group_routes"
        "(queue, group_key, consumer_group, max_parallel, credential) VALUES (?,?,?,?,?) "
        "ON CONFLICT(queue, group_key) DO UPDATE SET "
        "consumer_group=excluded.consumer_group, "
        "max_parallel=excluded.max_parallel, credential=excluded.credential",
        (queue, group_key, consumer_group, max(0, int(limit)), credential),
    )
    return conn.execute(
        "SELECT * FROM group_routes WHERE queue=? AND group_key=?",
        (queue, group_key),
    ).fetchone()


def _route_payload(row, active=0):
    return dict(
        queue=row["queue"],
        group_key=row["group_key"],
        consumer_group=row["consumer_group"],
        limit=row["max_parallel"],
        max_parallel=row["max_parallel"],
        credential=row["credential"],
        active=active,
        available=max(0, row["max_parallel"] - active),
    )


def _active_count(conn, queue, group_key, now):
    """只统计仍持有有效租约的占用；逾期租约不再占名额。"""
    return conn.execute(
        "SELECT COUNT(*) FROM group_slots AS s "
        "JOIN deliveries AS d ON d.id = s.delivery_id "
        "WHERE s.queue=? AND s.group_key=? AND s.active=1 AND d.done=0 "
        "AND COALESCE(d.expires, 0) > ?",
        (queue, group_key, now),
    ).fetchone()[0]


def _active_slot(conn, delivery_id, now):
    """取该投递仍有效的占用行；逾期行保留用来原地复用，但不计名额。"""
    return conn.execute(
        "SELECT s.* FROM group_slots AS s "
        "JOIN deliveries AS d ON d.id = s.delivery_id "
        "WHERE s.delivery_id=? AND s.active=1 AND d.done=0 "
        "AND COALESCE(d.expires, 0) > ?",
        (delivery_id, now),
    ).fetchone()


def _scoped_group(conn, item):
    """解析领取方的消费组：凭证优先，并拒绝凭证与组名自相矛盾。"""
    if item.credential:
        consumer_group = _group_for_credential(conn, item.credential)
        if consumer_group is None:
            raise HTTPException(409, "分组占用凭证无效")
        if item.group and item.group != consumer_group:
            raise HTTPException(409, "分组占用凭证与消费组别不匹配")
        return consumer_group
    return item.group


def _candidate(conn, item, now, routes):
    """按路由口径挑选可领投递；返回 (delivery, route|None)。

    逾期换人时可能同时存在新到期的投递和刚逾期的旧执行，挑选按队列内
    投递顺序进行：先遇到谁就先复用谁的原有名额。
    """
    route_map = {
        (r["queue"], r["group_key"]): r
        for r in (routes if routes is not None else [])
    }
    if item.delivery_id is not None:
        return _retry_candidate(conn, item, now, route_map, routes)

    query = "SELECT * FROM deliveries WHERE done=0 AND COALESCE(expires,0)<=?"
    params = [now]
    query += " ORDER BY id"
    for row in conn.execute(query, params):
        if routes is None:
            # 未指定消费组：只领无分组键的投递，路由中的键留给本组。
            if not row["group_key"]:
                return row, None
            continue
        route = route_map.get((row["queue"], row["group_key"]))
        if route is None:
            continue
        slot = _active_slot(conn, row["id"], now)
        # 已有占用行的投递是同一笔执行的租约重试/逾期换人，不新增名额。
        if slot is None and _active_count(
            conn, row["queue"], row["group_key"], now
        ) >= route["max_parallel"]:
            continue
        return row, route
    return None, None


def _retry_candidate(conn, item, now, route_map, routes):
    """把指定投递的再次领取限定在原有执行上：未完成即复用，不新增名额。"""
    row = conn.execute(
        "SELECT * FROM deliveries WHERE id=?", (item.delivery_id,)
    ).fetchone()
    if row is None:
        raise HTTPException(404, "投递不存在")
    if row["done"]:
        raise HTTPException(409, "投递已完成，不能重新领取")
    if item.queue and row["queue"] != item.queue:
        raise HTTPException(409, "投递不在指定队列")
    if item.group_key and row["group_key"] != item.group_key:
        raise HTTPException(409, "投递不属于指定分组键")
    route = route_map.get((row["queue"], row["group_key"]))
    if routes is not None and route is None:
        raise HTTPException(409, "该分组键不在本消费组的可领取范围")
    if routes is None and row["group_key"]:
        raise HTTPException(409, "该投递属于分组路由，需由该组凭证领取")
    if _active_slot(conn, row["id"], now) is not None:
        # 仍在有效租约内：这次领取复用同一占用名额，不新增。
        return row, route
    # 已逾期或从未占用：占用行不计名额，因此必须像新领取一样有空位；
    # 否则该键的其余名额可能已被别人领走，复用时就会开出超额租约。
    if route is not None and _active_count(
        conn, row["queue"], row["group_key"], now
    ) >= route["max_parallel"]:
        return None, None
    return row, route


def _claim_one(conn, item, now):
    consumer_group = _scoped_group(conn, item)
    if consumer_group is None:
        # 无凭证的领取只处理无分组键投递，路由中的键留给各消费组。
        routes = None
    else:
        query = "SELECT * FROM group_routes WHERE consumer_group=?"
        params = [consumer_group]
        if item.queue:
            query += " AND queue=?"
            params.append(item.queue)
        if item.group_key:
            query += " AND group_key=?"
            params.append(item.group_key)
        routes = conn.execute(query, params).fetchall()
        if not routes:
            raise HTTPException(409, "该消费组没有可领取的分组路由")

    row, route = _candidate(conn, item, now, routes)
    if row is None:
        if routes is not None:
            raise HTTPException(409, "分组并行上限已满，暂时没有可领取的投递")
        raise HTTPException(409, "暂时没有可领取的投递")

    token = uuid4().hex
    expires = now + LEASE_SECONDS
    conn.execute(
        "UPDATE deliveries SET worker=?,token=?,expires=? WHERE id=?",
        (item.worker, token, expires, row["id"]),
    )

    group_credential = None
    active = 0
    if row["group_key"]:
        existing = conn.execute(
            "SELECT * FROM group_slots WHERE delivery_id=?", (row["id"],)
        ).fetchone()
        group_credential = uuid4().hex
        owner = consumer_group or (route["consumer_group"] if route else None)
        if existing is None:
            conn.execute(
                "INSERT INTO group_slots"
                "(delivery_id, queue, group_key, consumer_group, worker, credential, "
                "active, created, released) VALUES (?,?,?,?,?,?,1,?,NULL)",
                (
                    row["id"], row["queue"], row["group_key"], owner,
                    item.worker, group_credential, now,
                ),
            )
        else:
            # 同一投递只保留一行占用，旧令牌从此不再匹配。
            conn.execute(
                "UPDATE group_slots SET consumer_group=?, worker=?, credential=?, "
                "active=1, created=?, released=NULL WHERE delivery_id=?",
                (owner, item.worker, group_credential, now, row["id"]),
            )
        active = _active_count(conn, row["queue"], row["group_key"], now)

    limit = route["max_parallel"] if route else None
    available = max(0, limit - active) if limit is not None else None
    return dict(
        id=row["id"],
        reference=row["reference"],
        message=row["message"],
        queue=row["queue"],
        group_key=row["group_key"],
        consumer_group=consumer_group or (route["consumer_group"] if route else None),
        consumer_credential=route["credential"] if route else None,
        token=token,
        expires=expires,
        group_credential=group_credential,
        occupancy_credential=group_credential,
        group_limit=limit,
        group_active=active,
        available=available,
    )


@router.post("/jobs")
def enqueue(item: Delivery):
    with database() as conn:
        conn.execute(
            "INSERT INTO deliveries(reference,message,queue,group_key) VALUES (?,?,?,?) "
            "ON CONFLICT(reference) DO NOTHING",
            (item.reference, item.message, item.queue, item.group_key),
        )
        row = conn.execute(
            "SELECT * FROM deliveries WHERE reference=?", (item.reference,)
        ).fetchone()
        if row["message"] != item.message:
            raise HTTPException(409, "该业务编号已用于另一条消息")
        return public(row)


@router.get("/jobs")
def jobs():
    with database() as conn:
        return [
            public(row)
            for row in conn.execute(
                "SELECT * FROM deliveries ORDER BY id DESC LIMIT 100"
            )
        ]


@router.post("/routes")
def register_route(rule: RouteRule):
    """登记/改组分组路由：同一「队列 + 分组键」只保留最新消费组和并行上限。"""
    with database() as conn:
        row = _upsert_route(
            conn, rule.queue, rule.group_key, rule.consumer_group, rule.limit
        )
        return _route_payload(
            row, _active_count(conn, rule.queue, rule.group_key, time.time())
        )


@router.get("/routes")
def routes():
    with database() as conn:
        return [
            _route_payload(
                row, _active_count(conn, row["queue"], row["group_key"], time.time())
            )
            for row in conn.execute(
                "SELECT * FROM group_routes ORDER BY queue, group_key"
            )
        ]


@router.delete("/routes")
def withdraw_route(
    queue: str,
    group_key: str,
    consumer_group: str | None = None,
):
    """撤下分组路由；若指定消费组别，只撤下仍属于该组的登记。"""
    with database() as conn:
        row = conn.execute(
            "SELECT * FROM group_routes WHERE queue=? AND group_key=?",
            (queue, group_key),
        ).fetchone()
        if row is None:
            raise HTTPException(404, "分组路由不存在")
        if consumer_group and row["consumer_group"] != consumer_group:
            raise HTTPException(409, "分组路由已属于其他消费组别")
        conn.execute(
            "DELETE FROM group_routes WHERE queue=? AND group_key=?",
            (queue, group_key),
        )
        return _route_payload(
            row, _active_count(conn, queue, group_key, time.time())
        )


@router.get("/occupancy")
def occupancy(
    queue: str | None = None,
    group_key: str | None = None,
    credential: str | None = None,
    group: str | None = None,
):
    """查询分组占用凭证（含凭证对应消费组与名额占用情况）。"""
    with database() as conn:
        consumer_group = None
        if credential:
            consumer_group = _group_for_credential(conn, credential)
            if consumer_group is None:
                raise HTTPException(409, "分组占用凭证无效")
        elif group:
            consumer_group = group
        now = time.time()
        query = (
            "SELECT s.* FROM group_slots AS s "
            "JOIN deliveries AS d ON d.id = s.delivery_id "
            "WHERE s.active=1 AND d.done=0 AND COALESCE(d.expires, 0) > ?"
        )
        params = [now]
        if queue:
            query += " AND s.queue=?"
            params.append(queue)
        if group_key:
            query += " AND s.group_key=?"
            params.append(group_key)
        if consumer_group:
            query += " AND s.consumer_group=?"
            params.append(consumer_group)
        query += " ORDER BY s.id"
        return [dict(row) for row in conn.execute(query, params)]


@router.get("/claimable")
def claimable(
    credential: str | None = None,
    group: str | None = None,
    queue: str | None = None,
    group_key: str | None = None,
):
    """消费者按分组占用凭证查询本组待办及各自剩余名额。"""
    with database() as conn:
        consumer_group = None
        if credential:
            consumer_group = _group_for_credential(conn, credential)
            if consumer_group is None:
                raise HTTPException(409, "分组占用凭证无效")
        elif group:
            consumer_group = group
        if consumer_group is None:
            routes = []
        else:
            query = "SELECT * FROM group_routes WHERE consumer_group=?"
            params = [consumer_group]
            if queue:
                query += " AND queue=?"
                params.append(queue)
            if group_key:
                query += " AND group_key=?"
                params.append(group_key)
            routes = conn.execute(query, params).fetchall()
        route_map = {(r["queue"], r["group_key"]): r for r in routes}
        now = time.time()
        items = []
        for row in conn.execute(
            "SELECT * FROM deliveries WHERE done=0 AND COALESCE(expires,0)<=? "
            "ORDER BY id",
            (now,),
        ):
            route = route_map.get((row["queue"], row["group_key"]))
            if route is None:
                continue
            slot = _active_slot(conn, row["id"], now)
            active = _active_count(conn, row["queue"], row["group_key"], now)
            if slot is None and active >= route["max_parallel"]:
                continue
            items.append(
                dict(
                    public(row),
                    consumer_group=consumer_group,
                    group_limit=route["max_parallel"],
                    group_active=active,
                    available=max(0, route["max_parallel"] - active),
                )
            )
        return dict(
            consumer_group=consumer_group,
            credential=credential,
            routes=[
                _route_payload(
                    r, _active_count(conn, r["queue"], r["group_key"], now)
                )
                for r in routes
            ],
            items=items,
        )


@router.post("/claim")
def claim(item: Lease):
    with database() as conn:
        return _claim_one(conn, item, time.time())


@router.post("/jobs/{job_id}/ack")
def acknowledge(job_id: int, receipt: Receipt):
    now = time.time()
    with database() as conn:
        row = conn.execute("SELECT * FROM deliveries WHERE id=?", (job_id,)).fetchone()
        if row is None:
            raise HTTPException(404, "投递不存在")
        # 令牌是执行归属的唯一凭据：迟到/旧令牌不能确认，也不能归还名额。
        if row["token"] != receipt.token:
            raise HTTPException(409, "租约已失效，重新领取后确认")
        if row["done"]:
            # 回执重放幂等：同一执行只结算一次名额。
            return dict(
                id=job_id,
                state="已完成",
                group_key=row["group_key"],
                released=False,
                replayed=True,
            )
        if (row["expires"] or 0) <= now:
            raise HTTPException(409, "租约已失效，重新领取后确认")
        slot = _active_slot(conn, job_id, now)
        if (
            slot is not None
            and receipt.credential
            and receipt.credential != slot["credential"]
        ):
            raise HTTPException(409, "分组占用凭证已失效，重新领取后确认")
        conn.execute("UPDATE deliveries SET done=1 WHERE id=?", (job_id,))
        released = False
        if slot is not None:
            changed = conn.execute(
                "UPDATE group_slots SET active=0, released=? "
                "WHERE id=? AND active=1 AND credential=?",
                (now, slot["id"], slot["credential"]),
            ).rowcount
            released = changed > 0
        return dict(
            id=job_id,
            state="已完成",
            queue=row["queue"],
            group_key=row["group_key"],
            released=released,
            replayed=False,
        )


def register_partition_route(*, queue, group_key, consumer_group, limit=1):
    """供「分组路由」模块在启用分组时同步一条路由到投递队列。"""
    with database() as conn:
        row = _upsert_route(conn, queue, group_key, consumer_group, limit)
        return _route_payload(
            row, _active_count(conn, queue, group_key, time.time())
        )


def withdraw_partition_route(*, queue, group_key, consumer_group):
    """撤下仍属于该消费组的分组路由；若已改组给新组则保留新路由。"""
    with database() as conn:
        row = conn.execute(
            "SELECT * FROM group_routes WHERE queue=? AND group_key=?",
            (queue, group_key),
        ).fetchone()
        if row is None or row["consumer_group"] != consumer_group:
            return None
        conn.execute(
            "DELETE FROM group_routes WHERE queue=? AND group_key=?",
            (queue, group_key),
        )
        return _route_payload(row)
