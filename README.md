# 流转 · 投递中心

接收投递请求，分配可过期的执行租约并核对完成回执。

运行 `make setup` 安装依赖，`make run` 启动服务。OpenAPI 规范位于 `/openapi.json`，交互式接口文档位于 `/docs`。运行 `make test` 检查服务契约。

```sh
curl http://127.0.0.1:8000/api/health
curl -X POST http://127.0.0.1:8000/api/dispatch/jobs -H 'Content-Type: application/json' -d '{"reference":"RADIO-017","message":"发送排期"}'
curl -X POST http://127.0.0.1:8000/api/dispatch/claim -H 'Content-Type: application/json' -d '{"worker":"node-01"}'
curl http://127.0.0.1:8000/api/dispatch/jobs
```

用领取响应中的 `id` 与 `token` 向 `POST /api/dispatch/jobs/{id}/ack` 发送完成回执。租约有效期为 60 秒。重复投递相同编号及内容会返回原记录，编号冲突或租约失效返回 HTTP 409。数据保存在 `backend/runtime/`。`POST /api/intake/{模块}` 按各模块的字段契约登记资料。

## 分组路由与分组占用凭证

投递可按「队列 + 分组键」登记：`POST /api/dispatch/jobs` 接受 `queue` 与 `group_key`（也可用中文别名 `队列编号`、`分组键`）。分组路由把某个键交给一个消费组别并给出行上限：

```sh
# 队列 Q 的 K1 交给消费组 G，最多 2 笔同时执行
curl -X POST http://127.0.0.1:8000/api/dispatch/routes -H 'Content-Type: application/json' \
  -d '{"queue":"Q","group_key":"K1","consumer_group":"G","limit":2}'
# 消费者凭响应中的 credential（分组占用凭证）查询本组待办
curl 'http://127.0.0.1:8000/api/dispatch/claimable?credential=<credential>'
# 按凭证领取本组待办
curl -X POST http://127.0.0.1:8000/api/dispatch/claim -H 'Content-Type: application/json' \
  -d '{"worker":"node-01","credential":"<credential>"}'
```

领取响应会带回原投递的 `queue` 与 `group_key`，以及本次执行自己的 `group_credential`（占用凭证）、`group_limit`、`group_active` 与 `available`。每次领取在同一事务里核对本组该键的在执行名额，并发领取与迟到回执不会开出超额租约；上限只约束本队列的该分组键，其他键和其他队列照常领取。

同一投递的租约重试或逾期换人只更新原来的占用行，不新增名额（可带 `delivery_id` 指定该投递）。旧令牌既不能确认也不能归还新执行占用的额度；回执重放是幂等的，同一执行只释放一次名额。没带消费组或凭证的领取只会领取无分组键的投递，组外节点无法取得路由中的同键排队项。

`POST /api/intake/partition` 登记「队列编号 / 分组字段 / 消费组别 / 并行上限」，执行「启用分组」动作时会把路由同步到投递队列（改组只替换该键，撤回只撤下仍属于该组的登记）。
