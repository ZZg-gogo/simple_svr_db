# skynet-mongo

基于 Skynet 框架的 MongoDB 代理组件，包含 mongo_proxy（多 worker、多连接代理）和 db 代理（内存正本 + synctable 增量同步 + 脏字段落库）。

## 目录结构

```
├── lualib/
│   ├── mongo_proxy.lua        -- proxy 层：worker 池、uid 路由、auto-index
│   ├── gc_controller.lua      -- 增量 GC 控制器（可由 db 服务启用）
│   └── synctable.lua          -- diff/patch 同步表
├── services/
│   └── mongo_worker.lua       -- worker 层：MongoDB 操作（支持多连接轮询）
└── svr_db/
    ├── main.lua               -- db 服务入口
    ├── db.lua                 -- db 代理：内存正本、synctable diff/patch、定时 flush
    └── collection_def.lua     -- collection 及索引定义
```

## 依赖

- [Skynet](https://github.com/cloudwu/skynet)
- skynet.db.mongo
- synctable（路径同步库）
- skynet.queue（同一 uid 的串行锁）

## 架构

```
agent                          svr_db                        MongoDB
  │                              │                              │
  │  synctable.create(raw)       │                              │
  │  修改 user.wallet.gold       │                              │
  │  diff = synctable.diff()     │                              │
  │                              │                              │
  │── cluster.call("update") ──> │                              │
  │                              │  synctable.patch(正本, diff) │
  │                              │  标记脏集合/顶层字段          │
  │                              │                              │
  │                              │── 定时 flush ──────────────> │
  │                              │   $set/$unset 脏字段          │
  │                              │   失败保留 dirty，下一轮重试  │
```

## mongo_proxy 用法

```lua
local mongo_proxy = require "mongo_proxy"

local proxy = mongo_proxy.create_proxy({
    mongo_conf   = { host = "127.0.0.1", port = 27017 },
    db_name      = "user",
    worker_count = 5,
    connection_count = 2,          -- 每个 worker 的 Mongo 连接数（proxy 默认 1，main 默认传 2）
    -- 可选：传入 collections 自动建索引
    collections  = require "collection_def",
})

-- 按 uid 路由到 worker
proxy[uid]["wallet"]:findOne({ user_id = uid })

-- 按 collection 名直接访问（轮询 worker）
proxy["wallet"]:find({ gold = { ["$gt"] = 100 } }, { _id = 0 }):limit(10):get_array()

-- 其他操作
proxy["wallet"]:safe_insert({ user_id = 10001, gold = 0 })
local ok, err = proxy["wallet"]:safe_update({ user_id = 10001 }, { ["$set"] = { gold = 999 } }, true)
assert(ok, err)
local doc = proxy["wallet"]:findAndModify({
    query = { user_id = 10001 },
    update = { ["$inc"] = { gold = 1 } },
    new = true,
})
proxy["wallet"]:delete({ user_id = 10001 }, true)
proxy["wallet"]:find({ user_id = 10001 }):count()
proxy["wallet"]:aggregate({
    { ["$match"]   = { gold = { ["$gt"] = 0 } } },
    { ["$project"] = { gold = 1, _id = 0 } },
})

-- 批量操作：一次 Mongo 往返，返回 ok, err
local ok1, err1 = proxy["wallet"]:batch_insert({
    { user_id = 10002, gold = 0 },
    { user_id = 10003, gold = 0 },
})
local ok2, err2 = proxy["wallet"]:batch_update({
    { query = { user_id = 10002 }, update = { ["$inc"] = { gold = 10 } }, upsert = true },
    { query = { user_id = 10003 }, update = { ["$inc"] = { gold = 10 } }, upsert = true },
})
```

说明：
- `safe_insert` 失败会抛错，不再静默返回失败；
- `safe_update` / `safe_delete` 返回底层驱动的 `ok, err`，业务层要检查；`findAndModify` 返回驱动原始结果；
- 同一个 worker 内的多个连接轮流服务命令；同一个 uid 仍固定路由到同一个 worker；
- `worker_count` 是并发维度，`connection_count` 是单 worker 的连接数。

## db 代理用法

```lua
-- svr_db/main.lua 启动后，agent 通过 cluster 调用：

-- 登录加载
local raw = cluster.call("svr_db_1", "db", "load", uid, { "base", "wallet" })
local user = synctable.create(raw)

-- 修改数据
user.wallet.gold = user.wallet.gold + 100

-- 同步到 db 代理
local diff = synctable.diff(user)
cluster.call("svr_db_1", "db", "update", uid, diff)

-- 关键节点可立即落库
cluster.call("svr_db_1", "db", "flush", uid)

-- 登出落地
cluster.call("svr_db_1", "db", "unload", uid)
```

db 侧语义：

- `update` 只修改内存正本并标记脏集合/顶层字段，不立即写库；后台每 5 秒 flush 一次；
- `flush(uid)` 显式落库；失败时保留 dirty，下一轮继续重试；
- `unload(uid)` 只写脏数据，保存成功后才移除内存正本；失败时返回 `false, err` 并保留用户；
- `load/update/flush/unload` 对同一 uid 使用串行锁，避免 update 与落库交错；
- 支持 `gc_get_status` / `gc_set_params` / `gc_set_mode` 命令，便于压测时观察 GC。

## collection 定义

在 `svr_db/collection_def.lua` 中添加：

```lua
M.your_collection = {
    indexes = {
        { {user_id = 1}, {unique = true} },
    }
}
```

启动时自动创建索引。

## 启动参数

`svr_db/main.lua` 支持从 Skynet 配置覆盖：

```lua
db_worker_count = 5
db_connection_count = 2
```

不配置时默认为 5 个 worker、每个 worker 2 条连接。

## 与完整 MMO 项目的关系

这个仓库是通用数据层骨架：负责连接池、内存正本、增量同步、延迟落库、GC 等。
完整的 MMO 项目还需要在它之上实现账号注册、UID 分配、在线状态、`save_online` 即时保存等业务逻辑；
它不能直接替换已经带业务层的 `svr_db`，但可以作为底层组件复用。
