# skynet-mongo

基于 Skynet 框架的 MongoDB 代理组件，包含 mongo_proxy（连接池代理）和 db 代理（内存正本 + synctable 增量同步）。

## 目录结构

```
├── lualib/
│   └── mongo_proxy.lua        -- proxy 层：worker 池、uid 路由、auto-index
├── services/
│   └── mongo_worker.lua       -- worker 层：单连接 MongoDB 操作
└── svr_db/
    ├── main.lua               -- db 服务入口
    ├── db.lua                 -- db 代理：内存正本、synctable diff/patch、定时 flush
    └── collection_def.lua     -- collection 及索引定义
```

## 依赖

- [Skynet](https://github.com/cloudwu/skynet)
- skynet.db.mongo
- synctable（路径同步库）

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
  │                              │  dirty[uid] = true           │
  │                              │                              │
  │                              │── 定时 flush ──────────────> │
  │                              │   save_col(uid, col, data)   │
```

## mongo_proxy 用法

```lua
local mongo_proxy = require "mongo_proxy"

local proxy = mongo_proxy.create_proxy({
    mongo_conf   = { host = "127.0.0.1", port = 27017 },
    db_name      = "user",
    worker_count = 5,
    -- 可选：传入 collections 自动建索引
    collections  = require "collection_def",
})

-- 按 uid 路由到 worker
proxy[uid]["wallet"]:findOne({ user_id = uid })

-- 按 collection 名直接访问（轮询 worker）
proxy["wallet"]:find({ gold = { ["$gt"] = 100 } }, { _id = 0 }):limit(10):get_array()

-- 其他操作
proxy["wallet"]:safe_insert({ user_id = 10001, gold = 0 })
proxy["wallet"]:safe_update({ user_id = 10001 }, { ["$set"] = { gold = 999 } }, true)
proxy["wallet"]:delete({ user_id = 10001 }, true)
proxy["wallet"]:find({ user_id = 10001 }):count()
proxy["wallet"]:aggregate({
    { ["$match"]   = { gold = { ["$gt"] = 0 } } },
    { ["$project"] = { gold = 1, _id = 0 } },
})
```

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

-- 登出落地
cluster.call("svr_db_1", "db", "unload", uid)
```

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
