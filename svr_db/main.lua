local skynet = require "skynet"
local cluster = require "skynet.cluster"

skynet.start(function()
    -- cluster.reload(cluster_info)

    local svrname = skynet.getenv("svrname")
    local instance = skynet.getenv("instance")
    local server_name = svrname .. "_" .. instance

    local db_service = skynet.uniqueservice("db")
    cluster.register("db", db_service)
    cluster.open(server_name)

    -- 可选：在 skynet 配置里覆盖 worker 数 / 每个 worker 的连接数。
    -- 不配置时默认 5 个 worker、每个 worker 2 条 Mongo 连接。
    local worker_count = tonumber(skynet.getenv("db_worker_count") or "") or 5
    local connection_count = tonumber(skynet.getenv("db_connection_count") or "") or 2

    skynet.call(db_service, "lua", "start", {
        mongo_conf   = { host = "127.0.0.1", port = 27017 },
        db_name      = "user",
        worker_count = worker_count,
        connection_count = connection_count,
    })
    skynet.error("svr_db started")
end)
