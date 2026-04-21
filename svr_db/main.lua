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

    skynet.call(db_service, "lua", "start", {
        mongo_conf   = { host = "127.0.0.1", port = 27017 },
        db_name      = "user",
        worker_count = 5,
    })
    skynet.error("svr_db started")
end)
