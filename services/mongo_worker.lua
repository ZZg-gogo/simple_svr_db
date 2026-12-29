local skynet = require "skynet"
local mongo  = require "skynet.db.mongo"

local g_db_name, g_worker_idx = ...
g_worker_idx = tonumber(g_worker_idx)

local TAG = string.format("mongo_worker[%s#%d]", g_db_name, g_worker_idx)

-- 同一 worker 内可选多条连接，命令在这些连接间轮询；
-- 不同 uid 仍由 mongo_proxy 固定路由到同一个 worker。
local g_dbs = {}
local g_rr = 0

local function pick_db()
    local n = #g_dbs
    if n == 1 then
        return g_dbs[1]
    end
    g_rr = g_rr % n + 1
    return g_dbs[g_rr]
end

local CMD = {}

function CMD.start(conf)
    -- 幂等：重复 start 不能再创建一套连接。
    if #g_dbs > 0 then
        return true
    end

    conf = conf or {}
    local mongo_conf = conf.mongo_conf or conf
    local connection_count = tonumber(conf.connection_count) or 1
    if connection_count < 1 then
        connection_count = 1
    elseif connection_count > 64 then
        connection_count = 64
    end

    for i = 1, connection_count do
        local client = mongo.client(mongo_conf)
        if not client then
            skynet.error(TAG, "connect failed idx=" .. i)
            return false
        end
        local db = client[g_db_name]
        if not db then
            skynet.error(TAG, "database missing idx=" .. i .. " db=" .. tostring(g_db_name))
            return false
        end
        g_dbs[i] = db
    end

    skynet.error(TAG, "started connections=" .. tostring(#g_dbs))
    return true
end

-- 建索引（启动时由 proxy 调用）
function CMD.create_indexes(collection, indexes)
    local db = g_dbs[1]
    if not db then
        return false, "mongo worker not started"
    end
    for _, idx in ipairs(indexes) do
        local keys, opts = idx[1], idx[2] or {}
        local ret = db[collection]:createIndex(keys, opts)
        if type(ret) == "table" and ret.ok ~= 1 then
            return false, ret.errmsg or ("createIndex failed col=" .. tostring(collection))
        end
    end
    skynet.error(TAG, "createIndexes col=" .. collection)
    return true
end

function CMD.find_one(collection, query, projection)
    return pick_db()[collection]:findOne(query, projection)
end

function CMD.find(collection, query, projection, cursor_opts)
    if not cursor_opts or not cursor_opts.limit then
        skynet.error(TAG, "find col=" .. collection .. " no limit!")
    end
    local it = pick_db()[collection]:find(query, projection)
    if cursor_opts then
        if cursor_opts.sort  then it = it:sort(cursor_opts.sort)   end
        if cursor_opts.skip  then it = it:skip(cursor_opts.skip)   end
        if cursor_opts.limit then it = it:limit(cursor_opts.limit) end
    end
    local result = {}
    while it:hasNext() do
        result[#result + 1] = it:next()
    end
    return result
end

function CMD.count(collection, query)
    return pick_db()[collection]:find(query):count()
end

function CMD.safe_insert(collection, doc)
    return pick_db()[collection]:safe_insert(doc)
end

-- 批量插入，一次 Mongo 往返；返回 ok, err
function CMD.batch_insert(collection, docs)
    if not docs or #docs == 0 then
        return true
    end
    return pick_db()[collection]:safe_batch_insert(docs)
end

function CMD.safe_update(collection, query, update, upsert)
    return pick_db()[collection]:safe_update(query, update, upsert)
end

function CMD.find_and_modify(collection, doc)
    return pick_db()[collection]:findAndModify(doc)
end

-- 批量更新，一次 Mongo 往返；docs = {{query=, update=, upsert=, multi=}, ...}
function CMD.batch_update(collection, docs)
    if not docs or #docs == 0 then
        return true
    end
    return pick_db()[collection]:safe_batch_update(docs)
end

function CMD.delete(collection, query, single)
    return pick_db()[collection]:delete(query, single)
end

function CMD.safe_delete(collection, query, single)
    return pick_db()[collection]:safe_delete(query, single)
end

function CMD.aggregate(collection, pipeline)
    local it = pick_db()[collection]:aggregate(pipeline)
    local result = {}
    while it:hasNext() do
        result[#result + 1] = it:next()
    end
    return result
end

skynet.start(function()
    skynet.dispatch("lua", function(session, source, cmd, ...)
        local f = CMD[cmd]
        if f then
            skynet.retpack(f(...))
        else
            skynet.error("mongo_worker: unknown cmd", cmd)
            skynet.retpack(false)
        end
    end)
end)
