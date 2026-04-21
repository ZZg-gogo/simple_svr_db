local skynet = require "skynet"
local mongo  = require "skynet.db.mongo"

local g_db_name, g_worker_idx = ...
g_worker_idx = tonumber(g_worker_idx)

local TAG = string.format("mongo_worker[%s#%d]", g_db_name, g_worker_idx)

local g_db

local CMD = {}

function CMD.start(conf)
    local client = mongo.client(conf)
    if not client then
        skynet.error(TAG, "connect failed")
        return false
    end
    g_db = client[g_db_name]
    skynet.error(TAG, "started")
    return true
end

-- 建索引（启动时由 proxy 调用）
function CMD.create_indexes(collection, indexes)
    for _, idx in ipairs(indexes) do
        local keys, opts = idx[1], idx[2] or {}
        g_db[collection]:createIndex(keys, opts)
    end
    skynet.error(TAG, "createIndexes col=" .. collection)
end

function CMD.find_one(collection, query, projection)
    return g_db[collection]:findOne(query, projection)
end

function CMD.find(collection, query, projection, cursor_opts)
    if not cursor_opts or not cursor_opts.limit then
        skynet.error(TAG, "find col=" .. collection .. " no limit!")
    end
    local it = g_db[collection]:find(query, projection)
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
    return g_db[collection]:find(query):count()
end

function CMD.safe_insert(collection, doc)
    return g_db[collection]:safe_insert(doc)
end

-- 批量插入
function CMD.batch_insert(collection, docs)
    local results = {}
    for _, doc in ipairs(docs) do
        results[#results + 1] = { g_db[collection]:safe_insert(doc) }
    end
    return results
end

function CMD.safe_update(collection, query, update, upsert)
    return g_db[collection]:safe_update(query, update, upsert)
end

-- 批量更新 docs = {{query, update, upsert}, ...}
function CMD.batch_update(collection, docs)
    for _, item in ipairs(docs) do
        g_db[collection]:safe_update(item[1], item[2], item[3])
    end
    return true
end

function CMD.delete(collection, query, single)
    return g_db[collection]:delete(query, single)
end

function CMD.aggregate(collection, pipeline)
    local it = g_db[collection]:aggregate(pipeline)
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
