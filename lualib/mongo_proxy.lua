local skynet = require "skynet"

local mongo_proxy = {}

local function worker_call(self, cmd, ...)
    return skynet.call(self.__worker, "lua", cmd, self.__collection, ...)
end

--------------------------------------------------
-- cursor 层
--------------------------------------------------
local cursor_mt = {}
cursor_mt.__index = cursor_mt

function cursor_mt:limit(n)  self.__cursor_opts.limit = n ; return self end
function cursor_mt:skip(n)   self.__cursor_opts.skip  = n ; return self end
function cursor_mt:sort(f)   self.__cursor_opts.sort  = f ; return self end

function cursor_mt:count()
    return worker_call(self, "count", self.__query)
end

function cursor_mt:get_array()
    return worker_call(self, "find", self.__query, self.__selector, self.__cursor_opts)
end

--------------------------------------------------
-- collection 层
--------------------------------------------------
local coll_mt = {}
coll_mt.__index = coll_mt

function coll_mt:findOne(query, selector)
    return worker_call(self, "find_one", query, selector)
end

function coll_mt:find(query, selector)
    return setmetatable({
        __worker      = self.__worker,
        __collection  = self.__collection,
        __query       = query,
        __selector    = selector,
        __cursor_opts = {},
    }, { __index = cursor_mt })
end

function coll_mt:safe_insert(doc)
    local ok, err = worker_call(self, "safe_insert", doc)
    if not ok then
        -- 插入失败必须抛错，不能静默吞掉（否则唯一索引冲突等会悄悄丢数据）
        error(string.format("mongo safe_insert failed col=%s: %s", self.__collection, tostring(err)))
    end
    return true
end

function coll_mt:batch_insert(docs)
    return worker_call(self, "batch_insert", docs)
end

function coll_mt:safe_update(query, update, upsert)
    return worker_call(self, "safe_update", query, update, upsert)
end

function coll_mt:findAndModify(doc)
    return worker_call(self, "find_and_modify", doc)
end

function coll_mt:batch_update(docs)
    return worker_call(self, "batch_update", docs)
end

function coll_mt:delete(query, single)
    return worker_call(self, "delete", query, single)
end

function coll_mt:safe_delete(query, single)
    return worker_call(self, "safe_delete", query, single)
end

function coll_mt:aggregate(pipeline)
    return worker_call(self, "aggregate", pipeline)
end

--------------------------------------------------
-- db handle
--------------------------------------------------
local function make_db_handle(worker)
    return setmetatable({ __worker = worker }, {
        __index = function(t, coll)
            return setmetatable({
                __worker     = t.__worker,
                __collection = coll,
            }, { __index = coll_mt })
        end
    })
end

--------------------------------------------------
-- proxy 方法
--------------------------------------------------
local proxy_methods = {}

function proxy_methods:next_worker()
    local workers = rawget(self, "__workers")
    local index = (rawget(self, "__worker_index") % #workers) + 1
    rawset(self, "__worker_index", index)
    return workers[index]
end

function proxy_methods:next()
    return make_db_handle(self:next_worker())
end

function proxy_methods:find_all(collection, query, selector)
    local results = {}
    for _, worker in ipairs(rawget(self, "__workers")) do
        local ok, ret = pcall(skynet.call, worker, "lua", "find", collection, query, selector, {})
        if ok and ret then
            for _, v in ipairs(ret) do results[#results + 1] = v end
        end
    end
    return results
end

--------------------------------------------------
-- proxy 动态分发
--------------------------------------------------
local function proxy_index(self, key)
    local m = proxy_methods[key]
    if m ~= nil then return m end

    local workers = rawget(self, "__workers")

    if type(key) == "number" then
        local index = key % #workers + 1
        return make_db_handle(workers[index])

    elseif type(key) == "string" then
        return setmetatable({
            __worker     = self:next_worker(),
            __collection = key,
        }, { __index = coll_mt })
    else
        error("mongo_proxy: key must be number or string")
    end
end

--------------------------------------------------
-- 创建 proxy
--------------------------------------------------
--[[
    conf = {
        mongo_conf   = { host="127.0.0.1", port="27017" },
        db_name      = "user",
        worker_count = 5,
        -- 可选：collection 定义表，用于自动建索引
        collections  = {
            base   = { indexes = {{{user_id=1},{unique=true}}} },
            wallet = { indexes = {{{user_id=1},{unique=true}}} },
        },
    }
]]
function mongo_proxy.create_proxy(conf)
    assert(conf and conf.db_name, "conf.db_name is required")

    local mongo_conf   = conf.mongo_conf or {}
    local db_name      = conf.db_name
    local worker_count = conf.worker_count or 5
    local connection_count = conf.connection_count or 1
    local collections  = conf.collections

    local workers = {}
    local proxy = {
        __workers      = workers,
        __worker_index = 0,
    }

    for i = 1, worker_count do
        local worker = skynet.newservice("mongo_worker", db_name, i)
        table.insert(workers, worker)
        local ok, err = skynet.call(worker, "lua", "start", {
            mongo_conf = mongo_conf,
            connection_count = connection_count,
        })
        if not ok then
            error(string.format("mongo_worker start failed db=%s worker=%d: %s",
                tostring(db_name), i, tostring(err)))
        end
    end

    -- 自动建索引（只在第一个 worker 上执行，避免重复）
    if collections then
        local first_worker = workers[1]
        for col_name, col_def in pairs(collections) do
            if col_def.indexes and #col_def.indexes > 0 then
                -- 集合定义表可能用常量名做 key，真实集合名在 col_def.name；
                -- 两者都没有时退回 key。
                local actual_name = col_def.name or col_name
                local ok, err = skynet.call(first_worker, "lua", "create_indexes", actual_name, col_def.indexes)
                if not ok then
                    error(string.format("create_indexes failed db=%s col=%s: %s",
                        tostring(db_name), tostring(actual_name), tostring(err)))
                end
            end
        end
    end

    return setmetatable(proxy, { __index = proxy_index })
end

return mongo_proxy
