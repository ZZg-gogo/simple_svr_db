--[[
    DB 代理服务核心
    职责：
    1. 管理用户数据的内存正本
    2. 接收 agent 发来的 synctable diff，patch 到正本
    3. 定时将脏数据落地到 MongoDB
    4. 提供 load / unload / update / query 接口给 agent 调用

    数据流：
    agent: synctable.create(user) → 修改 → synctable.diff → call db.update(uid, diff)
    db:    synctable.patch(users[uid], diff) → 定时 save → MongoDB
]]

local skynet         = require "skynet"
local synctable      = require "synctable"
local mongo_proxy    = require "mongo_proxy"
local collection_def = require "collection_def"

-- 内存中的用户正本 { [uid] = user_data }
local users = {}
-- 脏标记 { [uid] = true }
local dirty = {}
-- 缓存的 db_handle { [uid] = db_handle }
local db_users = {}

local db_proxy  -- mongo_proxy 实例
local CMD = {}

-- 获取或缓存 uid 对应的 db_handle
local function get_db(uid)
    local db = db_users[uid]
    if not db then
        db = db_proxy[uid]
        db_users[uid] = db
    end
    return db
end

-- -------------------------------------------------------
-- 内部：从 MongoDB 加载单个 collection
-- -------------------------------------------------------
local function load_col(uid, col_name)
    return get_db(uid)[col_name]:findOne({ user_id = uid }, { _id = 0 })
end

-- -------------------------------------------------------
-- 内部：将单个 collection 落地
-- -------------------------------------------------------
local function save_col(uid, col_name, data)
    get_db(uid)[col_name]:safe_update({ user_id = uid }, data, true)
end

-- -------------------------------------------------------
-- 内部：定时落地所有脏数据
-- -------------------------------------------------------
local function flush()
    for uid in pairs(dirty) do
        local user = users[uid]
        if user then
            local ok, err = pcall(function()
                for col_name, col_data in pairs(user) do
                    save_col(uid, col_name, col_data)
                end
            end)
            if not ok then
                skynet.error("db flush uid=" .. uid .. " err=" .. tostring(err))
            else
                dirty[uid] = nil
            end
        else
            dirty[uid] = nil
        end
    end
end

-- -------------------------------------------------------
-- CMD: 启动服务，初始化 mongo_proxy
-- -------------------------------------------------------
function CMD.start(conf)
    assert(conf and conf.db_name, "db.start: conf.db_name is required")
    conf.collections = collection_def
    db_proxy = mongo_proxy.create_proxy(conf)
    skynet.error("db service started, worker_count=" .. (conf.worker_count or 5))

    -- 每 5 秒落地一次脏数据
    skynet.fork(function()
        while true do
            skynet.sleep(500)
            local ok, err = pcall(flush)
            if not ok then
                skynet.error("db flush error:", tostring(err))
            end
        end
    end)

    return true
end

-- -------------------------------------------------------
-- CMD: agent 登录时加载用户数据
-- 返回 user 数据 table（普通 table，agent 侧用 synctable.create 包装）
-- -------------------------------------------------------
function CMD.load(uid, collections)
    if users[uid] then
        skynet.error("db.load uid=" .. uid .. " already loaded")
        return users[uid]
    end

    local user = {}
    for _, col_name in ipairs(collections) do
        local data = load_col(uid, col_name)
        if data then
            user[col_name] = data
        else
            skynet.error("db.load uid=" .. uid .. " col=" .. col_name .. " not found")
        end
    end

    users[uid] = user
    skynet.error("db.load uid=" .. uid .. " cols=" .. #collections)
    return user
end

-- -------------------------------------------------------
-- CMD: 接收 agent 的 synctable diff，patch 到正本
-- -------------------------------------------------------
function CMD.update(uid, diff)
    local user = users[uid]
    if not user then
        skynet.error("db.update uid=" .. uid .. " not loaded")
        return false
    end
    synctable.patch(user, diff)
    dirty[uid] = true
    return true
end

-- -------------------------------------------------------
-- CMD: agent 登出时立即落地并卸载
-- -------------------------------------------------------
function CMD.unload(uid)
    local user = users[uid]
    if not user then
        return true
    end

    local ok, err = pcall(function()
        for col_name, col_data in pairs(user) do
            save_col(uid, col_name, col_data)
        end
    end)

    if not ok then
        skynet.error("db.unload uid=" .. uid .. " save err=" .. tostring(err))
        return false
    end

    users[uid] = nil
    dirty[uid] = nil
    db_users[uid] = nil
    skynet.error("db.unload uid=" .. uid .. " saved")
    return true
end

-- -------------------------------------------------------
-- CMD: 直接查询某个 collection（不经过内存正本）
-- -------------------------------------------------------
function CMD.find_one(uid, col_name, query, projection)
    return db_proxy[uid][col_name]:findOne(query, projection)
end

-- -------------------------------------------------------
-- CMD: 直接写入某个 collection（不经过内存正本）
-- -------------------------------------------------------
function CMD.safe_update(uid, col_name, query, update, upsert)
    return db_proxy[uid][col_name]:safe_update(query, update, upsert)
end

-- -------------------------------------------------------
-- CMD: 插入一条记录
-- -------------------------------------------------------
function CMD.safe_insert(uid, col_name, doc)
    return db_proxy[uid][col_name]:safe_insert(doc)
end

-- -------------------------------------------------------
skynet.start(function()
    skynet.dispatch("lua", function(session, source, cmd, ...)
        local f = CMD[cmd]
        if f then
            skynet.retpack(f(...))
        else
            skynet.error("db: unknown cmd", cmd)
            skynet.retpack(false)
        end
    end)
end)
