--[[
    DB 代理服务核心
    职责：
    1. 管理用户数据的内存正本
    2. 接收 agent 发来的 synctable diff，patch 到正本
    3. 定时将脏数据落地到 MongoDB（只写变更到的集合/字段）
    4. 提供 load / unload / flush / update / query 接口给 agent 调用

    数据流：
    agent: synctable.create(user) → 修改 → synctable.diff → call db.update(uid, diff)
    db:    synctable.patch(users[uid], diff) → 标记脏集/字段 → 定时 save → MongoDB
]]

local skynet         = require "skynet"
local skynet_queue   = require "skynet.queue"
local synctable      = require "synctable"
local mongo_proxy    = require "mongo_proxy"
local collection_def = require "collection_def"
local gc_controller  = require "gc_controller"

-- 内存中的用户正本 { [uid] = user_data }
local users = {}
-- 脏数据 { [uid] = { [col] = { full = bool, fields = { [field] = true } } } }
local dirty = {}
-- 缓存的 db_handle { [uid] = db_handle }
local db_users = {}
-- 每个用户的串行锁，防止 update / flush / unload 互相穿插
local user_locks = {}

local db_proxy
local collection_names = {}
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

-- 每个 uid 一把 skynet.queue；引用计数归零时回收，避免长期运行留下历史闭包
local function with_user_lock(uid, f)
    local entry = user_locks[uid]
    if not entry then
        entry = { queue = skynet_queue(), ref = 0 }
        user_locks[uid] = entry
    end
    entry.ref = entry.ref + 1
    local ret = table.pack(pcall(entry.queue, f))
    entry.ref = entry.ref - 1
    if entry.ref == 0 and user_locks[uid] == entry then
        user_locks[uid] = nil
    end
    if not ret[1] then
        error(ret[2], 0)
    end
    return table.unpack(ret, 2, ret.n)
end

-- 并发加载多个集合：交给 skynet 协程，依赖底层 socketchannel 做 pipeline
local function parallel_load(tasks)
    local total = #tasks
    local done = 0
    local err_msg
    local co = coroutine.running()
    local waiting = false
    for i = 1, total do
        local task = tasks[i]
        skynet.fork(function()
            local ok, err = pcall(task)
            if not ok then
                err_msg = err_msg or tostring(err)
            end
            done = done + 1
            if done == total and waiting then
                skynet.wakeup(co)
            end
        end)
    end
    if done < total then
        waiting = true
        skynet.wait(co)
    end
    if err_msg then
        error(err_msg)
    end
end

-------------------------------------------------------
-- 内部：从 MongoDB 加载单个 collection
-------------------------------------------------------
local function load_col(uid, col_name)
    return get_db(uid)[col_name]:findOne({ user_id = uid }, { _id = 0 })
end

-------------------------------------------------------
-- 内部：将单个 collection 完整落地；返回 ok, err
-------------------------------------------------------
local function save_col(uid, col_name, data)
    return get_db(uid)[col_name]:safe_update({ user_id = uid }, data, true)
end

-------------------------------------------------------
-- 脏标记
-------------------------------------------------------
local function mark_field(entry, col, field)
    local cd = entry[col]
    if not cd then
        cd = { fields = {} }
        entry[col] = cd
    end
    if cd.full then
        return
    end
    cd.fields = cd.fields or {}
    cd.fields[field] = true
end

local function mark_full(entry, col)
    entry[col] = { full = true }
end

local function mark_all(user, entry)
    for col_name, data in pairs(user) do
        if type(data) == "table" then
            mark_full(entry, col_name)
        end
    end
end

-- synctable.diff 的 key 形如 root.<collection>.<top_field>[.<sub>...]。
-- 这里按顶层字段标记，落地时写回该字段当前的完整值（含数组），避免漏掉嵌套修改。
local function mark_diff(uid, user, diff)
    if type(diff) ~= "table" then
        return
    end
    local entry = dirty[uid]
    if not entry then
        entry = {}
        dirty[uid] = entry
    end
    for i = 1, #diff do
        local one = diff[i]
        if type(one) == "table" then
            for k in pairs(one) do
                local parts = {}
                for w in k:gmatch("([^.]+)") do
                    parts[#parts + 1] = w
                end
                if parts[1] ~= "root" then
                    mark_all(user, entry)
                elseif parts[2] and parts[3] then
                    mark_field(entry, parts[2], parts[3])
                elseif parts[2] then
                    mark_full(entry, parts[2])
                else
                    mark_all(user, entry)
                end
            end
        end
    end
end

-- 只写脏数据；返回 ok, err
local function save_dirty(uid, user)
    local entry = dirty[uid]
    if not entry or next(entry) == nil then
        return true
    end

    local failed_err
    local cols = {}
    for col in pairs(entry) do
        cols[#cols + 1] = col
    end

    for _, col_name in ipairs(cols) do
        local info = entry[col_name]
        local data = user[col_name]
        local ok, err

        if type(data) ~= "table" then
            ok, err = false, "collection is not a table: " .. tostring(col_name)
        elseif info.full then
            ok, err = save_col(uid, col_name, data)
        else
            local set, unset = {}, {}
            for field in pairs(info.fields or {}) do
                local v = data[field]
                if v == nil then
                    unset[field] = true
                else
                    set[field] = v
                end
            end
            if next(set) or next(unset) then
                local update = {}
                if next(set) then update["$set"] = set end
                if next(unset) then update["$unset"] = unset end
                ok, err = get_db(uid)[col_name]:safe_update({ user_id = uid }, update, true)
            else
                ok = true
            end
        end

        if ok then
            entry[col_name] = nil
        else
            failed_err = err or failed_err
            skynet.error(string.format("db save uid=%s col=%s err=%s",
                tostring(uid), tostring(col_name), tostring(err)))
        end
    end

    if next(entry) == nil then
        dirty[uid] = nil
    end
    return failed_err == nil, failed_err
end

-- 保存某个用户的全部脏数据（调用方必须已经持有用户锁）
local function flush_user_locked(uid, user)
    if not user then
        dirty[uid] = nil
        return true
    end
    return save_dirty(uid, user)
end

-- 完整写回内存中的全部 collection；失败的集合保留 full 脏标记，后续 flush 会重试
local function save_all(uid, user)
    local entry = dirty[uid]
    if not entry then
        entry = {}
        dirty[uid] = entry
    end

    local failed_err
    local cols = {}
    local seen = {}
    for _, col_name in ipairs(collection_names) do
        seen[col_name] = true
        cols[#cols + 1] = col_name
    end
    for col_name, data in pairs(user) do
        if not seen[col_name] and type(data) == "table" then
            cols[#cols + 1] = col_name
        end
    end

    for _, col_name in ipairs(cols) do
        local data = user[col_name]
        if type(data) == "table" then
            local ok, err = save_col(uid, col_name, data)
            if ok then
                entry[col_name] = nil
            else
                failed_err = err or failed_err
                mark_full(entry, col_name)
                skynet.error(string.format("db save_all uid=%s col=%s err=%s",
                    tostring(uid), tostring(col_name), tostring(err)))
            end
        end
    end

    if next(entry) == nil then
        dirty[uid] = nil
    end
    return failed_err == nil, failed_err
end

-------------------------------------------------------
-- 内部：定时落地所有脏数据
-------------------------------------------------------
local function flush()
    local uids = {}
    for uid in pairs(dirty) do
        uids[#uids + 1] = uid
    end
    for _, uid in ipairs(uids) do
        local ok, err = pcall(function()
            with_user_lock(uid, function()
                local user = users[uid]
                if not user then
                    dirty[uid] = nil
                    return
                end
                local save_ok, save_err = flush_user_locked(uid, user)
                if not save_ok then
                    skynet.error(string.format("db flush uid=%s err=%s", tostring(uid), tostring(save_err)))
                end
            end)
        end)
        if not ok then
            skynet.error(string.format("db flush uid=%s crashed err=%s", tostring(uid), tostring(err)))
        end
    end
end

-------------------------------------------------------
-- CMD: 启动服务，初始化 mongo_proxy
-------------------------------------------------------
local function gc_log(fmt, ...)
    skynet.error(string.format(fmt, ...))
end

function CMD.start(conf)
    assert(conf and conf.db_name, "db.start: conf.db_name is required")
    if db_proxy then
        return true
    end

    local collections = conf.collections or collection_def
    conf.collections = collections
    collection_names = {}
    for key, def in pairs(collections) do
        collection_names[#collection_names + 1] = def.name or key
    end
    table.sort(collection_names)

    db_proxy = mongo_proxy.create_proxy(conf)
    skynet.error(string.format("db service started, worker_count=%d connection_count=%d auto_flush=%s collections=%d",
        conf.worker_count or 5, conf.connection_count or 1,
        tostring(conf.auto_flush ~= false), #collection_names))

    -- 默认每 5 秒落地一次脏数据；auto_flush=false 时由调用方显式 flush
    if conf.auto_flush ~= false then
        local interval = tonumber(conf.flush_interval) or 500
        if interval < 1 then
            interval = 500
        end
        skynet.fork(function()
            while true do
                skynet.sleep(interval)
                local ok, err = pcall(flush)
                if not ok then
                    skynet.error("db flush error:" .. tostring(err))
                end
            end
        end)
    end

    -- 增量 GC 控制：避免长期运行时默认分代 GC 在跨 yield 对象上积压大堆。
    if conf.enable_gc ~= false then
        gc_controller.start("db", {
            full_abs_kb = 1024 * 1024,
            full_ratio = 1.6,
            logger = { I = gc_log, E = gc_log },
        })
    end

    return true
end

-- GC 诊断入口（运维/压测时可直接 cluster.call 到 db 服务）
function CMD.gc_get_status()
    return gc_controller.status()
end

function CMD.gc_set_params(t)
    return gc_controller.set_params(t)
end

function CMD.gc_set_mode(m)
    return gc_controller.set_mode(m)
end

-------------------------------------------------------
-- CMD: agent 登录时加载用户数据
-- 返回 user 数据 table（普通 table，agent 侧用 synctable.create 包装）
-------------------------------------------------------
function CMD.load(uid, collections)
    return with_user_lock(uid, function()
        local user = users[uid]
        if not user then
            user = {}
            users[uid] = user
            dirty[uid] = nil
        end

        local names = collections
        if type(names) ~= "table" or #names == 0 then
            names = collection_names
        end

        local tasks = {}
        for _, col_name in ipairs(names) do
            if user[col_name] == nil then
                tasks[#tasks + 1] = function()
                    local data = load_col(uid, col_name)
                    if data then
                        user[col_name] = data
                    else
                        skynet.error(string.format("db.load uid=%s col=%s not found", tostring(uid), tostring(col_name)))
                    end
                end
            end
        end
        if #tasks > 0 then
            parallel_load(tasks)
        end

        skynet.error("db.load uid=" .. tostring(uid) .. " cols=" .. tostring(#tasks) .. " requested=" .. tostring(#names))
        return user
    end)
end

-- 读取当前内存正本（不触发 DB 查询）；未加载返回 nil
function CMD.get(uid)
    return users[uid]
end

function CMD.is_loaded(uid)
    return users[uid] ~= nil
end

function CMD.has_dirty(uid)
    local entry = dirty[uid]
    return entry ~= nil and next(entry) ~= nil
end

-------------------------------------------------------
-- CMD: 接收 agent 的 synctable diff，patch 到正本
-------------------------------------------------------
function CMD.update(uid, diff)
    return with_user_lock(uid, function()
        local user = users[uid]
        if not user then
            skynet.error("db.update uid=" .. tostring(uid) .. " not loaded")
            return false
        end
        local ok, err = pcall(synctable.patch, user, diff)
        if not ok then
            skynet.error(string.format("db.update patch failed uid=%s err=%s", tostring(uid), tostring(err)))
            return false
        end
        mark_diff(uid, user, diff)
        return true
    end)
end

-------------------------------------------------------
-- CMD: 强制把某个内存用户当前脏数据落地（关键节点可用）
-- 返回 true 表示当前内存与数据库一致（没有脏数据也算成功）。
-------------------------------------------------------
function CMD.flush(uid)
    return with_user_lock(uid, function()
        local user = users[uid]
        if not user then
            return false, "user not loaded"
        end
        return save_dirty(uid, user)
    end)
end

-- 全量落库（全部 collection）；返回 true 表示全部写入成功
function CMD.flush_all(uid)
    return with_user_lock(uid, function()
        local user = users[uid]
        if not user then
            return false, "user not loaded"
        end
        return save_all(uid, user)
    end)
end

-------------------------------------------------------
-- CMD: agent 登出时立即落地并卸载
-------------------------------------------------------
function CMD.unload(uid, full)
    return with_user_lock(uid, function()
        local user = users[uid]
        if not user then
            return true
        end

        local ok, err
        if full then
            ok, err = save_all(uid, user)
        else
            ok, err = save_dirty(uid, user)
        end
        if not ok then
            skynet.error(string.format("db.unload uid=%s save err=%s", tostring(uid), tostring(err)))
            return false, err
        end

        users[uid] = nil
        dirty[uid] = nil
        db_users[uid] = nil
        skynet.error("db.unload uid=" .. tostring(uid) .. " saved")
        return true
    end)
end

-------------------------------------------------------
-- CMD: 直接查询某个 collection（不经过内存正本）
-------------------------------------------------------
function CMD.find_one(uid, col_name, query, projection)
    return db_proxy[uid][col_name]:findOne(query, projection)
end

-------------------------------------------------------
-- CMD: 直接写入某个 collection（不经过内存正本）
-------------------------------------------------------
function CMD.safe_update(uid, col_name, query, update, upsert)
    return db_proxy[uid][col_name]:safe_update(query, update, upsert)
end

-------------------------------------------------------
-- CMD: 插入一条记录
-------------------------------------------------------
function CMD.safe_insert(uid, col_name, doc)
    return db_proxy[uid][col_name]:safe_insert(doc)
end

function CMD.safe_delete(uid, col_name, query, single)
    return db_proxy[uid][col_name]:safe_delete(query, single)
end

-------------------------------------------------------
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
