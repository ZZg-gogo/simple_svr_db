--[[
    collection 定义
    格式：
    name = {
        indexes = { {{keys}, {opts}}, ... }
    }
    indexes 会在 mongo_proxy 启动时自动创建
]]

local M = {}

M.base = {
    indexes = {
        { {user_id = 1}, {unique = true} },
        { {uuid    = 1}, {unique = false} },
    }
}

M.wallet = {
    indexes = {
        { {user_id = 1}, {unique = true} },
    }
}

M.game_base = {
    indexes = {
        { {user_id = 1}, {unique = true} },
    }
}

return M
