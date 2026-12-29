-- svr_db 增量 GC 控制器（复用自 ht_ssxn_server/svr_db/gc_controller.lua，
-- 这里增加了无 time_utils 时的 skynet.timeout 兜底，供 simple_svr_db 独立使用）
--
-- Lua 5.5 的三个旋钮职责(源码 lgc.c::incstep):
--   stepmul : 每分配 1 字节做 stepmul/800 个 work unit -> 决定吞吐比
--   stepsize: 单次工作量 = stepsize*stepmul/800,同时是自动 step 的触发粒度 -> 决定停顿
--   tick    : 每 100ms 强制 step(0),让周期连续滚动(会绕过 pause 闸门),空闲时也推进
--
-- 控制律:周期内堆抬升 dH = 800*W/stepmul 且 W ∝ L,故 dH/L 只由 stepmul 决定。
-- 用长窗口内的 (峰值/低点 - 1) 直接估计 dH/L,按目标比例做比例校正:
--   u <- u * (dH/L 观测) / (dH/L 目标)
-- 不需要估算 W、不需要维护周期边界、与存活集绝对大小无关。

local M = {}
M.__index = M

local function clamp(v, lo, hi)
	if v < lo then return lo end
	if v > hi then return hi end
	return v
end

local DEFAULTS = {
	tick_ms         = 100,

	-- 控制变量:5.5 是 stepmul;5.4 没有 VM 倍率,改用 step 的 KB 预算
	u_init          = 200,
	u_min           = 200,
	u_max           = 2000,

	-- 粒度(仅 5.5 生效)
	stepsize_init   = 9600,
	stepsize_min    = 1200,
	stepsize_max    = 9600,

	-- 单步耗时预算(毫秒)
	step_budget_ms  = 2.0,
	guard_mult      = 4.0,
	backoff_ticks   = 2,

	-- 目标:窗口内堆 (峰值/低点 - 1) 应接近 dh_ratio
	dh_ratio        = 0.25,
	win_s           = 60,
	up_limit        = 2.0,
	down_limit      = 0.5,
	deadband        = 0.10,

	-- full 兜底
	full_abs_kb     = 1024 * 1024,
	full_ratio      = 1.6,
	full_check_s    = 60,
	auto_full       = true,
	at_limit_max    = 5,

	-- 观测
	log_interval_s  = 60,
	ring_n          = 128,
	granularity_min_interval_s = 10,
	p95_slow_factor = 1.0,
	p95_fast_factor = 0.4,
}

local function ring_new(n)
	local t = {}
	for i = 1, n do t[i] = 0 end
	return t
end

local function detect_api()
	local ok = pcall(collectgarbage, "param", "stepmul")
	if ok then return "param" end
	return "legacy"
end

function M.new(opts)
	local self = setmetatable({}, M)
	for k, v in pairs(DEFAULTS) do self[k] = v end
	if opts then
		for k, v in pairs(opts) do
			if v ~= nil then self[k] = v end
		end
	end

	self.tick_s = self.tick_ms / 1000
	self.now = self.now or os.clock
	self.api = detect_api()

	self.u = self.u_init
	self.stepsize = self.stepsize_init
	self.mode = nil

	self.steps = 0
	self.cost_sum = 0
	self.cost_max = 0
	self.p95 = 0
	self.guards = 0
	self.errors = 0
	self.fulls = 0
	self.full_cost_max = 0
	self.at_limit_run = 0
	self.done_count = 0

	self.ring = ring_new(self.ring_n)
	self.ri = 1
	self.ring_fill = 0
	self.p95_buf = ring_new(self.ring_n)

	self.next_ok = 0
	self.last_ss_change = 0

	self.win_low = 0
	self.win_peak = 0
	self.win_start = 0
	self.win_amp = 0
	self.win_ratio = 0
	self.windows = 0
	self.live_low = 0
	self.live_low_at = 0
	self.last_log = 0
	self.full_last = 0

	return self
end

function M:_log(msg, is_error)
	if self.logger then
		if is_error then
			self.logger.E("gc[%s] %s", tostring(self.name), msg)
		else
			self.logger.I("gc[%s] %s", tostring(self.name), msg)
		end
	else
		io.write(string.format("gc[%s] %s\n", tostring(self.name), msg))
	end
end

-- 设置控制变量,并回读真实生效值(参数会被量化)
function M:_apply_u()
	local v = clamp(self.u, self.u_min, self.u_max)
	if self.api == "param" then
		collectgarbage("param", "stepmul", math.floor(v + 0.5))
		local real = collectgarbage("param", "stepmul")
		if real and real > 0 then
			self.u = real
			return
		end
	end
	self.u = v
end

-- 返回是否真的发生变化;被上下限夹住、或回读值没变时返回 false,调用方据此决定是否打日志
function M:_set_stepsize(v)
	if self.api ~= "param" then
		return false
	end
	v = clamp(v, self.stepsize_min, self.stepsize_max)
	v = math.floor(v / 100 + 0.5) * 100
	if v == self.stepsize then
		return false
	end
	local old = self.stepsize
	collectgarbage("param", "stepsize", v)
	local real = collectgarbage("param", "stepsize")
	self.stepsize = real or v
	return self.stepsize ~= old
end

function M:_reset_window(now)
	local heap = collectgarbage("count")
	self.win_low = heap
	self.win_peak = heap
	self.win_start = now
end

function M:_enter_step_mode()
	self.mode = "step"
	collectgarbage("incremental")
	if self.api == "param" then
		self.stepsize = self.stepsize_init
		collectgarbage("param", "stepsize", self.stepsize)
		local real = collectgarbage("param", "stepsize")
		if real and real > 0 then self.stepsize = real end
		self.u = self.u_init
	else
		-- 5.4 没有 VM 倍率:控制变量是 step 的 KB 预算
		self.u_min, self.u_max = 1, 32
		self.u = 4
	end
	self:_apply_u()

	local now = self.now()
	self:_reset_window(now)
	self.live_low = self.win_low
	self.live_low_at = now
	self.last_log = now
end

function M:_force_full(now, why)
	local t0 = self.now()
	collectgarbage("collect")
	local cost = (self.now() - t0) * 1000
	self.fulls = self.fulls + 1
	if cost > self.full_cost_max then self.full_cost_max = cost end
	self:_reset_window(now)
	self.live_low = self.win_low
	self.live_low_at = now
	self:_log(string.format("full reason=%s cost=%.1fms heap=%.1fMB", tostring(why), cost, self.win_low / 1024), true)
end

-- 预分配缓冲 + 插入排序:采样点在 GC 热路径上,不能每次新建表再 table.sort
function M:_p95()
	local n = self.ring_fill
	if n <= 0 then return 0 end
	local buf = self.p95_buf
	for i = 1, n do
		local v = self.ring[i]
		local j = i - 1
		while j >= 1 and buf[j] > v do
			buf[j + 1] = buf[j]
			j = j - 1
		end
		buf[j + 1] = v
	end
	local idx = math.ceil(n * 0.95)
	if idx < 1 then idx = 1 end
	return buf[idx]
end

function M:_check_granularity(now)
	self.p95 = self:_p95()
	if now - self.last_ss_change < self.granularity_min_interval_s then
		return
	end
	local budget = self.step_budget_ms
	local old = self.stepsize
	if self.p95 > budget * self.p95_slow_factor then
		self.last_ss_change = now
		if self:_set_stepsize(old * 0.7) then
			self:_log(string.format("stepsize %d->%dB p95=%.2fms > %.2fms", old, self.stepsize, self.p95, budget))
		end
	elseif self.p95 < budget * self.p95_fast_factor then
		self.last_ss_change = now
		if self:_set_stepsize(old * 1.25) then
			self:_log(string.format("stepsize %d->%dB p95=%.2fms < %.2fms", old, self.stepsize, self.p95, budget * self.p95_fast_factor))
		end
	end
end

-- 窗口结算:用 (峰值/低点-1) 直接估计 dH/L 并做比例校正
function M:_on_window(now)
	if self.win_low <= 0 or self.win_peak <= 0 then
		self:_reset_window(now)
		return
	end
	local amp = (self.win_peak - self.win_low) / self.win_low
	self.win_amp = amp
	self.win_ratio = self.win_peak / self.win_low
	self.windows = self.windows + 1

	if self.dh_ratio > 0 and amp > 0 then
		local target = self.dh_ratio
		if amp > target * (1 + self.deadband) or amp < target * (1 - self.deadband) then
			local adj = clamp(amp / target, self.down_limit, self.up_limit)
			self.u = self.u * adj
			self:_apply_u()
		end

		if self.u >= self.u_max - 1e-6 and amp > target * (1 + self.deadband) then
			self.at_limit_run = self.at_limit_run + 1
		else
			self.at_limit_run = 0
		end
		if self.auto_full and self.at_limit_run >= self.at_limit_max then
			self.at_limit_run = 0
			self:_force_full(now, "at_limit")
		end
	end

	-- 存活集基线(窗口低点)双向跟随:上涨时用来区分"真的驻留增长"和"回收跟不上",
	-- 回落时也必须跟随,否则 full 兜底水位 max(full_abs_kb, full_ratio*live_low) 会被历史峰值长期抬高而失效
	if not self.live_low or self.live_low <= 0 then
		self.live_low = self.win_low
		self.live_low_at = now
	else
		local ratio = self.win_low / self.live_low
		if ratio > 1.1 then
			self:_log(string.format("live-set drift +%.1f%% (%.1fMB -> %.1fMB), not a GC debt issue",
				(ratio - 1) * 100, self.live_low / 1024, self.win_low / 1024), true)
			self.live_low = self.win_low
			self.live_low_at = now
		elseif ratio < 0.9 then
			self:_log(string.format("live-set dropped -%.1f%% (%.1fMB -> %.1fMB), full watermark follows down",
				(1 - ratio) * 100, self.live_low / 1024, self.win_low / 1024))
			self.live_low = self.win_low
			self.live_low_at = now
		end
	end

	self:_reset_window(now)
end

function M:_record_step(now, cost, done, after)
	self.steps = self.steps + 1
	self.cost_sum = self.cost_sum + cost
	if cost > self.cost_max then self.cost_max = cost end

	self.ring[self.ri] = cost
	self.ri = self.ri % self.ring_n + 1
	if self.ring_fill < self.ring_n then
		self.ring_fill = self.ring_fill + 1
	end

	if after > self.win_peak then self.win_peak = after end
	if after < self.win_low or self.win_low <= 0 then self.win_low = after end

	if done then
		self.done_count = self.done_count + 1
	end

	if cost > self.step_budget_ms * self.guard_mult then
		-- 单次尖峰多半来自 atomic 阶段或单个大对象,stepsize 收不回来;
		-- 只做退避,粒度交给 p95 控制器(持续性变慢才是粒度问题)
		self.guards = self.guards + 1
		self.next_ok = now + self.tick_s * self.backoff_ticks
	end

	if self.ring_fill >= self.ring_n and self.steps % self.ring_n == 0 then
		self:_check_granularity(now)
	end

	if now - self.win_start >= self.win_s then
		self:_on_window(now)
	end
end

function M:_tick_full(now)
	if now - self.full_last < self.full_check_s then
		return
	end
	self.full_last = now
	local heap = collectgarbage("count")
	local low = (self.live_low or 0)
	local threshold = self.full_abs_kb
	if low > 0 then
		threshold = math.max(threshold, low * self.full_ratio)
	end
	if heap >= threshold then
		self:_force_full(now, "watermark")
	end
end

-- 一次受控推进;返回本次单步耗时(毫秒)或 nil
function M:tick()
	local now = self.now()

	if self.mode == "full" then
		self:_tick_full(now)
		self:_log_periodic(now)
		return nil
	end

	if now < self.next_ok then
		return nil
	end

	local t0 = self.now()
	local done
	if self.api == "param" then
		done = collectgarbage("step", 0)
	else
		done = collectgarbage("step", math.floor(self.u + 0.5))
	end
	local cost = (self.now() - t0) * 1000
	local after = collectgarbage("count")

	self:_record_step(now, cost, done, after)
	self:_log_periodic(now)
	return cost
end

function M:_log_periodic(now)
	if now - self.last_log < self.log_interval_s then
		return
	end
	self.last_log = now
	if self.mode == "full" then
		-- full 模式下窗口早就不推进了,再打 amp/low 只会误导读日志的人
		self:_log(string.format("mode=full heap=%.1fMB fulls=%d full_max=%.1fms steps=%d",
			collectgarbage("count") / 1024, self.fulls, self.full_cost_max, self.steps))
		return
	end
	self:_log(string.format(
		"mode=%s stepmul=%d(%s) stepsize=%dB heap=%.1fMB low=%.1fMB amp=%.1f%% target=%.1f%% cycles=%d p95=%.2fms(last sample) max=%.2fms steps=%d guards=%d fulls=%d",
		self.mode, math.floor(self.u + 0.5), self.api, self.stepsize,
		collectgarbage("count") / 1024, self.win_low / 1024,
		self.win_amp * 100, self.dh_ratio * 100, self.windows,
		self.p95, self.cost_max, self.steps, self.guards, self.fulls))
end

function M:get_status()
	return {
		mode = self.mode,
		api = self.api,
		stepmul = math.floor(self.u + 0.5),
		stepsize = self.stepsize,
		heap_kb = collectgarbage("count"),
		heap_low_kb = self.win_low,
		amp_ratio = self.win_amp,
		dh_ratio = self.dh_ratio,
		windows = self.windows,
		done_count = self.done_count,
		step_p95_ms = self.p95,
		step_max_ms = self.cost_max,
		step_total_ms = self.cost_sum,
		steps = self.steps,
		guards = self.guards,
		fulls = self.fulls,
		full_max_ms = self.full_cost_max,
		at_limit_run = self.at_limit_run,
		errors = self.errors,
	}
end

-- 按当前 tick_ms 重建定时器:启动和运行期改 tick_ms 都走这里
function M:_arm_timer()
	if self.timer then
		pcall(self.timer)
		self.timer = nil
	end
	local ok, time_utils = pcall(require, "time_utils")
	if ok and time_utils and time_utils.fork_timer then
		local ti = math.max(1, math.floor(self.tick_ms / 10))
		self.timer = time_utils.fork_timer(ti, function()
			local ok2, err = pcall(self.tick, self)
			if not ok2 then
				self.errors = self.errors + 1
				if self.errors <= 5 then
					self:_log("tick error: " .. tostring(err), true)
				end
			end
		end, -1, "db_gc_" .. tostring(self.name))
		return true
	end

	-- 独立运行（没有 time_utils）时直接用 skynet.timeout 驱动。
	local ok2, skynet = pcall(require, "skynet")
	if not ok2 or not skynet or not skynet.timeout then
		return false
	end
	local ti = math.max(1, math.floor(self.tick_ms / 10))
	local stopped = false
	self.timer = function()
		stopped = true
	end
	local function arm()
		skynet.timeout(ti, function()
			if stopped then
				return
			end
			local tok, terr = pcall(self.tick, self)
			if not tok then
				self.errors = self.errors + 1
				if self.errors <= 5 then
					self:_log("tick error: " .. tostring(terr), true)
				end
			end
			arm()
		end)
	end
	arm()
	return true
end

function M:apply_params(t)
	if type(t) ~= "table" then return self:get_status() end
	local old_tick_ms = self.tick_ms
	for k, v in pairs(t) do
		if DEFAULTS[k] ~= nil and type(v) == "number" then
			self[k] = v
		end
	end
	if t.stepmul then
		self.u = t.stepmul
		self:_apply_u()
	end
	if t.stepsize then
		self:_set_stepsize(t.stepsize)
	end
	self.tick_s = self.tick_ms / 1000
	-- tick_ms 变了必须重建定时器,否则退避时长和窗口口径与实际节奏不一致
	if self.tick_ms ~= old_tick_ms then
		local armed = self:_arm_timer()
		self:_log(string.format("tick_ms %s->%sms, timer %s",
			tostring(old_tick_ms), tostring(self.tick_ms), armed and "re-armed" or "not armed (no fork_timer)"), true)
	end
	return self:get_status()
end

function M:switch_mode(m)
	if m ~= "step" and m ~= "full" then
		return self:get_status()
	end
	if m == self.mode then
		return self:get_status()
	end
	if m == "step" then
		self:_enter_step_mode()
	else
		self.mode = "full"
		self.live_low = collectgarbage("count")
		-- 切进来立刻结算一次:否则要等下一次 tick 且过了 full_check_s,排障时看不到效果
		self:_force_full(self.now(), "switch")
		self.full_last = self.now()
	end
	self:_log(string.format("mode->%s", m), true)
	return self:get_status()
end

-- ===== 单例入口(每个 snlua 服务一个控制器)=====

local instance

function M.start(name, opts)
	if instance then
		return instance
	end
	opts = opts or {}
	if not opts.now then
		local ok, skynet = pcall(require, "skynet")
		if ok and skynet and skynet.hpc then
			opts.now = function() return skynet.hpc() / 1e9 end
		end
	end
	if not opts.logger then
		local ok, logger = pcall(require, "logger")
		if ok then opts.logger = logger end
	end

	local self = M.new(opts)
	self.name = name
	self:_enter_step_mode()
	instance = self
	self:_arm_timer()
	return self
end

function M.get()
	return instance
end

function M.status()
	if instance then
		return instance:get_status()
	end
	return nil
end

function M.set_params(t)
	if instance then
		return instance:apply_params(t)
	end
	return nil
end

function M.set_mode(m)
	if instance then
		return instance:switch_mode(m)
	end
	return nil
end

function M.stop()
	local self = instance
	instance = nil
	if not self then
		return
	end
	if self.timer then
		pcall(self.timer)
		self.timer = nil
	end
	self.mode = nil
end

return M
