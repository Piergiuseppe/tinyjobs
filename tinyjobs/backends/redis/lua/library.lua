local PREFIX = KEYS[1]
local FOLLOWING = string.sub(ARGV[1], 1, 1) == '~'
local NOW = FOLLOWING and string.sub(ARGV[1], 2) or ARGV[1]
local SERVER = nil
if FOLLOWING then
  if redis.replicate_commands then
    redis.replicate_commands()
  end
  local time = redis.call('TIME')
  SERVER = tonumber(time[1]) + tonumber(time[2]) / 1000000
end
local ACTIVE = { queued = true, held = true, waiting = true, running = true }
local TERMINAL = { success = true, failed = true, cancelled = true }
local PARENT_ENDED = 'the job this one was to run after did not succeed'

local function moment(value)
  return string.format('%.6f', value)
end

local HORIZON = NOW
if FOLLOWING and SERVER < tonumber(NOW) then
  HORIZON = moment(SERVER)
end

local function no_later(instant)
  if tonumber(HORIZON) < tonumber(NOW) then
    return moment(tonumber(instant) - (tonumber(NOW) - tonumber(HORIZON)))
  end
  return instant
end

local function lease_until(expires)
  if not FOLLOWING then
    return expires
  end
  local floor = SERVER + tonumber(expires) - tonumber(NOW)
  if floor > tonumber(expires) then
    return moment(floor)
  end
  return expires
end

local function key(...)
  return PREFIX .. ':' .. table.concat({ ... }, ':')
end

local function job_key(id)
  return key('job', id)
end

local function load(id)
  local flat = redis.call('HGETALL', job_key(id))
  if #flat == 0 then
    return nil
  end
  local job = {}
  for index = 1, #flat, 2 do
    job[flat[index]] = flat[index + 1]
  end
  return job
end

local function flatten(job, hidden)
  local flat = {}
  for field, value in pairs(job) do
    if field ~= hidden then
      flat[#flat + 1] = field
      flat[#flat + 1] = value
    end
  end
  return flat
end

local function packed(job, hidden)
  local sizes, values = {}, {}
  for field, value in pairs(job) do
    if field ~= hidden then
      sizes[#sizes + 1] = field .. '=' .. #value
      values[#values + 1] = value
    end
  end
  return table.concat(sizes, ',') .. '\n' .. table.concat(values)
end

local function read_job(arguments, start)
  local size = tonumber(arguments[start])
  local job = {}
  for index = start + 1, start + size, 2 do
    job[arguments[index]] = arguments[index + 1]
  end
  return job, start + size + 1
end

local function ready_member(job)
  return string.format('%020.6f', tonumber(job.run_at)) .. '|' .. job.id
end

local function member_id(member)
  return string.match(member, '|(.+)$')
end

local function held_line(task, queue)
  return key('held', #task .. ':' .. task .. ':' .. queue)
end

local function adjust(hash, field, delta)
  if redis.call('HINCRBY', hash, field, delta) <= 0 then
    redis.call('HDEL', hash, field)
  end
end

local function release_dedup(job)
  if job.dedup_key and redis.call('GET', key('dedup', job.dedup_key)) == job.id then
    redis.call('DEL', key('dedup', job.dedup_key))
  end
end

local function dedup_holder(job)
  if not job.dedup_key then
    return nil
  end
  local holder = redis.call('GET', key('dedup', job.dedup_key))
  if holder and holder ~= job.id then
    local existing = load(holder)
    if existing and ACTIVE[existing.status] then
      return holder
    end
  end
  return nil
end

local function hold_dedup(job)
  if job.dedup_key then
    redis.call('SET', key('dedup', job.dedup_key), job.id)
  end
end

local function enter(job)
  local status = job.status
  adjust(key('counts'), job.queue .. '\t' .. status, 1)
  redis.call('ZADD', key('index', 'status', status), 0, job.id)
  if status == 'queued' then
    adjust(key('queued_tasks'), job.task, 1)
    redis.call('ZADD', key('queued', job.queue), job.run_at, job.id)
    if tonumber(job.run_at) <= tonumber(HORIZON) then
      redis.call('ZADD', key('ready', job.queue), -tonumber(job.priority), ready_member(job))
    else
      redis.call('ZADD', key('waiting', job.queue), job.run_at, job.id)
    end
  elseif status == 'held' then
    adjust(key('queued_tasks'), job.task, 1)
    redis.call('ZADD', held_line(job.task, job.queue), -tonumber(job.priority), ready_member(job))
    redis.call('SADD', key('held_queues', job.task), job.queue)
    redis.call('ZADD', key('held_due', job.queue), job.run_at, job.id)
  elseif status == 'waiting' then
    redis.call('SADD', key('children', job.after), job.id)
  elseif status == 'running' then
    adjust(key('running_tasks'), job.task, 1)
    redis.call('ZADD', key('leases'), job.lease_expires_at, job.id)
  elseif TERMINAL[status] then
    redis.call('ZADD', key('finished', status), job.finished_at, job.id)
    release_dedup(job)
  end
end

local function leave(job)
  local status = job.status
  adjust(key('counts'), job.queue .. '\t' .. status, -1)
  redis.call('ZREM', key('index', 'status', status), job.id)
  if status == 'queued' then
    adjust(key('queued_tasks'), job.task, -1)
    redis.call('ZREM', key('queued', job.queue), job.id)
    redis.call('ZREM', key('waiting', job.queue), job.id)
    redis.call('ZREM', key('ready', job.queue), ready_member(job))
  elseif status == 'held' then
    adjust(key('queued_tasks'), job.task, -1)
    redis.call('ZREM', held_line(job.task, job.queue), ready_member(job))
    redis.call('ZREM', key('held_due', job.queue), job.id)
    if redis.call('ZCARD', held_line(job.task, job.queue)) == 0 then
      redis.call('SREM', key('held_queues', job.task), job.queue)
    end
  elseif status == 'waiting' then
    redis.call('SREM', key('children', job.after), job.id)
  elseif status == 'running' then
    adjust(key('running_tasks'), job.task, -1)
    redis.call('ZREM', key('leases'), job.id)
    if job.claim_token then
      redis.call('ZREM', key('claim_tokens'), job.claim_token .. '|' .. job.id)
    end
  elseif TERMINAL[status] then
    redis.call('ZREM', key('finished', status), job.id)
  end
end

local function forget(job)
  leave(job)
  release_dedup(job)
  redis.call('ZREM', key('index', 'all'), job.id)
  redis.call('ZREM', key('index', 'queue', job.queue), job.id)
  redis.call('ZREM', key('results', job.task), job.id)
  redis.call('DEL', job_key(job.id), key('executions', job.id), key('steps', job.id))
  redis.call('ZREM', key('stepped'), job.id)
end

local function shift(job, status, changes, removals)
  if job.status == 'running' and job.claim_token then
    removals = removals or {}
    removals[#removals + 1] = 'claim_token'
  end
  leave(job)
  changes.status = status
  for field, value in pairs(changes) do
    job[field] = value
  end
  redis.call('HSET', job_key(job.id), unpack(flatten(changes)))
  if removals and #removals > 0 then
    for _, field in ipairs(removals) do
      job[field] = nil
    end
    redis.call('HDEL', job_key(job.id), unpack(removals))
  end
  enter(job)
end

local function settle_children(parent)
  local pending = { parent }
  while #pending > 0 do
    local ended = table.remove(pending)
    for _, id in ipairs(redis.call('SMEMBERS', key('children', ended.id))) do
      local child = load(id)
      if ended.status == 'success' then
        local run_at = child.run_at
        if tonumber(run_at) < tonumber(HORIZON) then
          run_at = HORIZON
        end
        shift(child, 'queued', { run_at = run_at })
      else
        shift(child, 'cancelled', { finished_at = HORIZON, last_error = PARENT_ENDED })
        pending[#pending + 1] = child
      end
    end
  end
end

local function transition(job, status, changes, removals)
  shift(job, status, changes, removals)
  if TERMINAL[status] then
    settle_children(job)
  end
end

local function placed_after(status)
  if status == 'success' then
    return 'queued'
  end
  if status == 'failed' or status == 'cancelled' then
    return 'cancelled'
  end
  return 'waiting'
end

local function parent_status(job)
  return redis.call('HGET', job_key(job.after), 'status')
end

local function orphan(jobs)
  for _, job in ipairs(jobs) do
    if job.after and not parent_status(job) then
      return job.after
    end
  end
  return nil
end

local function insert(job)
  if redis.call('EXISTS', job_key(job.id)) == 1 then
    job.status = 'existing'
    return job.id
  end
  redis.call('DEL', key('steps', job.id))
  redis.call('ZREM', key('stepped'), job.id)
  if job.after then
    job.status = placed_after(parent_status(job))
    if job.status == 'cancelled' then
      job.finished_at = HORIZON
      job.last_error = PARENT_ENDED
    end
  end
  local holder = ACTIVE[job.status] and dedup_holder(job)
  if holder then
    return holder
  end
  redis.call('HSET', job_key(job.id), unpack(flatten(job)))
  redis.call('ZADD', key('index', 'all'), 0, job.id)
  redis.call('ZADD', key('index', 'queue', job.queue), 0, job.id)
  if ACTIVE[job.status] then
    hold_dedup(job)
  end
  enter(job)
  return job.id
end

local function earlier(left, right)
  local first, second = tonumber(left.execution.started_at) or 0, tonumber(right.execution.started_at) or 0
  if first ~= second then
    return first < second
  end
  return left.field < right.field
end

local function adopt_history(job)
  local hash = key('executions', job.id)
  local raw = redis.call('HGETALL', hash)
  local entries = {}
  for index = 1, #raw, 2 do
    local execution = cjson.decode(raw[index + 1])
    execution.attempt = execution.attempt or tonumber(raw[index])
    table.insert(entries, { field = tonumber(raw[index]), execution = execution })
  end
  table.sort(entries, earlier)
  if #entries > 0 then
    redis.call('DEL', hash)
    for claim, entry in ipairs(entries) do
      redis.call('HSET', hash, claim, cjson.encode(entry.execution))
    end
  end
  job.claims = tostring(math.max(tonumber(job.attempts), #entries))
  redis.call('HSET', job_key(job.id), 'claims', job.claims)
  return job.claims
end

local function claim_of(job)
  return job.claims or adopt_history(job)
end

local function held_by(id, worker, claim)
  local job = load(id)
  if job and job.status == 'running' and job.worker_id == worker
      and tonumber(claim_of(job)) == tonumber(claim) then
    return job
  end
  return nil
end

local function record_execution(id, attempt, fields)
  local stored = redis.call('HGET', key('executions', id), attempt)
  local execution = stored and cjson.decode(stored) or {}
  for field, value in pairs(fields) do
    execution[field] = value
  end
  redis.call('HSET', key('executions', id), attempt, cjson.encode(execution))
end

local function start_execution(job)
  redis.call('HSET', key('executions', job.id), claim_of(job), cjson.encode({
    status = 'running', worker_id = job.worker_id, started_at = NOW,
    attempt = tonumber(job.attempts),
  }))
end

local function take(job, worker, lease_expires_at, token)
  transition(job, 'running', {
    worker_id = worker,
    attempts = tostring(tonumber(job.attempts) + 1),
    claims = tostring(tonumber(claim_of(job)) + 1),
    lease_expires_at = lease_expires_at,
    claim_token = token,
  })
  start_execution(job)
  redis.call('ZADD', key('claim_tokens'), 0, token .. '|' .. job.id)
end

local function held_entry(task, queue, member)
  local line = held_line(task, queue)
  local id = member_id(member)
  local job = load(id)
  if job and job.status == 'held' and job.task == task and job.queue == queue then
    return job
  end
  redis.call('ZREM', line, member)
  if not job or job.status ~= 'held' then
    redis.call('ZREM', key('held_due', queue), id)
  end
  if redis.call('ZCARD', line) == 0 then
    redis.call('SREM', key('held_queues', task), queue)
  end
  return nil
end

local function held_jobs(task, queue, count)
  local line = held_line(task, queue)
  local found = {}
  while #found < count do
    local rows = redis.call('ZRANGE', line, #found, count - 1, 'WITHSCORES')
    if #rows == 0 then
      break
    end
    for position = 1, #rows, 2 do
      local job = held_entry(task, queue, rows[position])
      if job then
        found[#found + 1] = { score = tonumber(rows[position + 1]), member = rows[position], job = job }
      end
    end
  end
  return found
end

local function recount_running_tasks()
  redis.call('DEL', key('running_tasks'))
  for _, id in ipairs(redis.call('ZRANGE', key('index', 'status', 'running'), 0, -1)) do
    local job = redis.call('HMGET', job_key(id), 'task', 'status')
    if job[1] and job[2] == 'running' then
      redis.call('HINCRBY', key('running_tasks'), job[1], 1)
    end
  end
end

local function close_running_execution(job, status)
  local stored = redis.call('HGET', key('executions', job.id), claim_of(job))
  if stored and cjson.decode(stored).status == 'running' then
    record_execution(job.id, claim_of(job), { status = status, finished_at = NOW })
  end
end

local function read_step(steps, name)
  local stored = redis.call('HGET', steps, 'm:' .. name)
  if not stored then
    return nil
  end
  local done, starts, claim, started_at, finished_at =
    string.match(stored, '^(%d)|(%d+)|(%d+)|([^|]*)|([^|]*)$')
  return {
    done = done, starts = tonumber(starts), claim = tonumber(claim),
    started_at = started_at, finished_at = finished_at,
  }
end

local function write_step(steps, name, step)
  redis.call('HSET', steps, 'm:' .. name, table.concat({
    step.done, step.starts, step.claim, step.started_at, step.finished_at,
  }, '|'))
end

local function write_step_value(steps, name, present, value)
  if present == '1' then
    redis.call('HSET', steps, 'v:' .. name, value)
  else
    redis.call('HDEL', steps, 'v:' .. name)
  end
end
