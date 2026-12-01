local job, position = read_job(ARGV, 3)
local missing = orphan({ job })
if missing then
  return { false, missing }
end
local stored = insert(job)
if stored == job.id then
  local steps = key('steps', job.id)
  for index = position, #ARGV, 4 do
    local name = ARGV[index]
    if redis.call('HSETNX', steps, 'm:' .. name, ARGV[index + 1]) == 1 then
      write_step_value(steps, name, ARGV[index + 2], ARGV[index + 3])
    end
    redis.call('ZADD', key('stepped'), 'NX', NOW, job.id)
  end
end
return { { stored }, { job.status } }
