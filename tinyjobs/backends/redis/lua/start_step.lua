local job = held_by(ARGV[2], ARGV[3], ARGV[4])
if not job then
  return 0
end
local steps, name, claim = key('steps', job.id), ARGV[5], tonumber(claim_of(job))
local step = read_step(steps, name)
if not step then
  write_step(steps, name, {
    done = '0', starts = 1, claim = claim, started_at = NOW, finished_at = '',
  })
  redis.call('ZADD', key('stepped'), 'NX', NOW, job.id)
elseif step.done == '0' and step.claim ~= claim then
  step.starts = step.starts + 1
  step.claim = claim
  write_step(steps, name, step)
end
return 1
