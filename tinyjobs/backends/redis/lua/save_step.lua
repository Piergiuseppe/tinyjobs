local job = held_by(ARGV[2], ARGV[3], ARGV[4])
if not job then
  return 0
end
local steps, name, done = key('steps', job.id), ARGV[5], ARGV[6]
local step = read_step(steps, name)
if not step or (step.done == '1' and done ~= '1') then
  return 0
end
step.done = done
step.finished_at = done == '1' and NOW or ''
write_step(steps, name, step)
write_step_value(steps, name, ARGV[7], ARGV[8])
return 1
