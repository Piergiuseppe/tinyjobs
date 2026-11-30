for index = 2, #ARGV, 5 do
  local id, name = ARGV[index], ARGV[index + 1]
  if redis.call('EXISTS', job_key(id)) == 1 then
    local steps = key('steps', id)
    if redis.call('HSETNX', steps, 'm:' .. name, ARGV[index + 2]) == 1 then
      write_step_value(steps, name, ARGV[index + 3], ARGV[index + 4])
    end
    redis.call('ZADD', key('stepped'), 'NX', NOW, id)
  end
end
return 1
