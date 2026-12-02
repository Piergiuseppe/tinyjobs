local before, batch = ARGV[2], tonumber(ARGV[3])
local looked = redis.call('ZRANGEBYSCORE', key('stepped'), '-inf', '(' .. before, 'LIMIT', 0, batch)
for _, id in ipairs(looked) do
  if redis.call('EXISTS', job_key(id)) == 1 then
    redis.call('ZADD', key('stepped'), before, id)
  else
    redis.call('DEL', key('steps', id))
    redis.call('ZREM', key('stepped'), id)
  end
end
return #looked
