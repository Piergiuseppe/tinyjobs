# tinyjobs beside Celery, on Redis

The script behind the Celery figures in [what was measured](../../docs/measured.md). It drains
80,000 jobs with each library and prints jobs a second over the middle 80% of the drain, twice,
for a no-op job and for a job that spins the CPU for about a millisecond.

Both run on the same Redis, one after the other, and Redis is emptied between runs. tinyjobs
runs three `tinyjobs worker` processes of 128 slots; Celery runs its prefork pool with three
processes, no result backend, and heartbeat, gossip and mingle off.

```bash
docker network create bench
docker run -d --rm --name bench-redis --network bench --cpus 1 redis:7.4-alpine \
    redis-server --save "" --appendonly no
docker run --rm --init --network bench --cpus 3 -v "$PWD/benchmarks/celery:/bench:ro" \
    -e TINYJOBS_URL=redis://bench-redis:6379/0 -e CELERY_URL=redis://bench-redis:6379/1 \
    python:3.12-slim sh -c 'pip install -q "tinyjobs[redis]" "celery[redis]" && cd /bench && python bench.py'
docker stop bench-redis && docker network rm bench
```

Redis gets one core and the workers three, so the two never share a core and Redis is the
ceiling for tinyjobs. The script empties the whole Redis it is pointed at with `FLUSHALL`: give
it one of its own.
