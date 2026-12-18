"""Key names shared by Redis queues, job indexes and maintenance."""

from ..models import JobStatus

# Redis key schema:
#   aioq:queue:{queue}:p{0|5|10}:pending   - LIST      (LPUSH / BRPOP), priority tiers
#   aioq:queue:{queue}:p{0|5|10}:deferred  - ZSET      (job ids, score=run_at timestamp)
#   aioq:job:{id}                          - STRING    (job data as JSON)
#   aioq:jobs:all                          - SET       (all job ids)
#   aioq:jobs:status:{status}              - SET       (job ids by status)
#   aioq:jobs:queue:{queue}                - SET       (job ids by queue)
#   aioq:jobs:expiring                     - ZSET      ("{id}|{queue}", score=result expiry)
#   aioq:job:{id}:dependents               - SET       (job ids waiting on this job)
#   aioq:workers                           - HASH      (worker_id -> JSON info)
#   aioq:cron:lock:{key}                   - STRING    (SET NX EX, one per occurrence)

_PREFIX = "aioq"

# Supported priority tiers (highest first for dequeue ordering).
_PRIORITY_TIERS = (10, 5, 0)

_ALL_JOBS_KEY = f"{_PREFIX}:jobs:all"
_EXPIRING_KEY = f"{_PREFIX}:jobs:expiring"
_WORKERS_KEY = f"{_PREFIX}:workers"


def _clamp_priority(priority: int) -> int:
    """Snap a priority value to the nearest supported tier (0, 5, 10)."""
    if priority <= 0:
        return 0
    if priority <= 5:
        return 5
    return 10


def _pending_key(queue: str, priority: int = 0) -> str:
    return f"{_PREFIX}:queue:{queue}:p{_clamp_priority(priority)}:pending"


def _deferred_key(queue: str, priority: int = 0) -> str:
    return f"{_PREFIX}:queue:{queue}:p{_clamp_priority(priority)}:deferred"


def _job_key(job_id: str) -> str:
    return f"{_PREFIX}:job:{job_id}"


def _status_set(status: JobStatus) -> str:
    return f"{_PREFIX}:jobs:status:{status.value}"


_QUEUE_SET_PREFIX = f"{_PREFIX}:jobs:queue:"


def _queue_set(queue: str) -> str:
    return f"{_QUEUE_SET_PREFIX}{queue}"


def _dependents_key(job_id: str) -> str:
    return f"{_PREFIX}:job:{job_id}:dependents"


def _cron_lock_key(key: str) -> str:
    return f"{_PREFIX}:cron:lock:{key}"
