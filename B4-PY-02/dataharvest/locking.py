"""Distributed locks for scheduled crawls."""

import hashlib
from contextlib import contextmanager

from redis import Redis
from redis.exceptions import LockNotOwnedError


@contextmanager
def source_lock(redis_url, source_name, timeout=3600):
    client = Redis.from_url(redis_url)

    digest = hashlib.sha256(
        source_name.encode("utf-8")
    ).hexdigest()

    lock = client.lock(
        f"dataharvest:crawl:{digest}",
        timeout=timeout,
    )

    acquired = False

    try:
        acquired = lock.acquire(blocking=False)
        yield acquired
    finally:
        try:
            if acquired:
                lock.release()
        except LockNotOwnedError:
            pass
        finally:
            client.close()
