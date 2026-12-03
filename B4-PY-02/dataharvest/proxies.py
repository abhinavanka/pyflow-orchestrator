"""Proxy rotation and shared health monitoring."""

import hashlib
import os
import time

from redis import Redis


def configured_proxies():
    return list(dict.fromkeys(
        value.strip()
        for value in os.environ.get(
            "DATAHARVEST_PROXIES", ""
        ).split(",")
        if value.strip()
    ))


def proxy_id(proxy):
    return hashlib.sha256(
        proxy.encode("utf-8")
    ).hexdigest()[:16]


class ProxyPool:
    def __init__(
        self,
        proxies=None,
        client=None,
        failure_threshold=3,
        cooldown_seconds=60,
        clock=time.time,
    ):
        self.proxies = (
            configured_proxies()
            if proxies is None else proxies
        )

        self.client = client if client is not None else Redis.from_url(
            os.environ.get(
                "DATAHARVEST_REDIS_URL",
                "redis://127.0.0.1:6380/0",
            ),
            decode_responses=True,
            socket_connect_timeout=2,
            socket_timeout=2,
        )

        self.failure_threshold = failure_threshold
        self.cooldown_seconds = cooldown_seconds
        self.clock = clock

    def key(self, proxy):
        return f"dataharvest:proxy:{proxy_id(proxy)}"

    def acquire(self):
        if not self.proxies:
            return None

        index = self.client.incr(
            "dataharvest:proxy:rotation"
        ) - 1

        for offset in range(len(self.proxies)):
            proxy = self.proxies[
                (index + offset) % len(self.proxies)
            ]

            health = self.client.hgetall(self.key(proxy))

            if float(health.get("disabled_until", 0)) <= self.clock():
                return proxy

        return None

    def success(self, proxy):
        key = self.key(proxy)

        with self.client.pipeline() as pipe:
            pipe.hincrby(key, "successes", 1)
            pipe.hset(key, mapping={
                "consecutive_failures": 0,
                "disabled_until": 0,
                "last_checked": self.clock(),
            })
            pipe.execute()

    def failure(self, proxy):
        script = """
        redis.call('HINCRBY', KEYS[1], 'failures', 1)

        local failures = redis.call(
            'HINCRBY', KEYS[1], 'consecutive_failures', 1
        )

        redis.call('HSET', KEYS[1], 'last_checked', ARGV[1])

        if failures >= tonumber(ARGV[2]) then
            redis.call(
                'HSET', KEYS[1], 'disabled_until',
                tonumber(ARGV[1]) + tonumber(ARGV[3])
            )
        end

        return failures
        """

        self.client.eval(
            script,
            1,
            self.key(proxy),
            self.clock(),
            self.failure_threshold,
            self.cooldown_seconds,
        )

    def health(self):
        proxies = []

        for proxy in self.proxies:
            health = self.client.hgetall(self.key(proxy))

            successes = int(health.get("successes", 0))
            failures = int(health.get("failures", 0))
            total = successes + failures

            disabled = (
                float(health.get("disabled_until", 0))
                > self.clock()
            )

            status = (
                "cooldown" if disabled
                else "unknown" if not total
                else "degraded" if int(
                    health.get("consecutive_failures", 0)
                ) else "healthy"
            )

            proxies.append({
                "id": proxy_id(proxy),
                "status": status,
                "successes": successes,
                "failures": failures,
                "success_rate": (
                    round(successes / total * 100, 2)
                    if total else None
                ),
                "last_checked": float(
                    health.get("last_checked", 0)
                ),
            })

        return {
            "status": "configured" if proxies else "not_configured",
            "proxies": proxies,
        }

    def close(self):
        self.client.close()


def get_proxy_health():
    if not configured_proxies():
        return {
            "status": "not_configured",
            "proxies": [],
        }

    pool = ProxyPool()

    try:
        return pool.health()
    except Exception:
        return {
            "status": "unavailable",
            "proxies": [],
        }
    finally:
        pool.close()
