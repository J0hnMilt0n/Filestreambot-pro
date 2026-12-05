"""Per-client Telegram FloodWait cooldowns.

A client in cooldown is excluded from NEW stream requests. Existing streams
may finish their current retry/wait cycle without stopping the whole service.
"""
import time

_client_cooldowns = {}


def mark_client_cooldown(client, seconds):
    delay = max(1, int(seconds or 1))
    key = id(client)
    _client_cooldowns[key] = max(
        _client_cooldowns.get(key, 0.0),
        time.monotonic() + delay
    )
    return delay


def client_cooldown_remaining(client):
    until = _client_cooldowns.get(id(client), 0.0)
    remaining = until - time.monotonic()
    if remaining <= 0:
        _client_cooldowns.pop(id(client), None)
        return 0
    return max(1, int(remaining + 0.999))


def client_is_cooling_down(client):
    return client_cooldown_remaining(client) > 0
