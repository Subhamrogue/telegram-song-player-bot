"""Security helpers: Telegram initData verification, stream tokens, rate limiting, SSRF guards."""

from __future__ import annotations

import hashlib
import hmac
import ipaddress
import json
import secrets
import socket
import time
from collections import defaultdict, deque
from dataclasses import dataclass
from urllib.parse import parse_qsl, urlparse


@dataclass(frozen=True)
class VerifiedTelegramUser:
    user_id: int
    username: str
    first_name: str
    auth_date: int


def _derive_stream_key(bot_token: str, extra_secret: str = "") -> bytes:
    seed = (extra_secret or bot_token).encode("utf-8")
    return hmac.new(b"PulseWaveStreamSecret", seed, hashlib.sha256).digest()


def verify_telegram_init_data(
    init_data: str,
    bot_token: str,
    max_age_seconds: int = 86400,
    now_ts: int | None = None,
) -> VerifiedTelegramUser:
    """Validate Telegram WebApp initData signature and freshness per Telegram docs."""
    raw = (init_data or "").strip()
    if not raw:
        raise ValueError("Missing Telegram initData.")
    if not bot_token:
        raise ValueError("Server BOT_TOKEN is not configured.")

    pairs = dict(parse_qsl(raw, keep_blank_values=True))
    received_hash = pairs.pop("hash", "")
    if not received_hash:
        raise ValueError("Missing initData signature hash.")

    data_check_string = "\n".join(f"{k}={v}" for k, v in sorted(pairs.items()))
    secret_key = hmac.new(b"WebAppData", bot_token.encode("utf-8"), hashlib.sha256).digest()
    expected_hash = hmac.new(secret_key, data_check_string.encode("utf-8"), hashlib.sha256).hexdigest()

    if not hmac.compare_digest(expected_hash, received_hash):
        raise ValueError("Invalid Telegram initData signature.")

    auth_date_raw = pairs.get("auth_date", "")
    if not auth_date_raw.isdigit():
        raise ValueError("Invalid initData auth_date.")
    auth_date = int(auth_date_raw)
    current = now_ts if now_ts is not None else int(time.time())
    if current - auth_date > max_age_seconds or auth_date - current > 300:
        raise ValueError("Telegram session expired. Please reopen the Mini App.")

    user_raw = pairs.get("user", "")
    if not user_raw:
        raise ValueError("Missing user payload in initData.")
    try:
        user_obj = json.loads(user_raw)
    except json.JSONDecodeError as exc:
        raise ValueError("Malformed user JSON in initData.") from exc

    user_id = user_obj.get("id")
    if not isinstance(user_id, int) or user_id <= 0:
        raise ValueError("Invalid Telegram user ID.")

    return VerifiedTelegramUser(
        user_id=user_id,
        username=str(user_obj.get("username") or ""),
        first_name=str(user_obj.get("first_name") or ""),
        auth_date=auth_date,
    )


def create_stream_token(
    user_id: int,
    track_id: str,
    bot_token: str,
    secret: str = "",
    ttl_seconds: int = 3600,
    now_ts: int | None = None,
) -> str:
    """Create a short-lived HMAC token authorizing audio streaming for one user/track."""
    exp = (now_ts if now_ts is not None else int(time.time())) + ttl_seconds
    payload = f"{user_id}:{track_id}:{exp}"
    sig = hmac.new(_derive_stream_key(bot_token, secret), payload.encode("utf-8"), hashlib.sha256).hexdigest()[:32]
    return f"{user_id}.{exp}.{sig}"


def verify_stream_token(
    token: str,
    track_id: str,
    bot_token: str,
    secret: str = "",
    now_ts: int | None = None,
) -> int:
    """Verify a stream token and return the authorized user_id."""
    parts = (token or "").split(".")
    if len(parts) != 3 or not parts[0].isdigit() or not parts[1].isdigit():
        raise ValueError("Invalid stream token.")
    user_id = int(parts[0])
    exp = int(parts[1])
    current = now_ts if now_ts is not None else int(time.time())
    if current > exp:
        raise ValueError("Stream token expired.")

    payload = f"{user_id}:{track_id}:{exp}"
    expected = hmac.new(_derive_stream_key(bot_token, secret), payload.encode("utf-8"), hashlib.sha256).hexdigest()[:32]
    if not hmac.compare_digest(expected, parts[2]):
        raise ValueError("Stream token signature mismatch.")
    return user_id


def validate_public_url(raw_url: str) -> str:
    """Reject non-HTTP(S) schemes and private/loopback/link-local hosts (SSRF guard)."""
    cleaned = raw_url.strip()
    parsed = urlparse(cleaned)
    if parsed.scheme not in ("http", "https") or not parsed.hostname:
        raise ValueError("Only valid http/https URLs are supported.")

    host = parsed.hostname.lower()
    if host in ("localhost", "localhost.localdomain") or host.endswith(".local"):
        raise ValueError("Private or local network URLs are not permitted.")

    try:
        ip = ipaddress.ip_address(host)
        if ip.is_private or ip.is_loopback or ip.is_link_local or ip.is_multicast or ip.is_reserved:
            raise ValueError("Private IP URLs are not permitted.")
    except ValueError as exc:
        if "not permitted" in str(exc):
            raise
        # Hostname is a domain name; check resolved IPs if resolvable locally without blocking tests.
        try:
            infos = socket.getaddrinfo(host, None, proto=socket.IPPROTO_TCP)
            for info in infos:
                resolved = ipaddress.ip_address(info[4][0])
                if resolved.is_private or resolved.is_loopback or resolved.is_link_local:
                    raise ValueError("URL resolves to a restricted IP address.")
        except OSError:
            pass
    return cleaned


def create_owner_session_token(
    user_id: int,
    bot_token: str,
    secret: str = "",
    ttl_seconds: int = 3600,
    now_ts: int | None = None,
) -> tuple[str, int]:
    """Issue a signed, short-lived Owner Console session token with a revocable nonce."""
    exp = (now_ts if now_ts is not None else int(time.time())) + ttl_seconds
    jti = secrets.token_hex(8)
    payload = f"owner:{user_id}:{exp}:{jti}"
    sig = hmac.new(_derive_stream_key(bot_token, secret), payload.encode("utf-8"), hashlib.sha256).hexdigest()[:32]
    return f"{user_id}.{exp}.{jti}.{sig}", exp


def verify_owner_session_token(
    token: str,
    owner_ids: set[int],
    bot_token: str,
    secret: str = "",
    now_ts: int | None = None,
    revoked_jtis: set[str] | None = None,
) -> int:
    """Validate an Owner Console session token, ownership, expiry, and revocation."""
    parts = (token or "").split(".")
    if len(parts) != 4 or not parts[0].isdigit() or not parts[1].isdigit():
        raise ValueError("Invalid owner session token.")
    user_id = int(parts[0])
    if user_id not in owner_ids:
        raise ValueError("Owner access required.")
    exp = int(parts[1])
    jti = parts[2]
    if revoked_jtis and jti in revoked_jtis:
        raise ValueError("Owner session has been logged out.")
    current = now_ts if now_ts is not None else int(time.time())
    if current > exp:
        raise ValueError("Owner session expired. Please authenticate again.")
    payload = f"owner:{user_id}:{exp}:{jti}"
    expected = hmac.new(_derive_stream_key(bot_token, secret), payload.encode("utf-8"), hashlib.sha256).hexdigest()[:32]
    if not hmac.compare_digest(expected, parts[3]):
        raise ValueError("Owner session signature mismatch.")
    return user_id


def create_user_session_token(
    user_id: int,
    bot_token: str,
    secret: str = "",
    ttl_seconds: int = 86400 * 7,
    now_ts: int | None = None,
) -> str:
    """Create a scoped standalone PWA session token (NEVER valid for Owner Console)."""
    exp = (now_ts if now_ts is not None else int(time.time())) + ttl_seconds
    jti = secrets.token_hex(6)
    payload = f"pwa:{user_id}:{exp}:{jti}"
    sig = hmac.new(_derive_stream_key(bot_token, secret), payload.encode("utf-8"), hashlib.sha256).hexdigest()[:32]
    return f"{user_id}.{exp}.{jti}.{sig}"


def verify_user_session_token(
    token: str,
    bot_token: str,
    secret: str = "",
    now_ts: int | None = None,
) -> int:
    """Validate a standalone PWA user session token signature and expiry."""
    parts = (token or "").split(".")
    if len(parts) != 4 or not parts[0].isdigit() or not parts[1].isdigit():
        raise ValueError("Invalid app session token.")
    user_id = int(parts[0])
    if user_id <= 0:
        raise ValueError("Invalid app session user.")
    exp = int(parts[1])
    current = now_ts if now_ts is not None else int(time.time())
    if current > exp:
        raise ValueError("App session expired. Please reopen from Telegram.")
    payload = f"pwa:{user_id}:{exp}:{parts[2]}"
    expected = hmac.new(_derive_stream_key(bot_token, secret), payload.encode("utf-8"), hashlib.sha256).hexdigest()[:32]
    if not hmac.compare_digest(expected, parts[3]):
        raise ValueError("App session signature mismatch.")
    return user_id


class SlidingWindowRateLimiter:
    """In-memory per-user sliding-window rate limiter."""

    def __init__(self, default_rpm: int = 45, window_seconds: int = 60) -> None:
        self.default_rpm = default_rpm
        self.window_seconds = window_seconds
        self._hits: dict[int, deque[float]] = defaultdict(deque)
        self.total_blocked: int = 0

    def allow(self, user_id: int, limit_override: int | None = None, now: float | None = None) -> bool:
        limit = limit_override if limit_override and limit_override > 0 else self.default_rpm
        ts = now if now is not None else time.monotonic()
        cutoff = ts - self.window_seconds
        bucket = self._hits[user_id]
        while bucket and bucket[0] < cutoff:
            bucket.popleft()
        if len(bucket) >= limit:
            self.total_blocked += 1
            return False
        bucket.append(ts)
        return True
