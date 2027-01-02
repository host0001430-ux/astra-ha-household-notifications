"""Local Home Assistant event voice bridge for Astra 0.2.8.

Requires Python 3.11+, astra-plugin-sdk 0.6.6 and websockets 16.

Configuration keys:
    enabled     Boolean, defaults to False.
    port        Integer, defaults to 8123.
    token       Home Assistant access token, required when enabled.
    allow_test  Boolean: when True accept only explicitly labeled test events.
    route       command (default) or voice, never both.
    enable_dp28  Boolean, explicit opt-in; production voice only, default False.

Event data includes kind, event_id and a validated details snapshot.
"""

from __future__ import annotations

import asyncio
import json
import hashlib
import logging
import math
import os
import re
import sqlite3
import stat
import sys
from collections import deque
from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone
from pathlib import Path
from types import MappingProxyType
from typing import Any

from astra_plugin_sdk import Plugin, trigger
from websockets.asyncio.client import ClientConnection, connect


PLUGIN_ID = "ha-household-notifications"
EVENT_TYPE = "household_notification"
SUBSCRIPTION_ID = 1
DEFAULT_PORT = 8123
MAX_MESSAGE_SIZE = 32 * 1024
MAX_QUEUE = 8  # bounded WebSocket transport queue
MAX_PENDING_APPLIANCE = 8
MAX_PENDING_MAINTENANCE = 6
MAINTENANCE_GATE_ENTITY = "input_boolean.astra_maintenance_voice_enabled"
GATE_CHECK_TIMEOUT = 2.0
MAX_GATE_HEADERS = 8 * 1024
MAX_GATE_BODY = 16 * 1024
OPEN_TIMEOUT = 5
HANDSHAKE_TIMEOUT = 5
CLOSE_TIMEOUT = 2
SPEAK_TIMEOUT = 30
STOP_TIMEOUT = 2
MIN_BACKOFF = 2
MAX_BACKOFF = 30
MAX_EVENT_AGE = timedelta(seconds=90)
MAX_CLOCK_SKEW = timedelta(seconds=2)
MAX_DEDUPE_ROWS = 4096
MAX_INCIDENT_ROWS = 256
MIN_DISPATCH_INTERVAL = 15
# Each reminder kind is independent and cannot consume the existing appliance rate budget.
MAINTENANCE_INTERVAL = 23 * 60 * 60
DEDUPE_RETENTION_SECONDS = 24 * 60 * 60
MAX_TOKEN_LENGTH = 8192

PHRASES = MappingProxyType(
    {
        "washer_finish": "Стирка завершена. Можно доставать бельё.",
        "washer_fault": "Стиральная машина сообщила об ошибке. Проверьте её, пожалуйста.",
        "vacuum_return": "Робот-пылесос вернулся на зарядную станцию.",
        "test": "Это тестовое уведомление Астры. Проверка голосовых оповещений.",
        "maintenance_side_brush": "Показание ресурса боковой щётки робота-пылесоса требует внимания. Осмотрите щётку.",
        "maintenance_rolling_brush": "Показание ресурса основной щётки робота-пылесоса требует внимания. Осмотрите щётку.",
        "maintenance_filter": "Показание ресурса фильтра робота-пылесоса требует внимания. Проверьте фильтр.",
        "maintenance_drum": "Показание счётчика очистки барабана стиральной машины требует внимания.",
        "maintenance_detergent": "Показание датчика моющего средства стиральной машины требует внимания. Проверьте его наличие.",
        "maintenance_softener": "Показание датчика кондиционера стиральной машины требует внимания. Проверьте его наличие.",
    }
)

MAINTENANCE_KINDS = frozenset({
    "maintenance_side_brush", "maintenance_rolling_brush", "maintenance_filter",
    "maintenance_drum", "maintenance_detergent", "maintenance_softener",
})
DEVICE_NAMES = MappingProxyType({
    "washer_finish": "Стиральная машина", "washer_fault": "Стиральная машина",
    "vacuum_return": "Робот-пылесос", "test": "Тест",
    "maintenance_side_brush": "Робот-пылесос", "maintenance_rolling_brush": "Робот-пылесос",
    "maintenance_filter": "Робот-пылесос", "maintenance_drum": "Стиральная машина",
    "maintenance_detergent": "Стиральная машина", "maintenance_softener": "Стиральная машина",
})
_MAINTENANCE_ID = re.compile(r"alert-maint-[a-f0-9]{64}", re.ASCII)

_ID_PATTERN = re.compile(r"[A-Za-z0-9_-]{16,80}", re.ASCII)
_TIMESTAMP_PATTERN = re.compile(
    r"[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}:[0-9]{2}"
    r"(?:\.[0-9]{1,6})?(?:Z|[+-][0-9]{2}:[0-9]{2})",
    re.ASCII,
)

# A private disabled logger prevents websocket frame and handshake logging
# even when the host enables debug logging on the root logger.
_WS_LOGGER = logging.Logger(PLUGIN_ID + ".websocket")
_WS_LOGGER.disabled = True
_WS_LOGGER.propagate = False


def valid_port(value: object) -> bool:
    return type(value) is int and 1 <= value <= 65535


def websocket_url(port: int = DEFAULT_PORT) -> str:
    if not valid_port(port):
        raise ValueError("Invalid loopback port")
    return f"ws://127.0.0.1:{port}/api/websocket"


def valid_token(value: object) -> bool:
    return (
        type(value) is str
        and 1 <= len(value) <= MAX_TOKEN_LENGTH
        and value.isascii()
        and value.isprintable()
        and not any(character.isspace() for character in value)
    )


@dataclass(frozen=True, slots=True)
class Config:
    enabled: bool = False
    port: int = DEFAULT_PORT
    token: str = field(default="", repr=False)
    allow_test: bool = True
    route: str = "command"
    entity_id: str = ""
    enable_dp28: bool = False

    def __post_init__(self) -> None:
        if (type(self.enabled) is not bool or type(self.allow_test) is not bool
                or type(self.enable_dp28) is not bool):
            raise ValueError("Invalid configuration flag")
        if self.route not in ("voice", "command"):
            raise ValueError("Invalid route")
        if type(self.entity_id) is not str or (self.entity_id and re.fullmatch(r"sensor\.[a-z0-9_]{1,100}",self.entity_id,re.ASCII) is None) or (self.enabled and not self.entity_id):
            raise ValueError("A single dedicated sensor entity is required")
        if not valid_port(self.port):
            raise ValueError("Invalid loopback port")
        if type(self.token) is not str:
            raise ValueError("Invalid access token")
        if (self.enabled or self.token) and not valid_token(self.token):
            raise ValueError("Invalid access token")

    @classmethod
    def from_mapping(cls, raw: object) -> Config:
        if type(raw) is not dict:
            raise ValueError("Expected configuration object")
        if raw.keys() - {"enabled", "port", "token", "allow_test", "route", "entity_id", "enable_dp28"}:
            raise ValueError("Unknown configuration field")
        return cls(
            enabled=raw.get("enabled", False),
            port=raw.get("port", DEFAULT_PORT),
            token=raw.get("token", ""),
            allow_test=raw.get("allow_test", True),
            route=raw.get("route", "command"),
            entity_id=raw.get("entity_id",""),
            enable_dp28=raw.get("enable_dp28",False),
        )

    @property
    def dp28_active(self) -> bool:
        # Test-only/command/disabled modes never subscribe to real incidents.
        return self.enabled and self.enable_dp28 and not self.allow_test and self.route == "voice"

    @property
    def url(self) -> str:
        return websocket_url(self.port)


@dataclass(frozen=True, slots=True)
class Alert:
    event_id: str
    kind: str
    fired_at: datetime

    details: dict = field(default_factory=dict)

    @property
    def phrase(self) -> str:
        parts = [PHRASES[self.kind]]
        d = self.details
        if "progress_percent" in d:
            parts.append(f"Прогресс: {d['progress_percent']:g} процентов.")
        if "battery" in d:
            parts.append(f"Заряд: {d['battery']:g} процентов.")
        if "cleaning_time" in d:
            parts.append(f"Последняя уборка: {d['cleaning_time']:g} минут.")
        return " ".join(parts)

    def payload(self) -> dict:
        return {"event_id": hashlib.sha256(self.event_id.encode("ascii")).hexdigest(), "kind": self.kind,
                "occurred_at": self.fired_at.isoformat(),
                "device": DEVICE_NAMES[self.kind],
                "speech": self.phrase, "details": dict(self.details)}


# Generic bounded facts only; no manufacturer-specific codes or free text.
def validate_details(kind: str, raw: object) -> dict | None:
    if type(raw) is not dict:
        return None
    if kind in MAINTENANCE_KINDS:
        return {} if raw == {} else None
    permitted={"washer_finish":set(), "washer_fault":{"progress_percent"},
               "vacuum_return":{"battery","cleaning_time"}, "test":set()}.get(kind)
    if permitted is None or set(raw)-permitted:
        return None
    result={}
    for key,value in raw.items():
        bound=10080 if key=="cleaning_time" else 100
        if type(value) not in (int,float) or not 0<=value<=bound or (type(value) is float and not math.isfinite(value)):
            return None
        result[key]=value
    return result


def parse_timestamp(value: object) -> datetime | None:
    if type(value) is not str or _TIMESTAMP_PATTERN.fullmatch(value) is None:
        return None
    if value[-1] != "Z":
        if int(value[-5:-3]) > 23 or int(value[-2:]) > 59:
            return None
    try:
        return datetime.fromisoformat(value).astimezone(timezone.utc)
    except (ValueError, OverflowError):
        return None


def is_fresh(fired_at: datetime, now: datetime) -> bool:
    if fired_at.utcoffset() is None or now.utcoffset() is None:
        return False
    try:
        age = now.astimezone(timezone.utc) - fired_at.astimezone(timezone.utc)
    except (ValueError, OverflowError):
        return False
    return -MAX_CLOCK_SKEW <= age <= MAX_EVENT_AGE


def in_speaking_hours(local_now: datetime) -> bool:
    return 8 <= local_now.hour < 22


def validate_event(
    event: object,
    config: Config,
    now: datetime | None = None,
) -> Alert | None:
    """Validate the inner HA event. An injected aware clock supports unit tests."""
    if type(event) is not dict or event.get("event_type") != EVENT_TYPE:
        return None

    data = event.get("data")
    if type(data) is not dict or data.keys() - {"kind", "event_id", "details"} or not {"kind", "event_id"} <= data.keys():
        return None

    kind = data["kind"]
    if type(kind) is not str or kind not in PHRASES:
        return None
    if kind == "test":
        if not config.allow_test:
            return None
    elif config.allow_test or event.get("origin") != "LOCAL":
        return None

    event_id = data["event_id"]
    if type(event_id) is not str or _ID_PATTERN.fullmatch(event_id) is None:
        return None

    if kind in MAINTENANCE_KINDS and _MAINTENANCE_ID.fullmatch(event_id) is None:
        return None
    if kind not in MAINTENANCE_KINDS and event_id.startswith("alert-maint-"):
        return None
    fired_at = parse_timestamp(event.get("time_fired"))
    if fired_at is None:
        return None
    if now is None:
        now = datetime.now(timezone.utc)
    if not is_fresh(fired_at, now):
        return None
    details = validate_details(kind, data.get("details", {}))
    if details is None:
        return None
    return Alert(event_id=event_id, kind=kind, fired_at=fired_at, details=details)


def eligible_to_speak(alert: Alert, local_now: datetime) -> bool:
    return in_speaking_hours(local_now) and is_fresh(alert.fired_at, local_now)


def next_backoff(delay: int) -> int:
    return min(MAX_BACKOFF, max(MIN_BACKOFF, delay * 2))


def database_path(appdata: str | None) -> Path:
    if not appdata or "\x00" in appdata:
        raise ValueError("Missing per-user application data directory")
    root = Path(appdata)
    if not root.is_absolute() or ".." in root.parts:
        raise ValueError("Invalid application data directory")
    if os.name == "nt" and not re.fullmatch(r"[A-Za-z]:", root.drive):
        raise ValueError("Local application data drive required")
    return root / "Astra" / PLUGIN_ID / "events.sqlite3"


def acquire_owner(path: Path) -> int:
    """Exclusive non-blocking local process ownership; no stale PID lease.

    Keep the lock file and descriptor for the DB owner's lifetime. Closing
    or process death releases the OS lock, not the file name. Never unlink it.
    """
    lock = path.with_name(path.name + ".owner.lock")
    if lock.is_symlink():
        raise OSError("Invalid ownership file")
    flags = os.O_RDWR | os.O_CREAT | getattr(os, "O_NOFOLLOW", 0) | getattr(os, "O_BINARY", 0)
    fd = os.open(lock, flags, 0o600)
    try:
        info = os.fstat(fd)
        if not stat.S_ISREG(info.st_mode) or info.st_nlink != 1 or lock.is_symlink():
            raise OSError("Invalid ownership file")
        if os.name == "nt":
            import msvcrt
            os.lseek(fd, 0, os.SEEK_SET)
            # Windows permits locking beyond EOF. No write to a competitor's file.
            msvcrt.locking(fd, msvcrt.LK_NBLCK, 1)
        elif os.name == "posix":
            import fcntl
            fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
        else:
            raise OSError("Unsupported ownership lock")
        return fd
    except BaseException:
        os.close(fd)
        raise


class DedupeStore:
    """Commit a claim before speech. A failed or uncertain attempt stays claimed."""

    def __init__(self) -> None:
        self._db: sqlite3.Connection | None = None
        self.incident_store_failed = False
        self._owner: int | None = None

    def open(self) -> None:
        if self._owner is not None or self._db is not None:
            raise RuntimeError("Ownership already held")
        path = database_path(os.environ.get("APPDATA"))
        path.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
        owner = acquire_owner(path)
        db = None
        try:
            db = sqlite3.connect(path, timeout=0.2, isolation_level=None)
            db.execute("PRAGMA trusted_schema = OFF")
            mode = db.execute("PRAGMA journal_mode = DELETE").fetchone()
            if mode != ("delete",):
                raise sqlite3.DatabaseError("Durable journal unavailable")
            db.execute("PRAGMA synchronous = FULL")
            db.execute("PRAGMA temp_store = MEMORY")
            db.execute(
                """
                CREATE TABLE IF NOT EXISTS claims (
                    event_id TEXT PRIMARY KEY NOT NULL,
                    claimed_at INTEGER NOT NULL,
                    kind TEXT NOT NULL,
                    disposition TEXT NOT NULL
                ) WITHOUT ROWID
                """
            )
            if db.execute("PRAGMA quick_check(1)").fetchone() != ("ok",):
                raise sqlite3.DatabaseError("Invalid deduplication database")
            # Only the OS-lock owner may abandon crash leftovers. A competitor
            # never reaches the DB, so cannot clear a live owner's queue.
            db.execute("UPDATE claims SET disposition='abandoned_before_dispatch' WHERE disposition='queued'")
        except BaseException:
            try:
                if db is not None:
                    db.close()
            finally:
                os.close(owner)
            raise
        self._owner = owner
        self._db = db

    @staticmethod
    def _rate_disposition(db, now_seconds: int, kind: str, disposition: str) -> str:
        if disposition != "attempt_reserved":
            return disposition
        if kind in MAINTENANCE_KINDS:
            last = db.execute(
                "SELECT MAX(claimed_at) FROM claims WHERE disposition='attempt_reserved' AND kind=?",
                (kind,),
            ).fetchone()[0]
            threshold = MAINTENANCE_INTERVAL
        else:
            kinds = tuple(sorted(MAINTENANCE_KINDS))
            placeholders = ",".join("?" for _ in kinds)
            last = db.execute(
                "SELECT MAX(claimed_at) FROM claims WHERE disposition='attempt_reserved' AND kind NOT IN (" + placeholders + ")",
                kinds,
            ).fetchone()[0]
            # The existing durable schema stores whole seconds. A full extra
            # second conservatively ensures the real interval is at least the
            # configured value even at a fractional timestamp; no DB migration.
            threshold = MIN_DISPATCH_INTERVAL + 1
        return "rate_suppressed" if last is not None and now_seconds-last < threshold else disposition

    def claim(self, event_id: str, now_seconds: int, kind: str, disposition: str) -> str | None:
        db = self._db
        if db is None:
            return None
        db.execute("BEGIN IMMEDIATE")
        try:
            db.execute(
                "DELETE FROM claims WHERE claimed_at < ?",
                (now_seconds - DEDUPE_RETENTION_SECONDS,),
            )
            disposition = self._rate_disposition(db, now_seconds, kind, disposition)
            # Preserve live claims when full. Dropping a new event is safer
            # than evicting an ID that could still be replayed.
            cursor = db.execute(
                """
                INSERT INTO claims (event_id, claimed_at, kind, disposition)
                SELECT ?, ?, ?, ?
                WHERE (SELECT COUNT(*) FROM claims
                       WHERE (kind = 'incident_v2') = ?) < ?
                ON CONFLICT(event_id) DO NOTHING
                """,
                (hashlib.sha256(event_id.encode('ascii')).hexdigest(), now_seconds, kind, disposition,
                 int(kind == "incident_v2"),
                 MAX_INCIDENT_ROWS if kind == "incident_v2" else MAX_DEDUPE_ROWS),
            )
            inserted = cursor.rowcount == 1
            db.commit()
            return disposition if inserted else None
        except BaseException:
            db.rollback()
            raise

    def settle(self, event_id: str, now_seconds: int, kind: str, disposition: str) -> str | None:
        """Atomically transition a queued ingress claim. Never recreate/retry one."""
        db = self._db
        if db is None:
            return None
        digest = hashlib.sha256(event_id.encode("ascii")).hexdigest()
        db.execute("BEGIN IMMEDIATE")
        try:
            row = db.execute(
                "SELECT kind, disposition FROM claims WHERE event_id=?", (digest,)
            ).fetchone()
            if row != (kind, "queued"):
                db.commit()
                return None
            disposition = self._rate_disposition(db, now_seconds, kind, disposition)
            if disposition == "rate_suppressed" and kind not in MAINTENANCE_KINDS:
                # The event remains atomically claimed as queued, NOT as an
                # attempted delivery. A serial worker may retry this reservation
                # while it is still fresh, connected and eligible.
                db.commit()
                return "rate_deferred"
            cursor = db.execute(
                "UPDATE claims SET claimed_at=?, disposition=? WHERE event_id=? AND kind=? AND disposition='queued'",
                (now_seconds, disposition, digest, kind),
            )
            changed = cursor.rowcount == 1
            db.commit()
            return disposition if changed else None
        except BaseException:
            db.rollback()
            raise

    def mark_not_dispatched(self, event_id: str, kind: str) -> None:
        # Used only before *any* speech/trigger RPC can have been attempted.
        db = self._db
        if db is not None:
            db.execute(
                "UPDATE claims SET disposition='final_gate_suppressed' "
                "WHERE event_id=? AND kind=? AND disposition='attempt_reserved'",
                (hashlib.sha256(event_id.encode("ascii")).hexdigest(), kind),
            )

    def close(self) -> None:
        db, self._db = self._db, None
        owner, self._owner = self._owner, None
        try:
            if db is not None:
                db.close()
        finally:
            if owner is not None:
                os.close(owner)


class _NoRedirectConnect(connect):
    """websockets 16 calls process_redirect before following a Location."""

    def process_redirect(self, exc: Exception) -> Exception:
        return exc


class _ProtocolError(Exception):
    pass


def _unique_object(pairs: list[tuple[str, Any]]) -> dict[str, Any]:
    result: dict[str, Any] = {}
    for key, value in pairs:
        if key in result:
            raise ValueError("Duplicate JSON field")
        result[key] = value
    return result


def _reject_constant(_value: str) -> None:
    raise ValueError("Invalid JSON constant")


def decode_message(raw: object) -> dict[str, Any] | None:
    if type(raw) is not str:
        return None
    try:
        message = json.loads(
            raw,
            object_pairs_hook=_unique_object,
            parse_constant=_reject_constant,
        )
    except (ValueError, RecursionError, OverflowError):
        return None
    return message if type(message) is dict else None


async def read_maintenance_gate(settings: Config) -> str:
    """Read only the fixed HA activation helper on the already authorized loopback.
    
    No arbitrary path or host, no redirect/proxy, no broad state request.
    Strict bounded HTTP/JSON; only the boolean state is retained. An unreachable,
    absent/unknown, malformed, redirected or otherwise uncertain response fails closed.
    """
    if not settings.enabled or not valid_port(settings.port) or not valid_token(settings.token):
        return "unavailable"
    writer = None
    try:
        async with asyncio.timeout(GATE_CHECK_TIMEOUT):
            reader, writer = await asyncio.open_connection(
                "127.0.0.1", settings.port, limit=MAX_GATE_HEADERS
            )
            request = (
                f"GET /api/states/{MAINTENANCE_GATE_ENTITY} HTTP/1.1\r\n"
                f"Host: 127.0.0.1:{settings.port}\r\n"
                f"Authorization: Bearer {settings.token}\r\n"
                "Accept: application/json\r\n"
                "Accept-Encoding: identity\r\nConnection: close\r\n\r\n"
            ).encode("ascii")
            writer.write(request)
            await writer.drain()
            header = await reader.readuntil(b"\r\n\r\n")
            if len(header) > MAX_GATE_HEADERS:
                return "unavailable"
            lines = header[:-4].split(b"\r\n")
            status = lines[0].split(b" ", 2)
            if len(status) < 2 or status[0] not in (b"HTTP/1.1", b"HTTP/1.0") or status[1] != b"200":
                return "unavailable"
            critical: dict[bytes, bytes] = {}
            for line in lines[1:]:
                name, separator, value = line.partition(b":")
                if not separator or re.fullmatch(rb"[A-Za-z0-9-]+", name) is None:
                    return "unavailable"
                name = name.lower()
                if name in (b"content-length", b"content-type", b"transfer-encoding", b"content-encoding"):
                    if name in critical:
                        return "unavailable"
                    critical[name] = value.strip()
            if b"transfer-encoding" in critical or critical.get(b"content-encoding", b"identity").lower() != b"identity":
                return "unavailable"
            if critical.get(b"content-type", b"").split(b";", 1)[0].strip().lower() != b"application/json":
                return "unavailable"
            raw_length = critical.get(b"content-length", b"")
            if re.fullmatch(rb"[0-9]{1,5}", raw_length) is None:
                return "unavailable"
            length = int(raw_length)
            if not 0 < length <= MAX_GATE_BODY:
                return "unavailable"
            body = decode_message((await reader.readexactly(length)).decode("utf-8"))
            if body is None or body.get("entity_id") != MAINTENANCE_GATE_ENTITY:
                return "unavailable"
            state = body.get("state")
            return state if type(state) is str and state in ("on", "off") else "unavailable"
    except asyncio.CancelledError:
        raise
    except Exception:
        # Never report HTTP headers, credentials, response body or exception.
        return "unavailable"
    finally:
        if writer is not None:
            writer.close()
            try:
                async with asyncio.timeout(0.25):
                    await writer.wait_closed()
            except asyncio.CancelledError:
                raise
            except Exception:
                pass


def is_subscription_message(message: dict[str, Any], message_type: str) -> bool:
    return (
        message.get("type") == message_type
        and type(message.get("id")) is int
        and message["id"] == SUBSCRIPTION_ID
    )


async def authenticate_and_subscribe(ws: ClientConnection, token: str, entity_id: str) -> None:
    async with asyncio.timeout(HANDSHAKE_TIMEOUT):
        greeting = decode_message(await ws.recv())
        if greeting is None or greeting.get("type") != "auth_required":
            raise _ProtocolError("Authentication challenge required")

        await ws.send(json.dumps({"type": "auth", "access_token": token}))
        authenticated = decode_message(await ws.recv())
        if authenticated is None or authenticated.get("type") != "auth_ok":
            raise _ProtocolError("Authentication failed")

        await ws.send(
            json.dumps(
                {
                    "id": SUBSCRIPTION_ID,
                    "type": "subscribe_entities",
                    "entity_ids": [entity_id],
                }
            )
        )
        result = decode_message(await ws.recv())
        if (
            result is None
            or not is_subscription_message(result, "result")
            or result.get("success") is not True
        ):
            raise _ProtocolError("Subscription failed")


class EntityTracker:
    """One entity, no replay. Accept only atomic s+snapshot change.
    Initial add/restored state establishes a baseline, never emits.
    Metadata/partial patches cannot synthesize an event from stale attributes.
    """
    def __init__(self, entity_id):
        self.entity_id=entity_id
        self.baseline = False
        self.state = None

    def feed(self, raw, settings, now=None):
        m = decode_message(raw)
        if m is None or not is_subscription_message(m, "event"):
            raise _ProtocolError("Invalid subscription frame")
        e = m.get("event")
        if type(e) is not dict or len(e)!=1:
            raise _ProtocolError("Invalid compressed diff")
        if "a" in e:
            a=e["a"]
            if type(a) is not dict or set(a)-{self.entity_id}:
                raise _ProtocolError("Unexpected entity add")
            item=a.get(self.entity_id)
            if item is None:
                self.baseline=False;self.state=None
                return None
            if type(item) is not dict or type(item.get("s")) is not str or type(item.get("a")) is not dict:
                raise _ProtocolError("Invalid entity baseline")
            self.baseline=True;self.state=item["s"]
            return None
        if "r" in e:
            if e["r"] != [self.entity_id]:
                raise _ProtocolError("Unexpected entity removal")
            self.baseline=False;self.state=None
            return None
        c=e.get("c")
        if type(c) is not dict or set(c)!={self.entity_id}:
            raise _ProtocolError("Unexpected entity change")
        diff=c[self.entity_id]
        if type(diff) is not dict or set(diff)-{"+","-"} or type(diff.get("+")) is not dict:
            raise _ProtocolError("Invalid entity diff")
        add=diff["+"]
        remove=diff.get("-",{})
        if type(remove) is not dict or set(remove)-{"a"} or ("a" in remove and (type(remove["a"]) is not list or not all(type(k) is str for k in remove["a"]))):
            raise _ProtocolError("Invalid removal diff")
        if "a" in add and type(add["a"]) is not dict:
            raise _ProtocolError("Invalid attribute change")
        if "s" not in add:
            # Metadata or attribute-only diff: never emit, and if the
            # snapshot itself changes without matching new state, discard.
            if "snapshot" in add.get("a",{}) or "snapshot" in remove.get("a",[]):
                self.baseline=False;self.state=None
            return None
        state=add["s"]
        if type(state) is not str:
            raise _ProtocolError("Invalid state")
        old=self.state
        was=self.baseline
        self.state=state
        snapshot=add.get("a",{}).get("snapshot")
        # Sensor contract updates state and whole snapshot in same HA write.
        if "snapshot" in remove.get("a",[]) or type(snapshot) is not dict:
            self.baseline=False
            return None
        if set(snapshot)!={"kind","event_id","occurred_at","details"} or snapshot["event_id"]!=state:
            return None
        kind=snapshot["kind"]
        if type(kind) is not str or (kind=="test" and not state.startswith("test-")) or (kind!="test" and state.startswith("test-")):
            return None
        alert=validate_event({"event_type":EVENT_TYPE,"origin":"LOCAL","time_fired":snapshot["occurred_at"],
                              "data":{"kind":kind,"event_id":state,"details":snapshot["details"]}},settings,now)
        if alert is None:
            return None
        if not was:
            # Recover a coherent baseline, never emit the recovery snapshot.
            self.baseline=True
            return None
        if state==old:
            return None
        return alert


@dataclass(frozen=True, slots=True)
class PendingAlert:
    alert: Alert
    deadline: float


def guarded(store, operation, *args):
    # mark_not_dispatched(id,kind) vs claim/settle(id,seconds,kind,disposition).
    kind = args[1] if len(args)==2 else args[2]
    if kind != "incident_v2":
        return operation(*args)
    if store.incident_store_failed:
        return None
    try:
        return operation(*args)
    except (sqlite3.Error, OSError):
        # An uncertain reservation stays terminal. Disable only this source
        # class until a new session, without dropping pending v1 traffic.
        store.incident_store_failed = True
        return None


class DispatchQueue:
    """Connection-local, bounded queue. No replay across disconnect or restart."""
    def __init__(self) -> None:
        self.faults: deque[PendingAlert] = deque()
        self.appliances: deque[PendingAlert] = deque()
        self.maintenance: deque[PendingAlert] = deque()
        self.ready = asyncio.Event()
        self.closed = False

    def _terminal(self, pending: PendingAlert, store: DedupeStore, now: datetime, reason: str) -> None:
        a = pending.alert
        guarded(store, store.settle, a.event_id, int(now.timestamp()), a.kind, reason)

    def expire(self, store: DedupeStore, now: datetime, monotonic: float) -> None:
        for lane in (self.faults, self.appliances, self.maintenance):
            kept = deque()
            while lane:
                item = lane.popleft()
                if monotonic > item.deadline or not is_fresh(item.alert.fired_at, now):
                    self._terminal(item, store, now, "queue_expired")
                else:
                    kept.append(item)
            lane.extend(kept)

    def offer(self, alert: Alert, store: DedupeStore, now: datetime, monotonic: float) -> bool:
        if self.closed:
            guarded(store, store.claim, alert.event_id, int(now.timestamp()), alert.kind, "connection_lost")
            return False
        self.expire(store, now, monotonic)
        if guarded(store, store.claim, alert.event_id, int(now.timestamp()), alert.kind, "queued") != "queued":
            return False
        # Both wall time and monotonic deadline are checked before dispatch.
        # A backwards wall clock must never extend the event's remaining TTL.
        age = max(timedelta(0), now.astimezone(timezone.utc) - alert.fired_at)
        remaining = max(0.0, (MAX_EVENT_AGE - age).total_seconds())
        item = PendingAlert(alert, monotonic + remaining)
        if alert.kind in MAINTENANCE_KINDS:
            # Keep one pending per kind, but retain the genuinely freshest
            # validated event. Never let a nearly-expiring older item swallow
            # a later condition fact. Replacement stays in the same lane slot.
            for index, old in enumerate(self.maintenance):
                if old.alert.kind == alert.kind:
                    if self._fresher(item, old):
                        self._terminal(old, store, now, "maintenance_superseded")
                        self.maintenance[index] = item
                        self.ready.set()
                        return True
                    self._terminal(item, store, now, "maintenance_pending_coalesced")
                    return False
            if len(self.maintenance) >= MAX_PENDING_MAINTENANCE:
                self._terminal(item, store, now, "queue_full")
                return False
            self.maintenance.append(item)
        else:
            # New incidents may never evict v1. Yield their slot to legacy
            # traffic if the shared queue is saturated.
            if len(self.faults) + len(self.appliances) >= MAX_PENDING_APPLIANCE and type(alert) is not Incident:
                victim = next((x for x in reversed(self.faults) if type(x.alert) is Incident), None)
                if victim is not None:
                    self.faults.remove(victim)
                    self._terminal(victim, store, now, "legacy_capacity")
            if len(self.faults) + len(self.appliances) >= MAX_PENDING_APPLIANCE:
                if alert.kind == "washer_fault" and self.appliances:
                    evicted = self.appliances.popleft()
                    self._terminal(evicted, store, now, "priority_evicted")
                else:
                    self._terminal(item, store, now, "queue_full")
                    return False
            (self.faults if alert.kind in ("washer_fault","incident_v2") else self.appliances).append(item)
        self.ready.set()
        return True

    @staticmethod
    def _fresher(candidate: PendingAlert, existing: PendingAlert) -> bool:
        return (
            candidate.alert.fired_at > existing.alert.fired_at
            and candidate.deadline > existing.deadline
        )

    def superseded_during_check(
        self, item: PendingAlert, store: DedupeStore, now: datetime, monotonic: float,
    ) -> bool:
        self.expire(store, now, monotonic)
        if any(
            x.alert.kind == item.alert.kind and self._fresher(x, item)
            for x in self.maintenance
        ):
            self._terminal(item, store, now, "maintenance_superseded")
            return True
        return False

    def defer_for_appliance(
        self, item: PendingAlert, store: DedupeStore, now: datetime, monotonic: float,
    ) -> None:
        """A not-yet-attempted maintenance item yields to a newly queued appliance."""
        if self.closed:
            self._terminal(item, store, now, "connection_lost")
            return
        if monotonic > item.deadline or not is_fresh(item.alert.fired_at, now):
            self._terminal(item, store, now, "queue_expired")
            return
        self.expire(store, now, monotonic)
        for index, other in enumerate(self.maintenance):
            if other.alert.kind == item.alert.kind:
                if self._fresher(other, item):
                    self._terminal(item, store, now, "maintenance_superseded")
                    return
                self._terminal(other, store, now, "maintenance_pending_coalesced")
                del self.maintenance[index]
                break
        if len(self.maintenance) >= MAX_PENDING_MAINTENANCE:
            self._terminal(item, store, now, "queue_full")
            return
        # The item was already the oldest in the maintenance lane.
        self.maintenance.appendleft(item)
        self.ready.set()

    def defer_for_rate(
        self, item: PendingAlert, store: DedupeStore, now: datetime, monotonic: float,
    ) -> bool:
        # Called synchronously after an appliance was popped and reserve was
        # deferred. No await occurs before re-inserting, so the prior slot is
        # still available; a higher-priority fault may enter during the wait.
        if self.closed:
            self._terminal(item, store, now, "connection_lost")
            return False
        if monotonic >= item.deadline or not is_fresh(item.alert.fired_at, now):
            self._terminal(item, store, now, "queue_expired")
            return False
        if item.alert.kind in MAINTENANCE_KINDS or len(self.faults) + len(self.appliances) >= MAX_PENDING_APPLIANCE:
            self._terminal(item, store, now, "queue_full")
            return False
        lane = self.faults if item.alert.kind in ("washer_fault","incident_v2") else self.appliances
        lane.appendleft(item)
        self.ready.set()
        return True

    async def get(self) -> PendingAlert | None:
        while True:
            if self.closed:
                return None
            # No await between checking the lanes and clearing the event:
            # producer and consumer share a single asyncio event loop.
            for lane in (self.faults, self.appliances, self.maintenance):
                if lane:
                    return lane.popleft()
            self.ready.clear()
            await self.ready.wait()

    def close(self) -> None:
        self.closed = True
        self.ready.set()

    def drain(self, store: DedupeStore, now: datetime, reason: str) -> None:
        for lane in (self.faults, self.appliances, self.maintenance):
            while lane:
                item = lane.popleft()
                self._terminal(item, store, now, reason)


from .incident import Channel, Incident
from .bridge import Bridge


class HouseholdVoice(Plugin):
    # Only the statically reviewed DP28 bridge is exposed; no arbitrary source factories.
    def __init__(self) -> None:
        super().__init__()
        self._settings = Config()
        self._lifecycle = asyncio.Lock()
        self._started = False
        self._shutdown = False
        self._worker: asyncio.Task[None] | None = None
        self._receiver: asyncio.Task[None] | None = None
        self._dispatcher: asyncio.Task[None] | None = None
        self._speaking = False
        self._test_claimed = False
        # Retained across configuration changes and reconnects in this host.
        self._next_appliance_attempt = 0.0

    @trigger("Событие умного дома", fields=[])
    def on_household_event(self):
        pass

    async def on_config_changed(self, config: dict[str, Any]) -> None:
        try:
            settings = Config.from_mapping(config)
        except (TypeError, ValueError):
            settings = Config()

        async with self._lifecycle:
            if self._shutdown:
                return
            if settings == self._settings:
                return
            self._settings = settings
            await self._cancel_worker()
            self._start_worker()

    async def on_start(self) -> None:
        async with self._lifecycle:
            if self._shutdown or self._started:
                return
            self._started = True
            self._start_worker()

    async def on_shutdown(self) -> None:
        # Publish shutdown before waiting for a concurrent configuration change.
        self._shutdown = True
        async with self._lifecycle:
            self._started = False
            self._settings = Config()
            await self._cancel_worker()

    def _start_worker(self) -> None:
        if (
            self._started
            and not self._shutdown
            and self._settings.enabled
            and self._worker is None
        ):
            self._worker = asyncio.create_task(
                self._run_bridge(self._settings),
                name=PLUGIN_ID,
            )

    async def _cancel_worker(self) -> None:
        # The worker never acquires the lifecycle lock, including during cleanup.
        worker = self._worker
        if worker is None:
            return
        if not worker.done() and not worker.cancelling():
            worker.cancel()
        try:
            await asyncio.gather(worker, return_exceptions=True)
        finally:
            if worker.done():
                self._worker = None

    def _active(self, settings: Config) -> bool:
        return (
            self._started
            and not self._shutdown
            and self._settings is settings
            and self._worker is not None
            and asyncio.current_task() in (self._worker, self._receiver, self._dispatcher)
            and not self._worker.cancelling()
            and not asyncio.current_task().cancelling()
        )

    async def _stop_own(self) -> None:
        if not self._speaking or self.host is None:
            return
        try:
            async with asyncio.timeout(STOP_TIMEOUT):
                await self.host.stop_speaking()
        except Exception:
            pass

    async def _speak_once(self, phrase: str) -> None:
        host = self.host
        if host is None:
            return
        self._speaking = True
        try:
            async with asyncio.timeout(SPEAK_TIMEOUT):
                # Every RPC outcome is terminal for the committed event ID.
                await host.speak(phrase)
        except asyncio.CancelledError:
            await self._stop_own()
            raise
        except Exception:
            await self._stop_own()
        finally:
            self._speaking = False

    def _ingest(
        self, raw: str | bytes, settings: Config, store: DedupeStore,
        tracker: EntityTracker, queue: DispatchQueue,
    ) -> None:
        alert = tracker.feed(raw, settings)
        if alert is None or not self._active(settings):
            return
        now = datetime.now().astimezone()
        disposition = None
        if not is_fresh(alert.fired_at, now):
            disposition = "ingress_expired"
        elif not in_speaking_hours(now):
            disposition = "quiet_suppressed"
        elif self.host is None:
            disposition = "host_unavailable"
        elif settings.route == "command" and "on_household_event" not in self.active_triggers:
            disposition = "no_active_trigger"
        elif alert.kind == "test" and self._test_claimed:
            disposition = "test_suppressed"
        if disposition is not None:
            guarded(store, store.claim, alert.event_id, int(now.timestamp()), alert.kind, disposition)
            return
        admitted = queue.offer(alert, store, now, asyncio.get_running_loop().time())
        if admitted and alert.kind == "test":
            self._test_claimed = True

    async def _receive_loop(
        self, ws: ClientConnection, settings: Config, store: DedupeStore,
        tracker: EntityTracker, queue: DispatchQueue,
    ) -> None:
        bridge=getattr(queue,"bridge",None)
        try:
            if bridge:
                await bridge.start()
            while self._active(settings):
                raw = await ws.recv()
                if bridge:
                    msg=decode_message(raw)
                    if msg and type(msg.get("id")) is int and msg["id"]>1:
                        if len(raw.encode())<=4096:
                            bridge.feed(msg)
                        else:
                            bridge.close()
                        continue
                if not self._active(settings):
                    return
                self._ingest(raw, settings, store, tracker, queue)
        finally:
            # Stop the next dispatch immediately when transport ends; existing
            # accepted speech may finish without using a global stop operation.
            queue.close()

    async def _dispatch_loop(
        self, settings: Config, store: DedupeStore, queue: DispatchQueue,
    ) -> None:
        while self._active(settings):
            item = await queue.get()
            if item is None:
                return
            alert = item.alert
            now = datetime.now().astimezone()
            if not self._active(settings):
                disposition = "shutdown_dropped"
            elif asyncio.get_running_loop().time() > item.deadline or not is_fresh(alert.fired_at, now):
                disposition = "queue_expired"
            elif not in_speaking_hours(now):
                disposition = "quiet_suppressed"
            elif self.host is None:
                disposition = "host_unavailable"
            elif settings.route == "command" and "on_household_event" not in self.active_triggers:
                disposition = "no_active_trigger"
            else:
                disposition = "attempt_reserved"
            if disposition == "attempt_reserved" and alert.kind in MAINTENANCE_KINDS:
                # The producer's activation gate is checked again for this
                # pending item, immediately before dispatch. It may have been
                # toggled OFF while a previous sentence was being spoken.
                try:
                    gate = await read_maintenance_gate(settings)
                except asyncio.CancelledError:
                    reason = (
                        "config_changed_dropped"
                        if not self._shutdown and self._settings is not settings
                        else "shutdown_dropped"
                    )
                    guarded(store, store.settle, alert.event_id, int(datetime.now().timestamp()), alert.kind, reason)
                    raise
                now = datetime.now().astimezone()
                mono = asyncio.get_running_loop().time()
                if queue.closed:
                    disposition = "connection_lost"
                elif not self._active(settings):
                    disposition = "shutdown_dropped"
                elif mono > item.deadline or not is_fresh(alert.fired_at, now):
                    disposition = "queue_expired"
                elif not in_speaking_hours(now):
                    disposition = "quiet_suppressed"
                elif self.host is None:
                    disposition = "host_unavailable"
                elif settings.route == "command" and "on_household_event" not in self.active_triggers:
                    disposition = "no_active_trigger"
                elif gate == "off":
                    disposition = "maintenance_gate_off"
                elif gate != "on":
                    disposition = "maintenance_gate_unavailable"
                elif queue.superseded_during_check(item, store, now, mono):
                    continue
                elif queue.faults or queue.appliances:
                    # No audio or attempt reservation yet. Let the higher
                    # lane proceed, then check the gate anew if still fresh.
                    queue.defer_for_appliance(item, store, now, mono)
                    continue
            if (disposition=="attempt_reserved" and type(alert) is Incident
                and (queue.closed or not settings.dp28_active or not getattr(queue,"bridge",None)
                     or not alert.verified())):
                disposition = "incident_invalidated"
            rate_now = asyncio.get_running_loop().time()
            if (disposition=="attempt_reserved" and type(alert) is Incident
                    and getattr(queue,"bridge",None)
                    and rate_now >= self._next_appliance_attempt):
                try:
                    allowed=await queue.bridge.preflight(alert)
                except asyncio.CancelledError:
                    guarded(store,store.settle,alert.event_id,int(now.timestamp()),alert.kind,"cancelled")
                    raise
                now=datetime.now().astimezone()
                if (not allowed or not self._active(settings) or self.host is None or queue.closed
                    or not alert.verified() or not settings.dp28_active or not eligible_to_speak(alert,now)
                    or asyncio.get_running_loop().time()>item.deadline):
                    disposition="preflight_denied"
            # Transactionally reserve *before* dispatch, preserving existing
            # shared appliance and per-kind maintenance rate budgets.
            if (disposition == "attempt_reserved" and alert.kind not in MAINTENANCE_KINDS
                and rate_now < self._next_appliance_attempt):
                # Also constrain the live dispatcher by monotonic time, even
                # if the wall-clock jumps forward. Existing queued claim stays.
                claim = "rate_deferred"
            else:
                claim = guarded(store, store.settle, alert.event_id, int(now.timestamp()), alert.kind, disposition)
            if claim == "rate_deferred":
                mono = asyncio.get_running_loop().time()
                if queue.defer_for_rate(item, store, datetime.now().astimezone(), mono):
                    # Bounded interruptible wait. The item is already back in
                    # the lane, so cancellation/disconnect drains its claim.
                    # Every retry starts all freshness and capability gates anew.
                    await asyncio.sleep(min(0.5, max(0.0, item.deadline - mono)))
                continue
            if claim != "attempt_reserved":
                continue
            # No await before the final clock/capability gate. Uncertain attempts
            # remain reserved for dedupe; never preempt merely to prioritize.
            if not self._active(settings) or not eligible_to_speak(
                alert, datetime.now().astimezone()
            ) or asyncio.get_running_loop().time() > item.deadline or self.host is None:
                guarded(store, store.mark_not_dispatched, alert.event_id, alert.kind)
                continue
            if type(alert) is Incident and (queue.closed or not settings.dp28_active or not alert.verified()
                    or not getattr(queue,"bridge",None) or not queue.bridge.final(alert)
                    or not in_speaking_hours(datetime.now().astimezone())):
                guarded(store, store.mark_not_dispatched, alert.event_id, alert.kind)
                continue
            if alert.kind not in MAINTENANCE_KINDS:
                self._next_appliance_attempt = asyncio.get_running_loop().time() + MIN_DISPATCH_INTERVAL + 0.01
            if settings.route == "command":
                try:
                    async with asyncio.timeout(5):
                        await self.fire_trigger("on_household_event", alert.payload())
                except asyncio.CancelledError:
                    raise
                except Exception:
                    # An uncertain dispatch stays reserved, do not replay, and
                    # do not drop unrelated queued alerts due to an RPC failure.
                    pass
            else:
                await self._speak_once(alert.phrase)

    def _open_incidents(self, settings, store, queue):
        channels = []
        if not settings.dp28_active or not getattr(queue,"bridge",None):
            return channels
        def offer(alert):
            if (not settings.dp28_active or store.incident_store_failed or queue.closed or self._settings is not settings or self._shutdown
                or not self._started or self.host is None or not alert.verified()):
                return
            now = datetime.now().astimezone()
            if not in_speaking_hours(now):
                guarded(store, store.claim, alert.event_id, int(now.timestamp()), alert.kind, "quiet_suppressed")
                return
            queue.offer(alert, store, now, asyncio.get_running_loop().time())
        channel = None
        try:
            channel = Channel("tefal", queue.bridge, offer)
            channels.append(channel)
            channel.open()
        except Exception:
            if channel is not None:
                channel.close()
        return channels

    async def _run_session(
        self, ws: ClientConnection, settings: Config, store: DedupeStore,
    ) -> None:
        tracker = EntityTracker(settings.entity_id)
        queue = DispatchQueue()
        if settings.dp28_active:
            queue.bridge=Bridge(ws)
        receiver = asyncio.create_task(self._receive_loop(ws, settings, store, tracker, queue))
        dispatcher = asyncio.create_task(self._dispatch_loop(settings, store, queue))
        self._receiver, self._dispatcher = receiver, dispatcher
        channels = self._open_incidents(settings,store,queue)
        try:
            # Any transport failure or worker failure ends the connection-local
            # queue. Nothing pending may be replayed after reconnect.
            done, _ = await asyncio.wait((receiver, dispatcher), return_when=asyncio.FIRST_COMPLETED)
            if receiver in done and dispatcher not in done:
                # The receiver closed the queue. Do not speak pending events
                # after disconnect; only allow already-accepted speech to end.
                queue.drain(store, datetime.now().astimezone(), "connection_lost")
                await asyncio.gather(dispatcher, return_exceptions=True)
        finally:
            queue.close()
            for channel in channels:
                channel.close()
            for task in (receiver, dispatcher):
                if not task.done():
                    task.cancel()
            await asyncio.gather(receiver, dispatcher, return_exceptions=True)
            reason = (
                "config_changed_dropped" if not self._shutdown and self._settings is not settings
                else "shutdown_dropped" if self._shutdown or self._worker.cancelling()
                else "connection_lost"
            )
            try:
                queue.drain(store, datetime.now().astimezone(), reason)
            finally:
                self._receiver = self._dispatcher = None

    async def _run_bridge(self, settings: Config) -> None:
        delay = MIN_BACKOFF
        while self._active(settings):
            store = DedupeStore()
            try:
                store.open()
                if not self._active(settings):
                    return
                async with _NoRedirectConnect(
                    settings.url,
                    proxy=None,
                    max_size=MAX_MESSAGE_SIZE,
                    max_queue=MAX_QUEUE,
                    open_timeout=OPEN_TIMEOUT,
                    close_timeout=CLOSE_TIMEOUT,
                    compression=None,
                    logger=_WS_LOGGER,
                ) as ws:
                    await authenticate_and_subscribe(ws, settings.token, settings.entity_id)
                    connected_at = asyncio.get_running_loop().time()
                    try:
                        await self._run_session(ws, settings, store)
                    finally:
                        if asyncio.get_running_loop().time() - connected_at >= MAX_BACKOFF:
                            delay = MIN_BACKOFF
            except asyncio.CancelledError:
                raise
            except Exception:
                # Never report exception details, frames, credentials or payloads.
                pass
            finally:
                try:
                    store.close()
                except sqlite3.Error:
                    pass

            if not self._active(settings):
                return
            await asyncio.sleep(delay)
            delay = next_backoff(delay)


def option(args: list[str], name: str) -> str:
    values = []
    for index, arg in enumerate(args):
        if arg == name:
            if index + 1 >= len(args) or args[index + 1].startswith("--"):
                return ""
            values.append(args[index + 1])
        elif arg.startswith(name + "="):
            values.append(arg.split("=", 1)[1])
    return values[0] if len(values) == 1 and values[0] else ""


def valid_runner(args: list[str]) -> bool:
    addr = option(args, "--daemon-addr").removeprefix("http://")
    prefix, _, port = addr.rpartition(":")
    return (
        prefix == "127.0.0.1"
        and port.isascii()
        and port.isdigit()
        and 1 <= int(port) <= 65535
        and option(args, "--plugin-id") == PLUGIN_ID
    )


def main() -> None:
    os.environ["ASTRA_PLUGIN_CAPABILITY_AUTH"] = "require"
    if not valid_runner(sys.argv[1:]):
        raise SystemExit("Authorised local Astra SDK runner required.")
    HouseholdVoice().run()


if __name__ == "__main__":
    main()






