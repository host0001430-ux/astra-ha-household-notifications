"""Local Home Assistant event voice bridge for Astra 0.2.8.

Requires Python 3.11+, astra-plugin-sdk 0.6.6 and websockets 16.

Configuration keys:
    enabled     Boolean, defaults to False.
    port        Integer, defaults to 8123.
    token       Home Assistant access token, required when enabled.
    allow_test  Boolean: when True accept only explicitly labeled test events.
    route       command (default) or voice, never both.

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
import sys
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
MAX_QUEUE = 8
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
MIN_DISPATCH_INTERVAL = 15
DEDUPE_RETENTION_SECONDS = 24 * 60 * 60
MAX_TOKEN_LENGTH = 8192

PHRASES = MappingProxyType(
    {
        "washer_finish": "Стирка завершена. Можно доставать бельё.",
        "washer_fault": "Стиральная машина сообщила об ошибке. Проверьте её, пожалуйста.",
        "vacuum_return": "Робот-пылесос вернулся на зарядную станцию.",
        "test": "Это тестовое уведомление Астры. Проверка голосовых оповещений.",
    }
)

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

    def __post_init__(self) -> None:
        if type(self.enabled) is not bool or type(self.allow_test) is not bool:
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
        if raw.keys() - {"enabled", "port", "token", "allow_test", "route", "entity_id"}:
            raise ValueError("Unknown configuration field")
        return cls(
            enabled=raw.get("enabled", False),
            port=raw.get("port", DEFAULT_PORT),
            token=raw.get("token", ""),
            allow_test=raw.get("allow_test", True),
            route=raw.get("route", "command"),
            entity_id=raw.get("entity_id",""),
        )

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
                "device": {"washer_finish": "Стиральная машина", "washer_fault": "Стиральная машина", "vacuum_return": "Робот-пылесос", "test": "Тест"}[self.kind],
                "speech": self.phrase, "details": dict(self.details)}


# Generic bounded facts only; no manufacturer-specific codes or free text.
def validate_details(kind: str, raw: object) -> dict | None:
    if type(raw) is not dict:
        return None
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


class DedupeStore:
    """Commit a claim before speech. A failed or uncertain attempt stays claimed."""

    def __init__(self) -> None:
        self._db: sqlite3.Connection | None = None

    def open(self) -> None:
        path = database_path(os.environ.get("APPDATA"))
        path.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
        db = sqlite3.connect(path, timeout=0.2, isolation_level=None)
        try:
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
        except BaseException:
            db.close()
            raise
        self._db = db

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
            if disposition == "attempt_reserved":
                last = db.execute("SELECT MAX(claimed_at) FROM claims WHERE disposition='attempt_reserved'").fetchone()[0]
                if last is not None and now_seconds-last < MIN_DISPATCH_INTERVAL:
                    disposition = "rate_suppressed"
            # Preserve live claims when full. Dropping a new event is safer
            # than evicting an ID that could still be replayed.
            cursor = db.execute(
                """
                INSERT INTO claims (event_id, claimed_at, kind, disposition)
                SELECT ?, ?, ?, ?
                WHERE (SELECT COUNT(*) FROM claims) < ?
                ON CONFLICT(event_id) DO NOTHING
                """,
                (hashlib.sha256(event_id.encode('ascii')).hexdigest(), now_seconds, kind, disposition, MAX_DEDUPE_ROWS),
            )
            inserted = cursor.rowcount == 1
            db.commit()
            return disposition if inserted else None
        except BaseException:
            db.rollback()
            raise

    def close(self) -> None:
        db, self._db = self._db, None
        if db is not None:
            db.close()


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


class HouseholdVoice(Plugin):
    def __init__(self) -> None:
        super().__init__()
        self._settings = Config()
        self._lifecycle = asyncio.Lock()
        self._started = False
        self._shutdown = False
        self._worker: asyncio.Task[None] | None = None
        self._speaking = False
        self._test_claimed = False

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
            and asyncio.current_task() is self._worker
            and not self._worker.cancelling()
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

    async def _handle_message(
        self,
        raw: str | bytes,
        settings: Config,
        store: DedupeStore,
        tracker: EntityTracker,
    ) -> None:
        alert = tracker.feed(raw, settings)
        if alert is None or not self._active(settings) or self.host is None:
            return

        now = datetime.now().astimezone()
        if not is_fresh(alert.fired_at,now):
            return
        if alert.kind == "test" and self._test_claimed:
            return
        quiet=not in_speaking_hours(now)
        inactive=settings.route=="command" and "on_household_event" not in self.active_triggers
        disposition="quiet_suppressed" if quiet else "no_active_trigger" if inactive else "attempt_reserved"
        claim = store.claim(alert.event_id, int(now.timestamp()), alert.kind, disposition)
        if claim != "attempt_reserved":
            return

        if alert.kind == "test":
            self._test_claimed = True

        if self._active(settings) and eligible_to_speak(
            alert, datetime.now().astimezone()
        ):
            if settings.route == "command":
                async with asyncio.timeout(5):
                    await self.fire_trigger("on_household_event", alert.payload())
            else:
                await self._speak_once(alert.phrase)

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
                    tracker = EntityTracker(settings.entity_id)
                    while self._active(settings):
                        raw = await ws.recv()
                        if not self._active(settings):
                            return
                        if asyncio.get_running_loop().time() - connected_at >= MAX_BACKOFF:
                            delay = MIN_BACKOFF
                        await self._handle_message(raw, settings, store, tracker)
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






