"""Private trusted adapter boundary. No dynamic imports or network endpoints."""
import asyncio
import hashlib
import re
import time
from dataclasses import dataclass
from datetime import datetime, timezone

CODE = re.compile("[a-z][a-z0-9_]{0,31}")
HEX = re.compile("[0-9a-f]{32}")
MAX_ACTIVE = 8
MAX_AGE = 30

@dataclass(frozen=True, slots=True)
class Incident:
    event_id: str
    fired_at: datetime
    phrase: str
    code: str
    episode: str
    owner: object
    generation: int
    deadline: float
    kind: str = "incident_v2"

    def verified(self):
        return self.owner.current(self)


class Channel:
    """One source per channel. Only a reviewed adapter may call receive."""
    def __init__(self, source, adapter, offer):
        if type(source) is not str or not CODE.fullmatch(source):
            raise ValueError("source")
        self.source, self.adapter, self.offer = source, adapter, offer
        self.loop = asyncio.get_running_loop()
        self.epoch = None
        self.cursor = 0
        self.generation = 0
        self.tickets = {}
        self.active = None
        self.stamp = 0
        self.closed = False
        self.unsub = None
        self.health = "waiting"
        self.codes = dict(adapter.phrases)
        if not 1 <= len(self.codes) <= 64 or any(
            type(k) is not str or not CODE.fullmatch(k) or type(v) is not str
            or not 1 <= len(v) <= 160 or not v.isprintable() for k,v in self.codes.items()
        ):
            raise ValueError("catalog")

    def open(self):
        self.unsub = self.adapter.subscribe(self.receive)
        if self.closed or not callable(self.unsub):
            self.close()

    def invalidate(self, reason):
        self.generation += 1
        self.active = None
        self.health = reason

    def close(self):
        self.closed = True
        self.invalidate("closed")
        if self.unsub:
            try:
                self.unsub()
            except Exception:
                pass
            self.unsub = None

    def current(self, incident):
        try:
            return (not self.closed and self.active is not None
                    and self.tickets.get(incident.code) == incident.generation
                    and self.active.get(incident.code) == incident.episode
                    and self.loop.time() <= incident.deadline
                    and 0 <= time.time() - incident.fired_at.timestamp() <= MAX_AGE
                    and self.adapter.confirm(self.epoch, self.cursor, incident.code, incident.episode) is True)
        except Exception:
            return False

    def receive(self, frame):
        if self.closed:
            return
        try:
            if asyncio.get_running_loop() is not self.loop:
                raise ValueError
            if frame is None:
                self.invalidate("unavailable")
                return
            if (type(frame) is not dict or len(frame)!=6
                or set(frame)!={"v","source","epoch","seq","observed_us","active"}
                or type(frame["v"]) is not int or frame["v"]!=2
                or type(frame["source"]) is not str or frame["source"]!=self.source):
                raise ValueError
            epoch, seq, us, active = (frame[k] for k in ("epoch","seq","observed_us","active"))
            if (type(epoch) is not str or not HEX.fullmatch(epoch)
                or type(seq) is not int or not 0 < seq < 2**63
                or type(us) is not int or not 0 < us < 2**63
                or type(active) is not dict or len(active)>MAX_ACTIVE):
                raise ValueError
            if any(type(k) is not str or len(k)>32 or k not in self.codes
                   or type(v) is not str or not HEX.fullmatch(v) for k,v in active.items()):
                raise ValueError
            if len(set(active.values()))!=len(active):
                raise ValueError
            if self.epoch is not None and epoch!=self.epoch:
                self.close()
                return
            if seq == self.cursor and active == self.active and us == self.stamp:
                return
            age = (time.time_ns()//1000-us)/1e6
            if not 0 <= age <= MAX_AGE or seq<=self.cursor or us<self.stamp:
                raise ValueError
            if self.adapter.authorize(epoch,seq,us,dict(active)) is not True:
                raise ValueError
            if seq!=self.cursor+1 or us-self.stamp>MAX_AGE*1000000:
                self.invalidate("gap")
            prior = self.active
            if prior is not None and any(
                    code in prior and prior[code] != episode
                    for code,episode in active.items()):
                self.cursor,self.stamp = seq,us
                self.invalidate("episode_conflict")
                return
            self.active, self.epoch, self.cursor, self.stamp = dict(active), epoch, seq, us
            self.tickets = {k:v for k,v in self.tickets.items() if prior is not None and k in active and prior.get(k)==active[k]}
            self.health = "baseline" if prior is None else "current"
            if prior is None:
                return
            for code, episode in self.active.items():
                if code in prior:
                    continue
                self.generation += 1
                self.tickets[code] = self.generation
                key = "v2-"+hashlib.sha256((self.source+"/"+code+"/"+episode).encode("ascii")).hexdigest()
                item = Incident(key,datetime.fromtimestamp(us/1e6,timezone.utc),
                                self.codes[code],code,episode,self,self.generation,
                                self.loop.time()+MAX_AGE-age)
                if item.verified():
                    self.offer(item)
        except Exception:
            self.invalidate("rejected")
