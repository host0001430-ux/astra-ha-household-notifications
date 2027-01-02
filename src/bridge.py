import asyncio
import json
import time


class Bridge:
    phrases={"bit_"+str(i):f"Робот-пылесос сообщил о неисправности. Код маски {1<<i}." for i in range(30)}

    def __init__(self,ws):
        self.ws=ws
        self.cb=None
        self.latest=None
        self.next_id=2
        self.pending=None
        self.approved=None
        self.ready=False
        self.last_wall=time.time()
        self.last_mono=time.monotonic()
        self.latched=False

    def clock(self):
        if abs((time.time()-self.last_wall)-(time.monotonic()-self.last_mono))>5:
            self.latched=True
        return not self.latched

    def subscribe(self,cb):
        self.cb=cb
        return self.close

    def close(self):
        self.ready=False
        self.latest=self.cb=None
        if self.pending and not self.pending.done():
            self.pending.set_result(False)

    async def start(self):
        await self.ws.send(json.dumps(dict(id=2,type="household_incident_bridge/subscribe_v2")))

    def feed(self,m):
        if not self.cb or type(m.get("id")) is not int:return
        if m["id"]==2 and m.get("type")=="result":
            if self.ready or m.get("success") is not True:self.close()
            else:self.ready=True
            return
        if m["id"]==2 and m.get("type")=="event" and self.ready:
            frame=m.get("event")
            self.latest=frame if type(frame) is dict and self.clock() and frame!={"gap":True} else None
            self.cb(self.latest)
        elif m["id"]==self.next_id and self.pending and not self.pending.done():
            self.pending.set_result(m.get("type")=="result" and m.get("success") is True and m.get("result") is True)

    def authorize(self,e,s,u,a):
        return self.ready and self.clock() and self.latest==dict(v=2,source="tefal",epoch=e,seq=s,observed_us=u,active=a)

    def confirm(self,e,s,k,v):
        f=self.latest
        return bool(self.ready and self.clock() and f and f.get("epoch")==e and f.get("seq")==s
                    and f.get("active",{}).get(k)==v)

    def final(self,item):
        return (self.approved is not None and self.approved[0] is item
                and self.approved[1] is self.latest and time.monotonic()-self.approved[2]<=.75
                and self.clock() and self.ready)

    async def preflight(self,item):
        self.approved=None
        sent=time.monotonic()
        if not item.verified():return False
        self.next_id+=1
        self.pending=asyncio.get_running_loop().create_future()
        frame=self.latest
        try:
            async with asyncio.timeout(.75):
                await self.ws.send(json.dumps(dict(id=self.next_id,type="household_incident_bridge/check_v2",
                    epoch=frame["epoch"],seq=frame["seq"],code=item.code,episode=item.episode)))
                if await self.pending and self.latest is frame and item.verified():
                    self.approved=(item,frame,sent)
                    return self.final(item)
                return False
        except Exception:
            return False
        finally:
            self.pending=None
