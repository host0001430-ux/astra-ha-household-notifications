"""Actual loopback WebSocket and real SDK; mock host, never production."""
import asyncio, os, tempfile, unittest, time
from datetime import datetime, timezone, timedelta
from unittest.mock import patch
from websockets.asyncio.server import serve
from test_offline import p, NOW, ENTITY, TOKEN, change, Host
from test_dispatch_queue import status, until, handshake
from test_gate_dispatch import make_instance

def at():return datetime.now(timezone.utc)
class RecordingHost:
 def __init__(self):self.spoken=[];self.times=[]
 async def speak(self,text):self.spoken.append(text);self.times.append(time.monotonic())
 async def stop_speaking(self):pass

class SharedRate(unittest.IsolatedAsyncioTestCase):
 async def test_real_15_second_gap_command_no_loss(self):
  first="alert-return-rate-000001";second="alert-washer-rate-000002"
  class TimedHost(Host):
   def __init__(self):super().__init__();self.times=[]
   async def fire_trigger(self,name,payload):
    self.times.append(time.monotonic())
    await super().fire_trigger(name,payload)
  host=TimedHost();sent=asyncio.Event()
  async def handler(ws):
   await handshake(ws)
   await ws.send(change(first,"vacuum_return",at=at()))
   await host.called.wait()
   await ws.send(change(second,"washer_finish",at=at()))
   sent.set()
   await ws.wait_closed()
  with tempfile.TemporaryDirectory() as d,patch.dict(os.environ,APPDATA=d),patch.object(p,"in_speaking_hours",return_value=True):
   async with serve(handler,"127.0.0.1",0) as server:
    inst=p.HouseholdVoice();inst.host=host;inst.active_triggers={"on_household_event"}
    await inst.on_config_changed({"enabled":True,"port":server.sockets[0].getsockname()[1],"token":TOKEN,"entity_id":ENTITY,"allow_test":False,"route":"command"})
    await inst.on_start()
    try:
     await asyncio.wait_for(sent.wait(),5)
     await until(lambda:status(second)=="queued")
     assert len(host.events)==1
     await asyncio.sleep(.8)
     assert status(second)=="queued" and len(host.events)==1
     await until(lambda:len(host.events)==2,timeout=18)
     assert [e[1]["kind"] for e in host.events]==["vacuum_return","washer_finish"]
     assert host.times[1]-host.times[0]>=15,host.times
     assert status(first)==status(second)=="attempt_reserved"
    finally:await inst.on_shutdown()
 async def test_priority_and_distinct_same_kind_events_wait(self):
  host=RecordingHost()
  first="alert-return-priority-0001";second="alert-washer-priority-0002";fault="alert-fault-priority-0003";third="alert-washer-priority-0004"
  async def handler(ws):
   await handshake(ws)
   await ws.send(change(first,"vacuum_return",at=at()))
   await until(lambda:len(host.spoken)==1)
   await ws.send(change(second,"washer_finish",at=at()))
   await ws.send(change(third,"washer_finish",at=at()))
   await until(lambda:status(second)=="queued" and status(third)=="queued")
   await ws.send(change(fault,"washer_fault",at=at()))
   await ws.wait_closed()
  with tempfile.TemporaryDirectory() as d,patch.dict(os.environ,APPDATA=d),patch.object(p,"in_speaking_hours",return_value=True),patch.object(p,"MIN_DISPATCH_INTERVAL",2):
   async with serve(handler,"127.0.0.1",0) as server:
    inst=await make_instance(server,host)
    try:
     await until(lambda:len(host.spoken)==4,timeout=12)
     assert host.spoken==[p.PHRASES[k] for k in ("vacuum_return","washer_fault","washer_finish","washer_finish")]
     assert all(status(e)=="attempt_reserved" for e in (first,second,fault,third))
    finally:await inst.on_shutdown()
 async def test_quiet_recheck_during_rate_wait(self):
  host=RecordingHost();permit=[True];first="alert-washer-quiet-0001";second="alert-return-quiet-0002"
  async def handler(ws):
   await handshake(ws);await ws.send(change(first,"washer_finish",at=at()))
   await until(lambda:len(host.spoken)==1)
   await ws.send(change(second,"vacuum_return",at=at()));await ws.wait_closed()
  with tempfile.TemporaryDirectory() as d,patch.dict(os.environ,APPDATA=d),patch.object(p,"in_speaking_hours",side_effect=lambda _:permit[0]):
   async with serve(handler,"127.0.0.1",0) as server:
    inst=await make_instance(server,host)
    try:
     await until(lambda:status(second)=="queued")
     permit[0]=False
     await until(lambda:status(second)=="quiet_suppressed")
     assert host.spoken==[p.PHRASES["washer_finish"]]
    finally:await inst.on_shutdown()
 async def test_expiry_during_rate_wait(self):
  host=RecordingHost();first="alert-washer-expiry-0001";second="alert-return-expiry-0002"
  async def handler(ws):
   await handshake(ws);await ws.send(change(first,"washer_finish",at=at()))
   await until(lambda:len(host.spoken)==1)
   await ws.send(change(second,"vacuum_return",at=at()));await ws.wait_closed()
  with tempfile.TemporaryDirectory() as d,patch.dict(os.environ,APPDATA=d),patch.object(p,"in_speaking_hours",return_value=True),patch.object(p,"MAX_EVENT_AGE",timedelta(seconds=.7)):
   async with serve(handler,"127.0.0.1",0) as server:
    inst=await make_instance(server,host)
    try:
     await until(lambda:status(second)=="queued")
     await until(lambda:status(second)=="queue_expired")
     assert host.spoken==[p.PHRASES["washer_finish"]]
    finally:await inst.on_shutdown()
 async def test_disconnect_pending_no_replay(self):
  host=RecordingHost();first="alert-return-disc-0001";second="alert-washer-disc-0002";ready=asyncio.Event();connections=0
  async def handler(ws):
   nonlocal connections
   connections+=1;await handshake(ws)
   if connections==1:
    await ws.send(change(first,"vacuum_return",at=at()));await until(lambda:len(host.spoken)==1)
    await ws.send(change(second,"washer_finish",at=at()));await until(lambda:status(second)=="queued")
    await ws.close()
   else:
    await ws.send(change(second,"washer_finish",at=at()));ready.set();await ws.wait_closed()
  with tempfile.TemporaryDirectory() as d,patch.dict(os.environ,APPDATA=d),patch.object(p,"in_speaking_hours",return_value=True),patch.object(p,"MIN_BACKOFF",0),patch.object(p,"MIN_DISPATCH_INTERVAL",2):
   async with serve(handler,"127.0.0.1",0) as server:
    inst=await make_instance(server,host)
    try:
     await asyncio.wait_for(ready.wait(),5)
     await until(lambda:status(second)=="connection_lost")
     await asyncio.sleep(2.2)
     assert host.spoken==[p.PHRASES["vacuum_return"]]
    finally:await inst.on_shutdown()
 def test_atomic_deferred_queued_not_attempted(self):
  with tempfile.TemporaryDirectory() as d,patch.dict(os.environ,APPDATA=d):
   st=p.DedupeStore();st.open();t=int(NOW.timestamp())
   try:
    a="alert-a-atomic-000001";b="alert-b-atomic-000002"
    assert st.claim(a,t,"washer_finish","queued")=="queued"
    assert st.settle(a,t,"washer_finish","attempt_reserved")=="attempt_reserved"
    assert st.claim(b,t+1,"vacuum_return","queued")=="queued"
    assert st.settle(b,t+1,"vacuum_return","attempt_reserved")=="rate_deferred"
    assert status(b)=="queued"
    assert st.claim(b,t+1,"vacuum_return","queued") is None
    assert st.settle(b,t+16,"vacuum_return","attempt_reserved")=="attempt_reserved"
    assert st.settle(b,t+30,"vacuum_return","attempt_reserved") is None
   finally:st.close()
