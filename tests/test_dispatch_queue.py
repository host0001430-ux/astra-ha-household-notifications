import asyncio, hashlib, json, os, sqlite3, tempfile, unittest
from datetime import datetime, timezone, timedelta
from contextlib import closing
from unittest.mock import patch
from websockets.asyncio.server import serve
from websockets.http11 import Response
from websockets.datastructures import Headers
from test_offline import p, NOW, ENTITY, TOKEN, baseline, change
from test_maintenance import key

def records():
 path=p.database_path(os.environ["APPDATA"])
 if not path.exists():return {}
 with closing(sqlite3.connect(path.resolve().as_uri()+"?mode=ro",uri=True,timeout=.2)) as db:
  return {d:(k,status) for d,k,status in db.execute("SELECT event_id,kind,disposition FROM claims")}
def status(eid):
 return records().get(hashlib.sha256(eid.encode("ascii")).hexdigest(),(None,None))[1]
async def until(pred, timeout=5):
 async with asyncio.timeout(timeout):
  while not pred():await asyncio.sleep(.01)
async def handshake(ws):
 await ws.send('{"type":"auth_required"}')
 assert json.loads(await ws.recv())=={"type":"auth","access_token":TOKEN}
 await ws.send('{"type":"auth_ok"}')
 assert json.loads(await ws.recv())=={"id":1,"type":"subscribe_entities","entity_ids":[ENTITY]}
 await ws.send('{"id":1,"type":"result","success":true}')
 await ws.send(baseline())
def gate_response(connection, request):
 if request.path=="/api/websocket":
  return None
 assert request.path=="/api/states/"+p.MAINTENANCE_GATE_ENTITY
 assert request.headers["Authorization"]=="Bearer "+TOKEN
 body=json.dumps({"entity_id":p.MAINTENANCE_GATE_ENTITY,"state":"on"}).encode("utf-8")
 return Response(200,"OK",Headers([("Content-Type","application/json"),("Content-Length",str(len(body))),("Connection","close")]),body)

class SlowHost:
 def __init__(self):
  self.spoken=[];self.first=asyncio.Event();self.release=asyncio.Event();self.stops=0
 async def speak(self,phrase):
  self.spoken.append(phrase)
  if len(self.spoken)==1:
   self.first.set()
   await self.release.wait()
 async def stop_speaking(self):self.stops+=1
class DispatchTests(unittest.IsolatedAsyncioTestCase):
 async def make_instance(self,server,host):
  inst=p.HouseholdVoice();inst.host=host
  await inst.on_config_changed({"enabled":True,"port":server.sockets[0].getsockname()[1],
   "token":TOKEN,"entity_id":ENTITY,"allow_test":False,"route":"voice"})
  await inst.on_start()
  return inst

 async def test_real_burst_fault_priority_while_slow_maintenance(self):
  host=SlowHost(); kinds=sorted(p.MAINTENANCE_KINDS)
  first=key(kinds[0]); fault="alert-fault-overlap-0001"
  incoming=[key(k) for k in kinds[1:]]
  at=lambda:datetime.now(timezone.utc)
  async def handler(ws):
   await handshake(ws)
   await ws.send(change(first,kinds[0],at=at()))
   await host.first.wait()
   for k,eid in zip(kinds[1:],incoming):await ws.send(change(eid,k,at=at()))
   await ws.send(change(fault,"washer_fault",at=at()))
   await ws.wait_closed()
  with tempfile.TemporaryDirectory() as d,patch.dict(os.environ,APPDATA=d),patch.object(p,"in_speaking_hours",return_value=True):
   async with serve(handler,"127.0.0.1",0,process_request=gate_response) as server:
    inst=await self.make_instance(server,host)
    try:
     await asyncio.wait_for(host.first.wait(),5)
     await until(lambda:status(fault)=="queued")
     self.assertTrue(all(status(e)=="queued" for e in incoming))
     self.assertEqual(len(host.spoken),1)
     await asyncio.sleep(.2) # genuine backpressure while receiver stays live
     self.assertEqual(status(fault),"queued")
     host.release.set()
     await until(lambda:len(host.spoken)==7)
     self.assertEqual(host.spoken[0],p.PHRASES[kinds[0]])
     self.assertEqual(host.spoken[1],p.PHRASES["washer_fault"])
     self.assertCountEqual(host.spoken[2:],[p.PHRASES[k] for k in kinds[1:]])
     self.assertEqual(host.stops,0)
     self.assertTrue(all(status(e)=="attempt_reserved" for e in [first,fault]+incoming))
    finally:await inst.on_shutdown()
    self.assertIsNone(inst._receiver);self.assertIsNone(inst._dispatcher);self.assertIsNone(inst._worker)

 async def test_slow_timeout_pending_expiry_is_audited(self):
  host=SlowHost(); k="maintenance_side_brush"; first=key(k); fault="alert-fault-expired-0001"
  async def handler(ws):
   await handshake(ws)
   await ws.send(change(first,k,at=datetime.now(timezone.utc)))
   await host.first.wait()
   await ws.send(change(fault,"washer_fault",at=datetime.now(timezone.utc)))
   await ws.wait_closed()
  with tempfile.TemporaryDirectory() as d,patch.dict(os.environ,APPDATA=d),patch.object(p,"in_speaking_hours",return_value=True),patch.object(p,"MAX_EVENT_AGE",timedelta(seconds=.20)),patch.object(p,"SPEAK_TIMEOUT",.45):
   async with serve(handler,"127.0.0.1",0,process_request=gate_response) as server:
    inst=await self.make_instance(server,host)
    try:
     await until(lambda:status(fault)=="queued")
     await until(lambda:status(fault)=="queue_expired")
     self.assertEqual(host.spoken,[p.PHRASES[k]])
     self.assertEqual(host.stops,1) # timed out own prior speech, not priority preemption
    finally:await inst.on_shutdown()

 async def test_disconnect_pending_dropped_not_replayed(self):
  host=SlowHost();k="maintenance_filter";first=key(k);fault="alert-fault-disconnect-01"
  connections=0;reconnected=asyncio.Event();ready_to_disconnect=asyncio.Event()
  async def handler(ws):
   nonlocal connections
   connections+=1
   await handshake(ws)
   if connections==1:
    await ws.send(change(first,k,at=datetime.now(timezone.utc)))
    await host.first.wait()
    await ws.send(change(fault,"washer_fault",at=datetime.now(timezone.utc)))
    await ready_to_disconnect.wait()
    await ws.close()
   else:
    # Old pending fault reappears as state; dedupe also survives a changed
    # state then identical historical event ID.
    await ws.send(change(fault,"washer_fault",at=datetime.now(timezone.utc)))
    reconnected.set()
    await ws.wait_closed()
  with tempfile.TemporaryDirectory() as d,patch.dict(os.environ,APPDATA=d),patch.object(p,"in_speaking_hours",return_value=True),patch.object(p,"MIN_BACKOFF",.01):
   async with serve(handler,"127.0.0.1",0,process_request=gate_response) as server:
    inst=await self.make_instance(server,host)
    try:
     await until(lambda:status(fault)=="queued")
     ready_to_disconnect.set()
     await until(lambda:status(fault)=="connection_lost")
     self.assertEqual(host.spoken,[p.PHRASES[k]])
     self.assertEqual(host.stops,0)
     host.release.set()
     await asyncio.wait_for(reconnected.wait(),5)
     await asyncio.sleep(.1)
     self.assertEqual(host.spoken,[p.PHRASES[k]])
     self.assertEqual(status(fault),"connection_lost")
    finally:await inst.on_shutdown()

 async def test_shutdown_drains_and_audits_pending(self):
  host=SlowHost();k="maintenance_drum";first=key(k);fault="alert-fault-shutdown-001"
  async def handler(ws):
   await handshake(ws)
   await ws.send(change(first,k,at=datetime.now(timezone.utc)))
   await host.first.wait()
   await ws.send(change(fault,"washer_fault",at=datetime.now(timezone.utc)))
   await ws.wait_closed()
  with tempfile.TemporaryDirectory() as d,patch.dict(os.environ,APPDATA=d),patch.object(p,"in_speaking_hours",return_value=True):
   async with serve(handler,"127.0.0.1",0,process_request=gate_response) as server:
    inst=await self.make_instance(server,host)
    await until(lambda:status(fault)=="queued")
    await inst.on_shutdown()
    self.assertEqual(status(fault),"shutdown_dropped")
    self.assertEqual(host.spoken,[p.PHRASES[k]])
    self.assertEqual(host.stops,1)
    self.assertIsNone(inst._receiver);self.assertIsNone(inst._dispatcher);self.assertIsNone(inst._worker)

 async def test_quiet_audit_no_false_replay(self):
  host=SlowHost();k="maintenance_detergent";eid=key(k)
  async def handler(ws):
   await handshake(ws)
   await ws.send(change(eid,k,at=datetime.now(timezone.utc)))
   await ws.wait_closed()
  with tempfile.TemporaryDirectory() as d,patch.dict(os.environ,APPDATA=d),patch.object(p,"in_speaking_hours",return_value=False):
   async with serve(handler,"127.0.0.1",0,process_request=gate_response) as server:
    inst=await self.make_instance(server,host)
    try:
     await until(lambda:status(eid)=="quiet_suppressed")
     self.assertEqual(host.spoken,[])
    finally:await inst.on_shutdown()

 async def test_queue_capacity_eviction_and_monotonic_expiry(self):
  with tempfile.TemporaryDirectory() as d,patch.dict(os.environ,APPDATA=d):
   st=p.DedupeStore();st.open();q=p.DispatchQueue()
   try:
    for k in sorted(p.MAINTENANCE_KINDS):
     e=key(k,count=1)
     self.assertTrue(q.offer(p.Alert(e,k,NOW,{}),st,NOW,100.0))
    self.assertEqual(len(q.maintenance),p.MAX_PENDING_MAINTENANCE)
    duplicate="alert-maint-"+hashlib.sha256(b"daily-check:maintenance_filter:2030-01-01").hexdigest()
    self.assertFalse(q.offer(p.Alert(duplicate,"maintenance_filter",NOW,{}),st,NOW,100.0))
    self.assertEqual(status(duplicate),"maintenance_pending_coalesced")
    self.assertEqual(len(q.maintenance),6)
    # Limit branch remains fail-closed if future configuration reduces capacity.
    other=p.DispatchQueue()
    with patch.object(p,"MAX_PENDING_MAINTENANCE",1):
     e1=key("maintenance_filter",count=2)
     e2=key("maintenance_drum",count=2)
     self.assertTrue(other.offer(p.Alert(e1,"maintenance_filter",NOW,{}),st,NOW,100.0))
     self.assertFalse(other.offer(p.Alert(e2,"maintenance_drum",NOW,{}),st,NOW,100.0))
     self.assertEqual(status(e2),"queue_full")
     other.drain(st,NOW,"shutdown_dropped")
    appliance_ids=[f"alert-real-capacity-{i:06d}" for i in range(p.MAX_PENDING_APPLIANCE)]
    for eid in appliance_ids:
     self.assertTrue(q.offer(p.Alert(eid,"washer_finish",NOW,{}),st,NOW,100.0))
    self.assertEqual(len(q.appliances),p.MAX_PENDING_APPLIANCE)
    fault="alert-priority-0000001"
    self.assertTrue(q.offer(p.Alert(fault,"washer_fault",NOW,{}),st,NOW,100.0))
    self.assertEqual(status(appliance_ids[0]),"priority_evicted")
    self.assertEqual(len(q.appliances)+len(q.faults),p.MAX_PENDING_APPLIANCE)
    item=await q.get()
    self.assertEqual(item.alert.event_id,fault)
    self.assertEqual(st.settle(fault,int(NOW.timestamp()),"washer_fault","attempt_reserved"),"attempt_reserved")
    # Clock does not extend the deadline even if it jumps backwards.
    q.expire(st,NOW-timedelta(seconds=1),191.0)
    self.assertEqual(len(q.appliances)+len(q.faults)+len(q.maintenance),0)
    self.assertTrue(all(status(e)=="queue_expired" for e in appliance_ids[1:]))
   finally:st.close()

 async def test_ingress_claim_survives_abandoned_queue(self):
  with tempfile.TemporaryDirectory() as d,patch.dict(os.environ,APPDATA=d):
   a=p.DedupeStore();a.open();q=p.DispatchQueue()
   e=key("maintenance_drum")
   self.assertTrue(q.offer(p.Alert(e,"maintenance_drum",NOW,{}),a,NOW,100.0))
   self.assertEqual(status(e),"queued")
   a.close() # simulate process death before queue cleanup
   b=p.DedupeStore();b.open()
   try:
    self.assertEqual(status(e),"abandoned_before_dispatch")
    self.assertFalse(p.DispatchQueue().offer(p.Alert(e,"maintenance_drum",NOW,{}),b,NOW,100.0))
   finally:b.close()
if __name__=="__main__":unittest.main()
