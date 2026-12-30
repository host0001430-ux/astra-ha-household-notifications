import asyncio, json, os, tempfile, unittest, hashlib
from datetime import datetime, timezone, timedelta
from unittest.mock import patch
from websockets.asyncio.server import serve
from websockets.http11 import Response
from websockets.datastructures import Headers
from test_offline import p, NOW, ENTITY, TOKEN, baseline, change
from test_maintenance import key
from test_dispatch_queue import status, until, handshake, SlowHost

class GateEndpoint:
 def __init__(self, state="on", block_first=False):
  self.state=state;self.calls=0;self.block_first=block_first
  self.entered=asyncio.Event();self.release=asyncio.Event()
 async def process_request(self, connection, request):
  if request.path=="/api/websocket":
   return None
  assert request.path=="/api/states/"+p.MAINTENANCE_GATE_ENTITY
  assert request.headers["Authorization"]=="Bearer "+TOKEN
  self.calls+=1
  if self.calls==1:
   self.entered.set()
   if self.block_first:
    await self.release.wait()
    # A shutdown test deliberately closes the HTTP client before the mock
    # responds. Do not have the WebSocket-based HTTP fixture write after EOF.
    if connection.protocol.eof_sent or connection.transport.is_closing():
     raise asyncio.CancelledError
  body=json.dumps({"entity_id":p.MAINTENANCE_GATE_ENTITY,"state":self.state}).encode("utf-8")
  return Response(200,"OK",Headers([("Content-Type","application/json"),("Content-Length",str(len(body))),("Connection","close")]),body)

async def make_instance(server, host):
 inst=p.HouseholdVoice();inst.host=host
 await inst.on_config_changed({"enabled":True,"port":server.sockets[0].getsockname()[1],
  "token":TOKEN,"entity_id":ENTITY,"allow_test":False,"route":"voice"})
 await inst.on_start()
 return inst
def at():return datetime.now(timezone.utc)
class GateAndFreshnessTests(unittest.IsolatedAsyncioTestCase):
 async def test_real_gate_http_exact_path_and_fail_closed(self):
  good=json.dumps({"entity_id":p.MAINTENANCE_GATE_ENTITY,"state":"on","attributes":{"ignored":"nothing retained"}}).encode()
  off=json.dumps({"entity_id":p.MAINTENANCE_GATE_ENTITY,"state":"off"}).encode()
  wrong=json.dumps({"entity_id":"input_boolean.private","state":"on"}).encode()
  duplicate=(b'{"entity_id":"'+p.MAINTENANCE_GATE_ENTITY.encode()+b'","state":"off","state":"on"}')
  def response(body,status=b"200 OK",extras=b"",length=None):
   return b"HTTP/1.1 "+status+b"\r\nContent-Type: application/json\r\nContent-Length: "+str(len(body) if length is None else length).encode()+b"\r\n"+extras+b"Connection: close\r\n\r\n"+body
  cases=[
   (response(good),"on"),
   (response(off),"off"),
   (response(wrong),"unavailable"),
   (response(duplicate),"unavailable"),
   (response(good,b"302 Found",b"Location: http://127.0.0.1:9/api/states/private\r\n"),"unavailable"),
   (response(good,b"401 Unauthorized"),"unavailable"),
   (response(good,extras=b"Transfer-Encoding: chunked\r\n"),"unavailable"),
   (response(good,extras=b"Content-Length: 1\r\n"),"unavailable"),
   (response(good,length=p.MAX_GATE_BODY+1),"unavailable"),
   (response(good,extras=b"Content-Encoding: gzip\r\n"),"unavailable"),
   (response(good,extras=b"x-overlong: "+b"a"*p.MAX_GATE_HEADERS+b"\r\n"),"unavailable"),
  ]
  for raw, expected in cases:
   seen=[]
   async def handler(reader,writer):
    try:
     req=await reader.readuntil(b"\r\n\r\n");seen.append(req)
     writer.write(raw);await writer.drain()
    finally:
     writer.close();await writer.wait_closed()
   async with await asyncio.start_server(handler,"127.0.0.1",0) as server:
    cfg=p.Config(True,server.sockets[0].getsockname()[1],TOKEN,False,"voice",ENTITY)
    self.assertEqual(await p.read_maintenance_gate(cfg),expected)
    self.assertEqual(len(seen),1)
    self.assertTrue(seen[0].startswith(("GET /api/states/"+p.MAINTENANCE_GATE_ENTITY+" HTTP/1.1\r\n").encode()))
    self.assertIn(("Authorization: Bearer "+TOKEN+"\r\n").encode(),seen[0])
    self.assertNotIn(b"/api/states/private",seen[0])
 async def test_gate_timeout_bounded(self):
  done=asyncio.Event()
  async def handler(reader,writer):
   try:
    await reader.readuntil(b"\r\n\r\n")
    await reader.read() # client closes on total timeout
   finally:
    writer.close();await writer.wait_closed();done.set()
  async with await asyncio.start_server(handler,"127.0.0.1",0) as server:
   cfg=p.Config(True,server.sockets[0].getsockname()[1],TOKEN,False,"voice",ENTITY)
   with patch.object(p,"GATE_CHECK_TIMEOUT",.05):
    self.assertEqual(await asyncio.wait_for(p.read_maintenance_gate(cfg),.5),"unavailable")
    await asyncio.wait_for(done.wait(),1)
 async def test_fresh_same_kind_supersedes_pending_order_and_no_replay(self):
  kind="maintenance_filter";old=key(kind,count=9);new=key(kind,count=10)
  other=key("maintenance_drum");older=key(kind,count=8)
  with tempfile.TemporaryDirectory() as d,patch.dict(os.environ,APPDATA=d):
   st=p.DedupeStore();st.open();q=p.DispatchQueue()
   try:
    self.assertTrue(q.offer(p.Alert(old,kind,NOW-timedelta(seconds=89),{}),st,NOW,100))
    self.assertTrue(q.offer(p.Alert(other,"maintenance_drum",NOW,{}),st,NOW,100))
    self.assertTrue(q.offer(p.Alert(new,kind,NOW,{}),st,NOW,100))
    self.assertEqual(status(old),"maintenance_superseded")
    self.assertEqual(status(new),"queued")
    self.assertFalse(q.offer(p.Alert(older,kind,NOW-timedelta(seconds=10),{}),st,NOW,100))
    self.assertEqual(status(older),"maintenance_pending_coalesced")
    q.expire(st,NOW+timedelta(seconds=2),102)
    item=await q.get()
    self.assertEqual(item.alert.event_id,new)
    self.assertEqual(st.settle(new,int(NOW.timestamp())+2,kind,"attempt_reserved"),"attempt_reserved")
    self.assertEqual((await q.get()).alert.event_id,other)
    self.assertFalse(q.offer(p.Alert(old,kind,NOW,{}),st,NOW,103))
   finally:st.close()
 async def test_gate_off_pending_does_not_interfere_with_real_fault(self):
  gate=GateEndpoint();host=SlowHost()
  k1="maintenance_filter";k2="maintenance_drum"
  first=key(k1);second=key(k2);fault="alert-fault-gate-off-0001"
  async def handler(ws):
   await handshake(ws)
   await ws.send(change(first,k1,at=at()))
   await host.first.wait()
   await ws.send(change(second,k2,at=at()))
   await ws.send(change(fault,"washer_fault",at=at()))
   await ws.wait_closed()
  with tempfile.TemporaryDirectory() as d,patch.dict(os.environ,APPDATA=d),patch.object(p,"in_speaking_hours",return_value=True):
   async with serve(handler,"127.0.0.1",0,process_request=gate.process_request) as server:
    inst=await make_instance(server,host)
    try:
     await until(lambda:status(second)=="queued" and status(fault)=="queued")
     gate.state="off";host.release.set()
     await until(lambda:status(second)=="maintenance_gate_off")
     self.assertEqual(host.spoken,[p.PHRASES[k1],p.PHRASES["washer_fault"]])
     self.assertEqual(status(fault),"attempt_reserved")
     self.assertEqual(gate.calls,2) # only two maintenance checks, no legacy gate
     self.assertEqual(host.stops,0)
    finally:await inst.on_shutdown()
 async def test_fault_arriving_during_gate_read_gets_priority(self):
  gate=GateEndpoint(block_first=True);host=SlowHost();host.release.set()
  k="maintenance_softener";eid=key(k);fault="alert-fault-during-http01"
  async def handler(ws):
   await handshake(ws)
   await ws.send(change(eid,k,at=at()))
   await gate.entered.wait()
   await ws.send(change(fault,"washer_fault",at=at()))
   await ws.wait_closed()
  with tempfile.TemporaryDirectory() as d,patch.dict(os.environ,APPDATA=d),patch.object(p,"in_speaking_hours",return_value=True):
   async with serve(handler,"127.0.0.1",0,process_request=gate.process_request) as server:
    inst=await make_instance(server,host)
    try:
     await until(lambda:status(fault)=="queued")
     self.assertEqual(host.spoken,[])
     gate.release.set()
     await until(lambda:len(host.spoken)==2)
     self.assertEqual(host.spoken,[p.PHRASES["washer_fault"],p.PHRASES[k]])
     self.assertEqual(gate.calls,2) # deferred item rechecks its gate
     self.assertEqual(host.stops,0)
    finally:gate.release.set();await inst.on_shutdown()
 async def test_new_same_kind_arrives_during_gate_read(self):
  gate=GateEndpoint(block_first=True);host=SlowHost();host.release.set()
  k="maintenance_side_brush";old=key(k,count=3);new=key(k,count=4)
  async def handler(ws):
   await handshake(ws)
   await ws.send(change(old,k,at=at()-timedelta(seconds=89)))
   await gate.entered.wait()
   await ws.send(change(new,k,at=at()))
   await ws.wait_closed()
  with tempfile.TemporaryDirectory() as d,patch.dict(os.environ,APPDATA=d),patch.object(p,"in_speaking_hours",return_value=True):
   async with serve(handler,"127.0.0.1",0,process_request=gate.process_request) as server:
    inst=await make_instance(server,host)
    try:
     await until(lambda:status(new)=="queued")
     gate.release.set()
     await until(lambda:len(host.spoken)==1)
     self.assertIn(status(old),("maintenance_superseded","queue_expired"))
     self.assertEqual(status(new),"attempt_reserved")
     self.assertEqual(gate.calls,2)
     self.assertEqual(host.spoken,[p.PHRASES[k]])
    finally:gate.release.set();await inst.on_shutdown()
 async def test_gate_unavailable_is_audited(self):
  gate=GateEndpoint("unavailable");host=SlowHost();host.release.set()
  k="maintenance_detergent";eid=key(k)
  async def handler(ws):
   await handshake(ws);await ws.send(change(eid,k,at=at()));await ws.wait_closed()
  with tempfile.TemporaryDirectory() as d,patch.dict(os.environ,APPDATA=d),patch.object(p,"in_speaking_hours",return_value=True):
   async with serve(handler,"127.0.0.1",0,process_request=gate.process_request) as server:
    inst=await make_instance(server,host)
    try:
     await until(lambda:status(eid)=="maintenance_gate_unavailable")
     self.assertEqual(host.spoken,[])
     self.assertEqual(gate.calls,1)
    finally:await inst.on_shutdown()
 async def test_shutdown_mid_gate_check_no_speech(self):
  gate=GateEndpoint(block_first=True);host=SlowHost();host.release.set()
  k="maintenance_rolling_brush";eid=key(k)
  async def handler(ws):
   await handshake(ws);await ws.send(change(eid,k,at=at()));await ws.wait_closed()
  with tempfile.TemporaryDirectory() as d,patch.dict(os.environ,APPDATA=d),patch.object(p,"in_speaking_hours",return_value=True):
   async with serve(handler,"127.0.0.1",0,process_request=gate.process_request) as server:
    inst=await make_instance(server,host)
    try:
     await asyncio.wait_for(gate.entered.wait(),5)
     self.assertEqual(status(eid),"queued")
     await inst.on_shutdown()
     self.assertEqual(status(eid),"shutdown_dropped")
     self.assertEqual(host.spoken,[]);self.assertEqual(host.stops,0)
    finally:gate.release.set()
 async def test_disconnect_mid_gate_check_no_replay(self):
  gate=GateEndpoint(block_first=True);host=SlowHost();host.release.set()
  k="maintenance_rolling_brush";eid=key(k,count=8)
  closed=asyncio.Event();reconnected=asyncio.Event();count=0
  async def handler(ws):
   nonlocal count
   count+=1
   await handshake(ws)
   await ws.send(change(eid,k,at=at()))
   if count==1:
    await gate.entered.wait()
    await ws.close()
    closed.set()
   else:
    reconnected.set()
    await ws.wait_closed()
  with tempfile.TemporaryDirectory() as d,patch.dict(os.environ,APPDATA=d),patch.object(p,"in_speaking_hours",return_value=True),patch.object(p,"MIN_BACKOFF",.01):
   async with serve(handler,"127.0.0.1",0,process_request=gate.process_request) as server:
    inst=await make_instance(server,host)
    try:
     await asyncio.wait_for(closed.wait(),5)
     self.assertEqual(status(eid),"queued")
     gate.release.set()
     await until(lambda:status(eid)=="connection_lost")
     await asyncio.wait_for(reconnected.wait(),5)
     await asyncio.sleep(.1)
     self.assertEqual(host.spoken,[])
     self.assertEqual(gate.calls,1)
    finally:gate.release.set();await inst.on_shutdown()
if __name__=="__main__":unittest.main()
