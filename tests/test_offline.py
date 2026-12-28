import asyncio,json,os,sys,tempfile,unittest,subprocess
from datetime import datetime,timezone,timedelta
from pathlib import Path
from unittest.mock import patch
from websockets.asyncio.server import serve
ROOT=Path(__file__).resolve().parents[1]
sys.path.insert(0,str(ROOT))
from src import plugin as p
TOKEN='mock-token-not-real'
ENTITY='sensor.example_notification_channel'
NOW=datetime(2030,1,1,10,tzinfo=timezone.utc)
def frame(e):return json.dumps({'id':1,'type':'event','event':e})
def snap(id,kind='test',at=NOW,details=None):
 return {'kind':kind,'event_id':id,'occurred_at':at.isoformat(),'details':{} if details is None else details}
def baseline(id='unknown'):
 return frame({'a':{ENTITY:{'s':id,'a':{'snapshot':snap(id)},'c':'context','lc':1}}})
def change(id,kind='test',at=NOW,details=None):
 return frame({'c':{ENTITY:{'+':{'s':id,'a':{'snapshot':snap(id,kind,at,details)},'lc':2}}}})
class Host:
 def __init__(self):self.events=[];self.called=asyncio.Event()
 async def fire_trigger(self,name,payload):self.events.append((name,json.loads(payload)));self.called.set()
 async def speak(self,text):raise AssertionError('voice forbidden in command test')
 async def stop_speaking(self):pass
class Test(unittest.TestCase):
 def test_clock_skew_compressed_diff_bounds(self):
  # Synthetic timestamps mimic the sub-second lead between two hosts.
  local=timezone(timedelta(hours=3))
  received=datetime(2030,1,1,8,52,47,702343,tzinfo=local)
  happened=datetime(2030,1,1,8,52,47,893470,tzinfo=local)
  self.assertEqual(happened-received,timedelta(microseconds=191127))
  c=p.Config(True,8123,TOKEN,False,'command',ENTITY)
  cases=[(happened,True),
         (received+timedelta(seconds=2),True),
         (received+timedelta(seconds=2,microseconds=1),False),
         (received,True),
         (received-timedelta(seconds=90),True),
         (received-timedelta(seconds=90,microseconds=1),False),
         (received+timedelta(minutes=1),False)]
  for n,(event_at,accepted) in enumerate(cases):
   with self.subTest(n=n):
    tr=p.EntityTracker(ENTITY);tr.feed(baseline(),c,received)
    eid=f'alert-clock-skew-{n:06d}'
    alert=tr.feed(change(eid,'washer_finish',at=event_at),c,received)
    self.assertEqual(alert is not None,accepted)
    if accepted:
     self.assertTrue(p.eligible_to_speak(alert,received))
     self.assertIsNone(tr.feed(change(eid,'washer_finish',at=event_at),c,received))
  # Quiet-hours authority stays the host clock, not supplied event timestamp.
  host_night=datetime(2030,1,1,7,59,59,900000,tzinfo=local)
  tr=p.EntityTracker(ENTITY);tr.feed(baseline(),c,host_night)
  event=tr.feed(change('alert-quiet-skew-0001','washer_finish',at=host_night+timedelta(milliseconds=200)),c,host_night)
  self.assertIsNotNone(event)
  self.assertFalse(p.eligible_to_speak(event,host_night))
  host_evening=datetime(2030,1,1,22,0,0,100000,tzinfo=local)
  tr=p.EntityTracker(ENTITY);tr.feed(baseline(),c,host_evening)
  event=tr.feed(change('alert-night-skew-0001','washer_finish',at=host_evening-timedelta(milliseconds=200)),c,host_evening)
  self.assertIsNotNone(event)
  self.assertFalse(p.eligible_to_speak(event,host_evening))
 def test_tracker(self):
  c=p.Config(True,8123,TOKEN,True,'command',ENTITY);t=p.EntityTracker(ENTITY)
  self.assertIsNone(t.feed(baseline('test-old-0000000000'),c,NOW))
  self.assertIsNone(t.feed(change('test-old-0000000000'),c,NOW))
  e=t.feed(change('test-new-0000000000'),c,NOW);self.assertEqual(e.kind,'test')
  self.assertIsNone(t.feed(change('test-new-0000000000'),c,NOW))
  self.assertIsNone(t.feed(change('test-new-0000000001','vacuum_return'),c,NOW))
  self.assertIsNone(t.feed(change('test-new-0000000002',details={'battery':99}),c,NOW))
  self.assertIsNone(t.feed(change('test-new-0000000003',at=NOW-timedelta(minutes=5)),c,NOW))
  self.assertIsNone(t.feed(frame({'c':{ENTITY:{'+':{'a':{'snapshot':snap('test-new-0000000004')}}}}}),c,NOW))
  self.assertIsNone(t.feed(change('test-new-0000000004'),c,NOW))
  self.assertIsNone(t.feed(frame({'r':[ENTITY]}),c,NOW))
  self.assertIsNone(t.feed(baseline('test-new-0000000005'),c,NOW))
  self.assertIsNotNone(t.feed(change('test-new-0000000006'),c,NOW))
  with self.assertRaises(p._ProtocolError):t.feed(frame({'a':{'sensor.other':{'s':'x','a':{}}}}),c,NOW)
 def test_production_validation_and_audit(self):
  t=p.EntityTracker(ENTITY);c=p.Config(True,8123,TOKEN,False,'command',ENTITY)
  t.feed(baseline(),c,NOW)
  self.assertIsNone(t.feed(change('test-rejected-000000'),c,NOW))
  e=t.feed(change('alert-event-00000001','vacuum_return',details={'battery':80}),c,NOW)
  self.assertEqual(e.details,{'battery':80})
  self.assertIsNone(t.feed(change('alert-event-00000002','washer_fault',details={'arbitrary':'text'}),c,NOW))
  self.assertIsNone(t.feed(change('alert-event-00000003','vacuum_return',details={'battery':101}),c,NOW))
  with tempfile.TemporaryDirectory() as d,patch.dict(os.environ,APPDATA=d):
   st=p.DedupeStore();st.open()
   self.assertTrue(st.claim(e.event_id,int(NOW.timestamp()),e.kind,'quiet_suppressed'))
   st.close()
   st=p.DedupeStore();st.open()
   self.assertFalse(st.claim(e.event_id,int(NOW.timestamp()),e.kind,'attempt_reserved'))
   row=st._db.execute('SELECT event_id,kind,disposition FROM claims').fetchone()
   self.assertNotEqual(row[0],e.event_id);self.assertEqual(row[1:],('vacuum_return','quiet_suppressed'))
   self.assertEqual(st.claim('alert-rate-00000001',int(NOW.timestamp()),'washer_finish','attempt_reserved'),'attempt_reserved')
   self.assertEqual(st.claim('alert-rate-00000002',int(NOW.timestamp())+1,'washer_finish','attempt_reserved'),'rate_suppressed')
   self.assertEqual(st.claim('alert-rate-00000003',int(NOW.timestamp())+16,'washer_finish','attempt_reserved'),'attempt_reserved')
   st.close()
 def test_recover_after_partial_diff_without_replay(self):
  c=p.Config(True,8123,TOKEN,False,'command',ENTITY); t=p.EntityTracker(ENTITY)
  t.feed(baseline(),c,NOW)
  self.assertIsNotNone(t.feed(change('alert-first-00000001','washer_finish'),c,NOW))
  # HA unavailable/restored: state only, then attribute-only patch, then
  # coherent atomic state+snapshot. The recovery snapshot stays silent.
  self.assertIsNone(t.feed(frame({'c':{ENTITY:{'+':{'s':'unavailable'}}}}),c,NOW))
  self.assertIsNone(t.feed(frame({'c':{ENTITY:{'+':{'a':{'snapshot':snap('alert-old-00000002','washer_finish')}}}}}),c,NOW))
  self.assertIsNone(t.feed(change('alert-restored-00001','washer_finish'),c,NOW))
  self.assertTrue(t.baseline)
  self.assertIsNone(t.feed(change('alert-restored-00001','washer_finish'),c,NOW))
  self.assertIsNotNone(t.feed(change('alert-next-000000001','washer_finish'),c,NOW))
  # Attribute removal invalidates too. A later coherent event re-establishes once.
  self.assertIsNone(t.feed(frame({'c':{ENTITY:{'+':{'lu':10},'-':{'a':['snapshot']}}}}),c,NOW))
  self.assertIsNone(t.feed(change('alert-recover-000001','washer_finish'),c,NOW))
  self.assertIsNotNone(t.feed(change('alert-final-00000001','washer_finish'),c,NOW))
 def test_oversized_integer_numeric_guard(self):
  for n in (10**400,-10**400,float('inf'),float('nan'),True):
   self.assertIsNone(p.validate_details('vacuum_return',{'battery':n}))
  self.assertEqual(p.validate_details('vacuum_return',{'battery':100}),{'battery':100})
 def test_quiet_and_config(self):
  with self.assertRaises(ValueError):p.Config(True,8123,TOKEN,False)
  at=NOW.replace(hour=23)
  t=p.EntityTracker(ENTITY);c=p.Config(True,8123,TOKEN,True,'command',ENTITY);t.feed(baseline(),c,at)
  e=t.feed(change('test-night-0000000000',at=at),c,at)
  self.assertFalse(p.eligible_to_speak(e,at))
 def test_entry_refuses_nonrunner(self):
  r=subprocess.run([sys.executable,'-B','-m','src.plugin','--daemon-addr','invalid-host:9','--plugin-id',p.PLUGIN_ID],cwd=ROOT,capture_output=True,timeout=5)
  self.assertNotEqual(r.returncode,0)
  self.assertIn(b'Authorised local Astra SDK runner required',r.stderr)
class Protocol(unittest.IsolatedAsyncioTestCase):
 async def test_reconnect_baseline_never_replays(self):
  count=0
  reconnect=asyncio.Event()
  async def handler(ws):
   nonlocal count
   count+=1
   await ws.send('{"type":"auth_required"}');await ws.recv()
   await ws.send('{"type":"auth_ok"}');await ws.recv()
   await ws.send('{"id":1,"type":"result","success":true}')
   if count==1:
    await ws.send(baseline('test-before-disconnect'))
    await ws.close()
   else:
    await ws.send(baseline('test-missed-offline-01'))
    await ws.send(change('test-missed-offline-01'))
    reconnect.set()
    await ws.wait_closed()
  with tempfile.TemporaryDirectory() as d,patch.dict(os.environ,APPDATA=d),patch.object(p,'MIN_BACKOFF',0):
   async with serve(handler,'127.0.0.1',0) as server:
    inst=p.HouseholdVoice();host=Host();inst.host=host;inst.active_triggers={'on_household_event'}
    await inst.on_config_changed({'enabled':True,'port':server.sockets[0].getsockname()[1],'token':TOKEN,'entity_id':ENTITY,'route':'command'})
    await inst.on_start();await asyncio.wait_for(reconnect.wait(),5);await asyncio.sleep(.1)
    self.assertEqual(host.events,[])
    await inst.on_shutdown()

 async def test_real_websocket_and_lifecycle(self):
  seen=[]
  async def handler(ws):
   await ws.send('{"type":"auth_required"}');seen.append(json.loads(await ws.recv()))
   await ws.send('{"type":"auth_ok"}');seen.append(json.loads(await ws.recv()))
   await ws.send('{"id":1,"type":"result","success":true}')
   await ws.send(baseline('test-baseline-000000'))
   await ws.send(change('test-baseline-000000'))
   await ws.send(change('test-live-0000000001'))
   await ws.send(change('test-live-0000000001'))
   await ws.send(change('test-live-0000000002'))
   await ws.wait_closed()
  with tempfile.TemporaryDirectory() as d,patch.dict(os.environ,APPDATA=d),patch.object(p,'eligible_to_speak',lambda alert,now:alert.kind=='test'),patch.object(p,'is_fresh',lambda at,now:True),patch.object(p,'in_speaking_hours',lambda now:True):
   # Inject fixed time into validate_event only; test quiet separately above.
   original=p.validate_event
   with patch.object(p,'validate_event',lambda event,settings,now=None:original(event,settings,NOW)):
    async with serve(handler,'127.0.0.1',0) as server:
     inst=p.HouseholdVoice();host=Host();inst.host=host;inst.active_triggers={'on_household_event'}
     await inst.on_config_changed({'enabled':True,'port':server.sockets[0].getsockname()[1],'token':TOKEN,'entity_id':ENTITY,'allow_test':True,'route':'command'})
     self.assertIsNone(inst._worker)
     await inst.on_start();await asyncio.wait_for(host.called.wait(),5);await asyncio.sleep(.1)
     self.assertEqual(seen,[{'type':'auth','access_token':TOKEN},{'id':1,'type':'subscribe_entities','entity_ids':[ENTITY]}])
     self.assertEqual(len(host.events),1)
     self.assertEqual(host.events[0][1]['kind'],'test')
     await inst.on_shutdown();self.assertIsNone(inst._worker)
if __name__=='__main__':unittest.main(verbosity=2)
