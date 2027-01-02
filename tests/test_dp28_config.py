"""0.3.5 config and session lifecycle. Loopback-only synthetic HA, temp DB, no hardware or real Astra."""
import asyncio, json, os, tempfile, time, unittest, sqlite3
from unittest.mock import patch
from time import time_ns
from datetime import datetime
from websockets.asyncio.server import serve
from test_offline import p, TOKEN, ENTITY, baseline, change
from test_dispatch_queue import handshake, until

BASE=dict(enabled=True,port=8123,token=TOKEN,entity_id=ENTITY,allow_test=False,route='voice')
class ConfigTests(unittest.TestCase):
 def test_old_schema_and_positional_preserved(self):
  old=p.Config.from_mapping(BASE)
  self.assertEqual(old,p.Config(True,8123,TOKEN,False,'voice',ENTITY))
  self.assertIs(old.enable_dp28,False);self.assertIs(old.dp28_active,False)
  self.assertIs(p.Config().enable_dp28,False)
 def test_strict_boolean_and_unknown_fields(self):
  for v in (1,0,'true','false',None,[],{},1.0):
   with self.subTest(v=v),self.assertRaises(ValueError):p.Config.from_mapping({**BASE,'enable_dp28':v})
  with self.assertRaises(ValueError):p.Config.from_mapping({**BASE,'source':'arbitrary'})
  with self.assertRaises(ValueError):p.Config.from_mapping({**BASE,'enable_dp28':True,'bridge_url':'http://evil.invalid'})
 def test_effective_gate_matrix(self):
  for enabled in (False,True):
   for test_only in (False,True):
    for route in ('voice','command'):
     for flag in (False,True):
      c=p.Config.from_mapping({**BASE,'enabled':enabled,'allow_test':test_only,'route':route,'enable_dp28':flag})
      self.assertEqual(c.dp28_active,enabled and flag and not test_only and route=='voice')

class Host:
 def __init__(self):self.voice=[];self.commands=[];self.stops=0
 async def speak(self,text):self.voice.append(text)
 async def fire_trigger(self,name,payload):self.commands.append(name)
 async def stop_speaking(self):self.stops+=1

class WireFixture:
 def __init__(self,accept=True):self.sessions=[];self.accept=accept;self.initial_active={}
 async def handler(self,ws):
  cur=dict(ws=ws,requests=[],closed=False,ready=False,epoch=f'{len(self.sessions)+1:032x}')
  self.sessions.append(cur)
  try:
   await handshake(ws)
   cur['ready']=True
   async for raw in ws:
    m=json.loads(raw);cur['requests'].append(m)
    if m['type']=='household_incident_bridge/subscribe_v2':
     assert m==dict(id=2,type='household_incident_bridge/subscribe_v2')
     await ws.send(json.dumps(dict(id=2,type='result',success=self.accept)))
     if self.accept:await self.frame(cur,1,self.initial_active.get(len(self.sessions),{}))
    elif m['type']=='household_incident_bridge/check_v2':
     await ws.send(json.dumps(dict(id=m['id'],type='result',success=True,result=True)))
    else:raise AssertionError(m['type'])
  finally:cur['closed']=True
 async def frame(self,s,seq,active):
  await s['ws'].send(json.dumps(dict(id=2,type='event',event=dict(v=2,source='tefal',epoch=s['epoch'],seq=seq,observed_us=time_ns()//1000,active=active))))

class ReleaseSessionTests(unittest.IsolatedAsyncioTestCase):
 async def start(self,server,host,settings):
  inst=p.HouseholdVoice();inst.host=host;inst.active_triggers={'on_household_event'}
  config={**BASE,'port':server.sockets[0].getsockname()[1],**settings}
  await inst.on_config_changed(config);await inst.on_start();return inst,config
 async def test_old_default_and_unsafe_modes_no_real_bridge(self):
  for settings in ({},{'enable_dp28':False},{'enable_dp28':True,'route':'command'},{'enable_dp28':True,'allow_test':True}):
   with self.subTest(settings=settings),tempfile.TemporaryDirectory() as d,patch.dict(os.environ,APPDATA=d,HOME=d),patch.object(p,'in_speaking_hours',return_value=True):
    w=WireFixture();host=Host()
    async with serve(w.handler,'127.0.0.1',0) as server:
     inst,cfg=await self.start(server,host,settings)
     try:
      await until(lambda:w.sessions and w.sessions[0]['ready']);s=w.sessions[0];await asyncio.sleep(.2)
      self.assertEqual(s['requests'],[])
      # Old v1 remains active in its existing mode, including test-only/command.
      eid='test-release-default-0001' if cfg['allow_test'] else 'alert-release-default-0001'
      kind='test' if cfg['allow_test'] else 'washer_finish'
      await s['ws'].send(change(eid,kind,at=datetime.now().astimezone()))
      await until(lambda:host.voice or host.commands)
      self.assertEqual(len(host.voice)+len(host.commands),1);self.assertEqual(s['requests'],[])
     finally:await inst.on_shutdown()
 async def test_optin_live_session_legacy_coexist_disable_and_reenable_baseline(self):
  with tempfile.TemporaryDirectory() as d,patch.dict(os.environ,APPDATA=d,HOME=d),patch.object(p,'in_speaking_hours',return_value=True):
   w=WireFixture();host=Host()
   async with serve(w.handler,'127.0.0.1',0) as server:
    inst,cfg=await self.start(server,host,{})
    try:
     await until(lambda:w.sessions and w.sessions[0]['ready']);s0=w.sessions[0];self.assertEqual(s0['requests'],[])
     on={**cfg,'enable_dp28':True};await inst.on_config_changed(on)
     await until(lambda:len(w.sessions)==2 and len(w.sessions[1]['requests'])==1);s=w.sessions[1];self.assertTrue(s0['closed'])
     self.assertEqual(s['requests'][0]['type'],'household_incident_bridge/subscribe_v2')
     # Baseline silent, one fresh incident and one correlated preflight on same socket.
     await w.frame(s,2,{'bit_0':'b'*32});await until(lambda:len(host.voice)==1)
     self.assertEqual(host.voice[0],p.Bridge.phrases['bit_0']);self.assertEqual(len(s['requests']),2)
     self.assertEqual(s['requests'][1]['type'],'household_incident_bridge/check_v2')
     await w.frame(s,3,{'bit_0':'b'*32});await asyncio.sleep(.15);self.assertEqual(len(host.voice),1);self.assertEqual(len(s['requests']),2)
     # A second incident during shared interval becomes pending. Disable should
     # drain it, close the old socket, and leave the legacy route working.
     await w.frame(s,4,{'bit_0':'b'*32,'bit_1':'c'*32});await asyncio.sleep(.1)
     await inst.on_config_changed({**cfg,'enable_dp28':False})
     await until(lambda:len(w.sessions)==3 and w.sessions[2]['ready']);s2=w.sessions[2];self.assertTrue(s['closed']);self.assertEqual(s2['requests'],[])
     self.assertEqual(len(host.voice),1)
     # 15-second shared monotonic/durable rate survives configuration changes.
     # Wait the actual shared interval; no patched budget or rate clocks.
     await s2['ws'].send(change('alert-release-legacy-0001','washer_finish',at=datetime.now().astimezone()))
     await until(lambda:len(host.voice)==2,timeout=21);self.assertEqual(host.voice[1],p.PHRASES['washer_finish']);self.assertEqual(s2['requests'],[])
     # Re-enable reconnect baseline: same active incident is never replayed.
     w.initial_active[4]={'bit_1':'c'*32}
     await inst.on_config_changed(on);await until(lambda:len(w.sessions)==4 and len(w.sessions[3]['requests'])==1);await asyncio.sleep(.2)
     self.assertEqual(len(host.voice),2);self.assertTrue(s2['closed'])
     # Unchanged config cannot start another worker/connection.
     await inst.on_config_changed(on);await asyncio.sleep(.2);self.assertEqual(len(w.sessions),4)
     # Malformed flag produces ordinary existing fail-closed configuration.
     await inst.on_config_changed({**cfg,'enable_dp28':'true'});await until(lambda:w.sessions[3]['closed']);self.assertFalse(inst._settings.enabled);self.assertIsNone(inst._worker)
    finally:await inst.on_shutdown()
   db=p.database_path(d);con=sqlite3.connect(db)
   try:
    rows=con.execute("select kind,disposition from claims order by kind").fetchall()
    self.assertEqual(sum(r==('incident_v2','attempt_reserved') for r in rows),1)
    self.assertEqual(sum(r==('washer_finish','attempt_reserved') for r in rows),1)
    self.assertNotIn(('incident_v2','queued'),rows)
   finally:con.close()
 async def test_bridge_denied_does_not_break_legacy(self):
  with tempfile.TemporaryDirectory() as d,patch.dict(os.environ,APPDATA=d,HOME=d),patch.object(p,'in_speaking_hours',return_value=True):
   w=WireFixture(accept=False);host=Host()
   async with serve(w.handler,'127.0.0.1',0) as server:
    inst,cfg=await self.start(server,host,{'enable_dp28':True})
    try:
     await until(lambda:w.sessions and len(w.sessions[0]['requests'])==1);s=w.sessions[0];await asyncio.sleep(.1)
     await s['ws'].send(change('alert-release-denied-0001','washer_finish',at=datetime.now().astimezone()));await until(lambda:host.voice)
     self.assertEqual(host.voice,[p.PHRASES['washer_finish']]);self.assertEqual(len(s['requests']),1)
    finally:await inst.on_shutdown()
