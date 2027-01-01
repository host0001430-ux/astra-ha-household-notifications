"""Local cross-process ownership; no actual appliance or voice service."""
import asyncio, os, sys, tempfile, subprocess, unittest, time
from pathlib import Path
from unittest.mock import patch
from test_offline import p, NOW
from test_dispatch_queue import status, until, handshake
from test_shared_rate import RecordingHost, at
from test_gate_dispatch import make_instance
from test_offline import change
from websockets.asyncio.server import serve

class Ownership(unittest.IsolatedAsyncioTestCase):
 def test_two_processes_no_touch_then_crash_recovery(self):
  with tempfile.TemporaryDirectory() as d,patch.dict(os.environ,APPDATA=d):
   st=p.DedupeStore();st.open();t=int(NOW.timestamp())
   a="alert-owner-queued-00001"
   assert st.claim(a,t,"washer_finish","queued")=="queued"
   rival=p.DedupeStore()
   code="from src.plugin import DedupeStore; s=DedupeStore(); s.open(); s.close()"
   cwd=Path(__file__).resolve().parents[1]
   try:
    with self.assertRaises(OSError):rival.open()
    rival.close()
    r=subprocess.run([sys.executable,"-B","-c",code],cwd=cwd,capture_output=True,timeout=5)
    assert r.returncode!=0
    assert status(a)=="queued"
   finally:st.close()
   # After actual owner has released the OS lock, recovery may abandon queued.
   r=subprocess.run([sys.executable,"-B","-c",code],cwd=cwd,capture_output=True,timeout=5)
   assert r.returncode==0
   assert status(a)=="abandoned_before_dispatch"
   again=p.DedupeStore();again.open()
   try:assert again.claim(a,t+15,"washer_finish","queued") is None
   finally:again.close()
 async def test_competing_process_while_waiting_does_not_steal(self):
  host=RecordingHost();first="alert-washer-owner-0001";second="alert-return-owner-0002"
  async def handler(ws):
   await handshake(ws);await ws.send(change(first,"washer_finish",at=at()))
   await until(lambda:len(host.spoken)==1)
   await ws.send(change(second,"vacuum_return",at=at()));await ws.wait_closed()
  with tempfile.TemporaryDirectory() as d,patch.dict(os.environ,APPDATA=d),patch.object(p,"in_speaking_hours",return_value=True),patch.object(p,"MIN_DISPATCH_INTERVAL",2):
   async with serve(handler,"127.0.0.1",0) as server:
    inst=await make_instance(server,host)
    try:
     await until(lambda:status(second)=="queued")
     code="from src.plugin import DedupeStore; s=DedupeStore(); s.open(); s.close()"
     r=await asyncio.to_thread(subprocess.run,[sys.executable,"-B","-c",code],cwd=Path(__file__).resolve().parents[1],capture_output=True,timeout=5)
     assert r.returncode!=0 and status(second)=="queued"
     await until(lambda:len(host.spoken)==2,timeout=5)
     assert host.times[1]-host.times[0]>=2 and status(second)=="attempt_reserved"
    finally:await inst.on_shutdown()
 async def test_monotonic_guard_rechecks_and_holds_initial_deadline(self):
  host=RecordingHost();eid="alert-return-monotonic-0001";go=asyncio.Event()
  async def handler(ws):
   await handshake(ws);await go.wait();await ws.send(change(eid,"vacuum_return",at=at()));await ws.wait_closed()
  with tempfile.TemporaryDirectory() as d,patch.dict(os.environ,APPDATA=d),patch.object(p,"in_speaking_hours",return_value=True):
   async with serve(handler,"127.0.0.1",0) as server:
    inst=await make_instance(server,host)
    try:
     inst._next_appliance_attempt=asyncio.get_running_loop().time()+1.1
     go.set()
     await until(lambda:status(eid)=="queued")
     await asyncio.sleep(.2)
     assert not host.spoken and status(eid)=="queued"
     await until(lambda:len(host.spoken)==1)
     assert status(eid)=="attempt_reserved"
    finally:await inst.on_shutdown()
