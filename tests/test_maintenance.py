import hashlib, os, tempfile, unittest
from datetime import timedelta
from unittest.mock import patch
from test_offline import p, NOW, ENTITY, TOKEN, baseline, change

CONFIG=p.Config(True,8123,TOKEN,False,"voice",ENTITY)
def key(kind, uid="a01234b678cd", count=1):
 return "alert-maint-"+hashlib.sha256(f"{kind}:{uid}:{count}".encode()).hexdigest()

class MaintenanceTests(unittest.TestCase):
 def test_all_six_validated_no_free_text(self):
  self.assertEqual(len(p.MAINTENANCE_KINDS),6)
  for kind in sorted(p.MAINTENANCE_KINDS):
   tr=p.EntityTracker(ENTITY); tr.feed(baseline(),CONFIG,NOW)
   eid=key(kind)
   alert=tr.feed(change(eid,kind),CONFIG,NOW)
   self.assertEqual(alert.kind,kind)
   self.assertEqual(alert.details,{})
   self.assertEqual(alert.phrase,p.PHRASES[kind])
   self.assertNotIn(eid, str(alert.payload()))
   self.assertEqual(alert.payload()["event_id"],hashlib.sha256(eid.encode()).hexdigest())
   self.assertTrue(p.eligible_to_speak(alert,NOW))
   self.assertIsNone(tr.feed(change(eid,kind),CONFIG,NOW))
   for details in ({"summary":"private"}, {"count":1}, {"resource":0}, {"uid":"abc"}):
    self.assertIsNone(tr.feed(change(key(kind,count=2),kind,details=details),CONFIG,NOW))
 def test_filters(self):
  kind="maintenance_side_brush"
  test=p.Config(True,8123,TOKEN,True,"voice",ENTITY)
  for cfg,k,eid,t in (
   (test,kind,key(kind),NOW),
   (CONFIG,kind,"alert-fake-maint-000001",NOW),
   (CONFIG,kind,key(kind),NOW-timedelta(seconds=91)),
   (CONFIG,kind,key(kind),NOW+timedelta(seconds=3)),
   (CONFIG,"maintenance_personal",key(kind),NOW),
   (CONFIG,"washer_finish",key(kind),NOW),
  ):
   tr=p.EntityTracker(ENTITY); tr.feed(baseline(),cfg,NOW)
   self.assertIsNone(tr.feed(change(eid,k,at=t),cfg,NOW))
 def test_daily_sensor_and_crossing_share_kind_budget(self):
  kind="maintenance_filter"
  morning="alert-maint-"+hashlib.sha256(b"daily-check:maintenance_filter:2030-01-01").hexdigest()
  crossing="alert-maint-"+hashlib.sha256(b"crossing:maintenance_filter:context:time").hexdigest()
  nextday="alert-maint-"+hashlib.sha256(b"daily-check:maintenance_filter:2030-01-02").hexdigest()
  with tempfile.TemporaryDirectory() as d,patch.dict(os.environ,APPDATA=d):
   st=p.DedupeStore();st.open()
   try:
    t=int(NOW.timestamp())
    assert st.claim(morning,t,kind,"attempt_reserved")=="attempt_reserved"
    assert st.claim(crossing,t+3600,kind,"attempt_reserved")=="rate_suppressed"
    assert st.claim(nextday,t+24*3600,kind,"attempt_reserved")=="attempt_reserved"
   finally:st.close()
 def test_separate_rate_and_same_kind_dedup(self):
  with tempfile.TemporaryDirectory() as d,patch.dict(os.environ,APPDATA=d):
   st=p.DedupeStore();st.open()
   try:
    t=int(NOW.timestamp())
    first="maintenance_side_brush"
    self.assertEqual(st.claim(key(first),t,first,"attempt_reserved"),"attempt_reserved")
    self.assertIsNone(st.claim(key(first),t+1,first,"attempt_reserved"))
    self.assertEqual(st.claim(key(first,"a01234b678ce"),t+1,first,"attempt_reserved"),"rate_suppressed")
    # Maintenance never blocks genuine appliance event kinds.
    self.assertEqual(st.claim("alert-washer-00000001",t+2,"washer_fault","attempt_reserved"),"attempt_reserved")
    for kind in sorted(p.MAINTENANCE_KINDS-{first}):
     self.assertEqual(st.claim(key(kind),t+3,kind,"attempt_reserved"),"attempt_reserved")
    self.assertEqual(st.claim("alert-washer-00000002",t+3,"washer_finish","attempt_reserved"),"rate_suppressed")
    self.assertEqual(st.claim("alert-washer-00000003",t+18,"washer_finish","attempt_reserved"),"attempt_reserved")
    # Next daily reminder may speak; same earlier occurrence still deduped within retention.
    self.assertEqual(st.claim(key(first,count=2),t+23*3600,first,"attempt_reserved"),"attempt_reserved")
    self.assertIsNone(st.claim(key(first),t+23*3600+5,first,"attempt_reserved"))
   finally:st.close()

if __name__=="__main__":unittest.main()
