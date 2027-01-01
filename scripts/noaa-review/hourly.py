"""Three-phase review-only scheduler. Workflow must persist each phase before next network call."""
import argparse,copy,json,hashlib,re,sys,os,tempfile
from pathlib import Path
from datetime import datetime,timezone,timedelta
from email.utils import parsedate_to_datetime
import urllib.error
import ingest
UTC=timezone.utc; H=timedelta(hours=1)
MAX_OBJECTS=512; DATA=Path("data/noaa-review")
def stamp(t):return t.astimezone(UTC).isoformat()
def dt(s):return ingest.dt(s)
def sha(b):return hashlib.sha256(b).hexdigest()
def check(x,msg):
 if not x:raise ValueError(msg)
def read_json(path):
 raw=path.read_bytes();check(0<len(raw)<=131072,"state limit");o=json.loads(raw);check(ingest.pack(o)==raw,"noncanonical state");return o
def write(path,obj):ingest.atomic(path,ingest.pack(obj))
def initialize():return {"schema":1,"mode":"central-review","public_eligible":False,"last_check":None,"pending":None,"probes":[],"batches":[],"hold":None}
def validate_state(s):
 check(set(s)==set(initialize()) and s["schema"]==1 and s["mode"]=="central-review" and s["public_eligible"] is False,"state identity")
 if s["last_check"] is not None:dt(s["last_check"])
 check(isinstance(s["probes"],list) and len(s["probes"])<=512 and isinstance(s["batches"],list) and len(s["batches"])<=256,"ledger cap")
 seen=set()
 for p in s["probes"]:
  check(set(p)=={"slot","run","day","status"} and dt(p["slot"]).minute==50 and re.fullmatch(r"\d{4}-\d\d-\d\d",p["day"]) and p["status"] in ("reserved","ready","not_ready","blocked_403","rate_limited_429","failed","unchanged"),"probe ledger")
  ingest.source(dt(p["run"]),5);k=(p["run"],p["slot"]);check(k not in seen,"probe duplicate");seen.add(k)
 seen=set()
 for b in s["batches"]:
  check(set(b)=={"run","day","index_sha256","status"} and re.fullmatch(r"[a-f0-9]{64}",b["index_sha256"]) and b["status"] in ("reserved","updated_review","unchanged","failed_no_retry","blocked_403","rate_limited_429"),"batch ledger")
  ingest.source(dt(b["run"]),5);check(b["run"] not in seen,"batch duplicate");seen.add(b["run"])
 if s["hold"] is not None:
  h=s["hold"];check(set(h)=={"state","until"} and h["state"] in ("blocked_403","rate_limited_429") and ((h["state"]=="blocked_403" and h["until"] is None) or (h["state"]=="rate_limited_429" and dt(h["until"]))),"hold")
 if s["pending"] is not None:
  p=s["pending"];check(set(p)=={"slot","run","phase"} and p["phase"] in ("probe","batch") and dt(p["slot"]).minute==50,"pending")
  matches=[e for e in s["probes"] if e["slot"]==p["slot"] and e["run"]==p["run"]]
  check(len(matches)==1 and matches[0]["status"]==("reserved" if p["phase"]=="probe" else "ready"),"pending probe identity")
  if p["phase"]=="batch":check(any(b["run"]==p["run"] and b["status"]=="reserved" for b in s["batches"]),"pending batch identity")
 return s
def load(root):return validate_state(read_json(root/"state.json"))
def status(root,s,now,state):
 # Status is separate from actual valid/received timestamps; pointer not touched on check.
 current=ingest.resolve(root,now,True);v=current["snapshot"] if current else None
 write(root/"state.json",s)
 write(root/"status.json",{"schema":1,"mode":"central-review","public_eligible":False,"checked_at":stamp(now),"status":state,"data_received_at":v["received_utc"] if v else None,"valid_at":v["valid_utc"] if v else None,"expires_at":v["expires_at"] if v else None,"model_state":current["state"] if current else "missing_or_stale"})
 return state
def slot(now):
 if 10<=now.minute<50:return None
 b=now if now.minute>=50 else now-H
 return b.replace(minute=50,second=0,microsecond=0)
def plan(root,now):
 s=load(root); sl=slot(now)
 if sl is None:return "outside_window"
 key=stamp(sl)
 if s["last_check"] and key<=s["last_check"]:return "duplicate_or_clock_rollback"
 # Previous invocation crash: record remains consumed; never resume by accident.
 s["pending"]=None;s["last_check"]=key
 h=s["hold"]
 if h and (h["until"] is None or now<dt(h["until"])):return status(root,s,now,h["state"])
 # prune only old ledger after 32 days to fit 512/256; no raw/object deletion.
 old=now-timedelta(days=32)
 s["probes"]=[x for x in s["probes"] if dt(x["slot"])>=old]
 s["batches"]=[x for x in s["batches"] if dt(x["run"])>=old]
 b=sl.replace(minute=0)-4*H;run=b.replace(hour=(b.hour//6)*6);due=run+timedelta(hours=4,minutes=50)
 if sl not in (due,due+H) or now>=run+7*H:return status(root,s,now,"not_due")
 runkey=stamp(run);day=now.date().isoformat()
 if any(x["run"]==runkey for x in s["batches"]):return status(root,s,now,"cycle_already_consumed")
 if len([x for x in s["probes"] if x["run"]==runkey])>=2 or len([x for x in s["probes"] if x["day"]==day])>=8 or len([x for x in s["batches"] if x["day"]==day])>=4:return status(root,s,now,"cap")
 if len(list((root/"objects").glob("*.json")))>=MAX_OBJECTS:return status(root,s,now,"storage_cap")
 s["probes"].append({"slot":key,"run":runkey,"day":day,"status":"reserved"})
 s["pending"]={"slot":key,"run":runkey,"phase":"probe"}
 return status(root,s,now,"probe_reserved")
class Blocked(Exception):pass
class RateLimited(Exception):
 def __init__(self,until):self.until=until
class NotReady(Exception):pass
class SafeHttp(ingest.Http):
 # Same endpoint/byte/range restriction as actual validated central producer; preserve HTTP status.
 def get(self,url,expected,cap,byte_range=None):
  check(re.fullmatch(re.escape(ingest.BASE)+r'/gfs.\d{8}/(?:00|06|12|18)/atmos/gfs.t(?:00|06|12|18)z.pgrb2.0p25.f\d{3}(?:\.idx)?',url) and self.calls<ingest.ATTEMPTS and 0<cap<=ingest.MAX_SLOT-self.used,"approved endpoint/cap")
  import urllib.request
  self.calls+=1;headers={"Accept-Encoding":"identity","User-Agent":"Hava360-open-review/1"}
  if byte_range:headers["Range"]=f"bytes={byte_range[0]}-{byte_range[1]}"
  try:
   with self.opener.open(urllib.request.Request(url,headers=headers),timeout=20) as resp:
    check(resp.status==expected and resp.geturl()==url,"status/redirect")
    h={k.lower():v for k,v in resp.headers.items()};check(h.get("content-encoding","identity")=="identity","encoding")
    n=int(h.get("content-length","-1"));check(0<n<=cap,"body cap")
    if byte_range:check(n==byte_range[1]-byte_range[0]+1,"range length")
    body=resp.read(n);self.used+=len(body);check(len(body)==n and self.used<=ingest.MAX_SLOT,"body size")
    return body,h,datetime.now(UTC)
  except urllib.error.HTTPError as ex:
   if ex.code==404 and byte_range is None:raise NotReady from None
   if ex.code==403:raise Blocked from None
   if ex.code==429:
    now=datetime.now(UTC);r=ex.headers.get("Retry-After","")
    try:until=now+timedelta(seconds=int(r)) if r.isdigit() else parsedate_to_datetime(r).astimezone(UTC)
    except (ValueError,TypeError,OverflowError):until=now+H
    raise RateLimited(max(until,now+H)) from None
   raise ValueError("upstream HTTP failure; no retry") from None
class CachedIndex:
 # No duplicate provider index fetch: preflight bytes used exactly once by ingest.collect.
 def __init__(self,http,idx,received,url):
  self.http=http;self.idx=idx;self.received=received;self.url=url;self.used=0;self.calls=0
 def get(self,url,expected,cap,byte_range=None):
  if self.calls==0:
   check(url==self.url+".idx" and expected==200 and len(self.idx)<=cap and byte_range is None,"preflight reuse mismatch")
   self.http.used=len(self.idx);self.http.calls=1
   result=(self.idx,{"content-length":str(len(self.idx))},self.received)
  else:
   result=self.http.get(url,expected,cap,byte_range)
  self.calls=self.http.calls;self.used=self.http.used;return result
def set_hold(s,ex,now):
 if isinstance(ex,Blocked):s["hold"]={"state":"blocked_403","until":None}
 else:s["hold"]={"state":"rate_limited_429","until":stamp(ex.until)}
 return s["hold"]["state"]
def pending(s,phase): 
 p=s["pending"];check(p and p["phase"]==phase,"not reserved");return p
def probe(root,temp,now,http=None):
 s=load(root);p=pending(s,"probe");entry=next(x for x in s["probes"] if x["slot"]==p["slot"] and x["run"]==p["run"])
 run=dt(p["run"]);url=ingest.source(run,5);s["pending"]=None
 # only allow same check window, no stale job catchup
 if slot(now) is None or stamp(slot(now))!=p["slot"]:entry["status"]="failed";return status(root,s,now,"late_job_hold")
 try:
  h=http or SafeHttp();idx,_,received=h.get(url+".idx",200,ingest.INDEX_MAX)
  ingest.ranges(idx,run,5)
  check(h.calls==1 and h.used==len(idx),"probe accounting")
  old=ingest.resolve(root,now,True)
  if old and old["snapshot"]["index_sha256"]==sha(idx):entry["status"]="unchanged";return status(root,s,now,"unchanged")
  # Durable once-per-cycle batch reservation BEFORE next network call.
  check(not any(x["run"]==p["run"] for x in s["batches"]) and len([x for x in s["batches"] if x["day"]==now.date().isoformat()])<4,"batch cap")
  temp.mkdir(parents=True,exist_ok=True,mode=0o700);ingest.atomic(temp/"index.bin",idx)
  write(temp/"index.json",{"run":p["run"],"slot":p["slot"],"received":stamp(received),"sha256":sha(idx)})
  entry["status"]="ready";s["batches"].append({"run":p["run"],"day":now.date().isoformat(),"index_sha256":sha(idx),"status":"reserved"});s["pending"]={**p,"phase":"batch"}
  return status(root,s,now,"batch_reserved")
 except NotReady:entry["status"]="not_ready";return status(root,s,now,"not_ready")
 except (Blocked,RateLimited) as ex:entry["status"]=set_hold(s,ex,now);return status(root,s,now,entry["status"])
 except Exception:entry["status"]="failed";return status(root,s,now,"probe_failed")
def batch(root,temp,now,http=None,collector=ingest.collect,final_clock=None):
 s=load(root);p=pending(s,"batch");entry=next(x for x in s["batches"] if x["run"]==p["run"])
 s["pending"]=None
 try:
  check(slot(now) is not None and stamp(slot(now))==p["slot"] and entry["status"]=="reserved","late or consumed batch")
  idx=(temp/"index.bin").read_bytes();m=read_json(temp/"index.json");check(m["run"]==p["run"] and m["slot"]==p["slot"] and m["sha256"]==sha(idx)==entry["index_sha256"],"preflight integrity")
  got=dt(m["received"]);check(dt(p["run"])<=got<=now and now-got<=timedelta(minutes=10),"preflight aged")
  t=CachedIndex(http or SafeHttp(),idx,got,ingest.source(dt(p["run"]),5))
  result=collector(dt(p["run"]),5,t);end=final_clock() if final_clock else datetime.now(UTC)
  raw=ingest.envelope(result);validated=ingest.validate(raw,end,True)
  check(validated is not None and result["run_utc"]==p["run"] and result["index_sha256"]==entry["index_sha256"] and t.calls==5 and t.used<=ingest.MAX_SLOT,"batch proof")
  old=ingest.resolve(root,end,True)
  if old and old["snapshot"]["run_utc"]>=p["run"]:entry["status"]="unchanged";return status(root,s,end,"unchanged")
  digest=sha(raw);path=root/"objects"/(digest+".json")
  if path.exists():check(path.read_bytes()==raw,"immutable object conflict")
  else:ingest.atomic(path,raw)
  manifest={"schema":1,"mode":"central-review","public_eligible":False,"object_sha256":digest}
  # Pointer last; remote git commit includes the entire coherent set.
  write(root/"manifest.json",manifest);entry["status"]="updated_review"
  return status(root,s,end,"updated_review")
 except (Blocked,RateLimited) as ex:entry["status"]=set_hold(s,ex,now);return status(root,s,now,entry["status"])
 except Exception:entry["status"]="failed_no_retry";return status(root,s,now,"failed_no_retry")
def main():
 p=argparse.ArgumentParser();p.add_argument("phase",choices=["plan","probe","batch"]);p.add_argument("--temp",type=Path,required=True);p.add_argument("--allow-network-review",action="store_true");a=p.parse_args()
 if a.phase!="plan" and not a.allow_network_review:raise SystemExit("network review flag required")
 root=DATA;now=datetime.now(UTC)
 if a.phase=="plan":x=plan(root,now)
 else:
  state=load(root)
  if not state["pending"] or state["pending"]["phase"]!=a.phase:x="no_reservation"
  else:x=(probe if a.phase=="probe" else batch)(root,a.temp,now)
 print(x)
if __name__=="__main__":main()
