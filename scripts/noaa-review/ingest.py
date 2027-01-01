"""Bounded single-producer NOAA GFS ingest. Local review only; no deployed server."""
import argparse,contextlib,fcntl,hashlib,json,math,os,re,tempfile
from pathlib import Path
from datetime import datetime,timezone,timedelta
from email.utils import parsedate_to_datetime
import urllib.request,urllib.error
UTC=timezone.utc
FIELDS={"TMP":("2 m above ground","2t","K","heightAboveGround",2),"UGRD":("10 m above ground","10u","m s**-1","heightAboveGround",10),"VGRD":("10 m above ground","10v","m s**-1","heightAboveGround",10),"SNOD":("surface","sde","m","surface",0)}
MAX_SLOT=12_000_000; INDEX_MAX=250_000; FIELD_MAX=3_000_000; ATTEMPTS=5
BASE="https://noaa-gfs-bdp-pds.s3.amazonaws.com";SOURCE="NOAA/NCEP GFS via NOAA NODD AWS";REF_HASH="b5442060eacf7fcdd1818660ae5cbe287ef2aa55d1a0ab229c549c0367b9a61d"
ROOT=Path(__file__).resolve().parent
def check(v,msg):
 if not v:raise ValueError(msg)
def sha(b):return hashlib.sha256(b).hexdigest()
def pack(x):return json.dumps(x,ensure_ascii=False,sort_keys=True,separators=(",",":"),allow_nan=False).encode()
def dt(s):
 check(isinstance(s,str) and re.fullmatch(r"\d{4}-\d\d-\d\dT\d\d:\d\d:\d\d(?:\.\d{1,6})?(?:Z|\+00:00)",s),"UTC format")
 return datetime.fromisoformat(s.replace("Z","+00:00"))
def iso(t):return t.astimezone(UTC).isoformat()
def source(run,lead):
 check(run.tzinfo is not None and run.utcoffset()==timedelta(0) and run.hour in (0,6,12,18) and run.minute==run.second==run.microsecond==0,"cycle UTC")
 check(type(lead) is int and 1<=lead<=48,"bounded hourly lead")
 return f"{BASE}/gfs.{run:%Y%m%d}/{run:%H}/atmos/gfs.t{run:%H}z.pgrb2.0p25.f{lead:03d}"
def roster():
 b=(ROOT/'provinces.json').read_bytes();check(sha(b)==REF_HASH,"pinned 81 roster")
 r=json.loads(b);check(len(r)==81 and len({x['id'] for x in r})==81,"unique 81");return r
def ranges(idx,run,lead):
 check(0<len(idx)<=INDEX_MAX,"index cap")
 lines=[x.split(':') for x in idx.decode('ascii').splitlines()]
 check(len(lines)>=5 and all(len(x)>=7 and x[0].isdigit() and x[1].isdigit() for x in lines),"index format")
 offs=[int(x[1]) for x in lines];check(offs[0]==0 and all(a<b for a,b in zip(offs,offs[1:])),"index offsets strict")
 check(all(x[2]==f'd={run:%Y%m%d%H}' for x in lines),"mixed cycle index")
 out={}
 for j,x in enumerate(lines):
  if x[3] not in FIELDS or x[4]!=FIELDS[x[3]][0]:continue
  check(x[5]==f'{lead} hour fcst' and x[3] not in out and j+1<len(lines),"field identity/time/duplicate")
  a,b=offs[j],offs[j+1]-1;check(0<b-a+1<=FIELD_MAX,"field cap");out[x[3]]=(a,b)
 check(set(out)==set(FIELDS) and len(idx)+sum(b-a+1 for a,b in out.values())<=MAX_SLOT,"slot byte cap/fields")
 return out
class Stop(Exception):pass
class NoRedirect(urllib.request.HTTPRedirectHandler):
 def redirect_request(self,*args,**kwargs):return None
class Http:
 def __init__(self):self.used=0;self.calls=0;self.opener=urllib.request.build_opener(NoRedirect())
 def get(self,url,expected,cap,byte_range=None):
  check(re.fullmatch(re.escape(BASE)+r'/gfs.\d{8}/(?:00|06|12|18)/atmos/gfs.t(?:00|06|12|18)z.pgrb2.0p25.f\d{3}(?:\.idx)?',url) and self.calls<ATTEMPTS and 0<cap<=MAX_SLOT-self.used,"approved endpoint/cap")
  self.calls+=1;heads={"Accept-Encoding":"identity","User-Agent":"Hava360-local-ingest-review/1"}
  if byte_range:heads["Range"]=f"bytes={byte_range[0]}-{byte_range[1]}"
  req=urllib.request.Request(url,headers=heads)
  try:
   with self.opener.open(req,timeout=20) as resp:
    check(resp.status==expected and resp.geturl()==url,"unexpected status/redirect")
    h={k.lower():v for k,v in resp.headers.items()};check(h.get('content-encoding','identity')=='identity',"content encoding")
    n=int(h.get('content-length','-1'));check(0<n<=cap,"declared byte cap")
    if byte_range:check(n==byte_range[1]-byte_range[0]+1,"declared range length")
    content=resp.read(n);self.used+=len(content);check(len(content)==n and self.used<=MAX_SLOT,"body size")
    return content,h,datetime.now(UTC)
  except urllib.error.HTTPError as ex:
   # No retry, no fallback, no read of error body (especially 403/429).
   raise Stop(f"HTTP {ex.code}; slot aborted, no retry") from None
class Replay:
 """Read only the already verified raw historical receipt, no network."""
 def __init__(self,path):self.path=Path(path);self.used=0;self.calls=0
 def get(self,url,expected,cap,byte_range=None):
  self.calls+=1;check(self.calls<=ATTEMPTS,"attempt cap")
  if expected==200:
   b=(self.path/'model.idx').read_bytes();at=datetime(2027,1,1,18,55,tzinfo=UTC);h={"content-length":str(len(b))}
  else:
   match=None
   for name in FIELDS:
    raw=(self.path/(name+'.hdr')).read_text();m=re.search(r'(?im)^content-range:\s*bytes (\d+)-(\d+)/(\d+)',raw)
    if m and tuple(map(int,m.groups()[:2]))==byte_range:
     check(match is None,"duplicate receipt");match=name
     check("HTTP/2 206" in raw,"not 206 receipt")
     h={k.lower():v.strip() for k,v in [line.split(':',1) for line in raw.split("HTTP/2 206",1)[1].splitlines() if ':' in line]}
   check(match is not None,"raw receipt missing");b=(self.path/(match+'.grib2')).read_bytes();at=parsedate_to_datetime(h['date']).astimezone(UTC)
  self.used+=len(b);check(len(b)<=cap and self.used<=MAX_SLOT,"replay cap");return b,h,at
def decode_field(raw,k,run,valid,ref):
 import eccodes as e
 check(raw[:4]==b'GRIB' and raw[-4:]==b'7777' and int.from_bytes(raw[8:16],'big')==len(raw),"GRIB boundary")
 g=e.codes_new_from_message(raw);check(g is not None,"GRIB decode")
 try:
  keys=['shortName','name','units','typeOfLevel','level','dataDate','dataTime','validityDate','validityTime','stepType','stepRange','gridType','Ni','Nj','numberOfDataPoints','latitudeOfFirstGridPointInDegrees','longitudeOfFirstGridPointInDegrees','latitudeOfLastGridPointInDegrees','longitudeOfLastGridPointInDegrees','iDirectionIncrementInDegrees','jDirectionIncrementInDegrees','bitmapPresent','numberOfMissing','centre','edition']
  m={x:e.codes_get(g,x) for x in keys}
  lead=int((valid-run).total_seconds()//3600)
  check((m['shortName'],m['units'],m['typeOfLevel'],m['level'])==FIELDS[k][1:],"GRIB field units/level")
  check((m['dataDate'],m['dataTime'],m['validityDate'],m['validityTime'],m['stepType'],m['stepRange'],m['centre'],m['edition'])==(int(run.strftime('%Y%m%d')),run.hour*100,int(valid.strftime('%Y%m%d')),valid.hour*100,'instant',str(lead),'kwbc',2),"GRIB run valid metadata")
  check((m['gridType'],m['Ni'],m['Nj'],m['numberOfDataPoints'],m['iDirectionIncrementInDegrees'],m['jDirectionIncrementInDegrees'],m['latitudeOfFirstGridPointInDegrees'],m['longitudeOfFirstGridPointInDegrees'],m['latitudeOfLastGridPointInDegrees'],m['longitudeOfLastGridPointInDegrees'])==('regular_ll',1440,721,1038240,.25,.25,90,0,-90,359.75),"GRIB grid")
  bitmap=e.codes_get_array(g,'bitmap') if m['bitmapPresent'] else None
  points={}
  for r in ref:
   p=e.codes_grib_find_nearest(g,r['lat'],r['lon'])[0];a,b,d,i=float(p['lat']),float(p['lon']),float(p['distance']),int(p['index'])
   check(0<=i<1038240 and i==round((90-a)*4)*1440+round(b*4) and 0<=d<=20 and abs(a-r['lat'])<=.126 and abs(b-r['lon'])<=.126,"grid identity")
   v=None if bitmap is not None and bitmap[i]==0 else float(p['value'])
   check(v is None or math.isfinite(v),"nonfinite field")
   points[r['id']]=(i,a,b,d,v)
  return m,points
 finally:e.codes_release(g)
def collect(run,lead,transport,decoder=decode_field):
 url=source(run,lead);valid=run+timedelta(hours=lead);ref=roster()
 idx,ih,idx_received=transport.get(url+'.idx',200,INDEX_MAX);rr=ranges(idx,run,lead)
 ev={};points={};etag=None;full=None
 for k,(a,b) in rr.items():
  raw,h,received=transport.get(url,206,b-a+1,(a,b))
  m=re.fullmatch(rf"bytes {a}-{b}/(\d+)",h.get('content-range',''))
  check(m and int(h['content-length'])==len(raw)==b-a+1 and int(m[1])>b and int(m[1])<=1_000_000_000,"HTTP206 range identity")
  tag=h.get('etag','');check(re.fullmatch(r'"[a-fA-F0-9]+(?:-\d+)?"',tag) and (etag is None or tag==etag) and (full is None or int(m[1])==full),"same object ETag/size")
  etag=tag;full=int(m[1]);served=parsedate_to_datetime(h['date']).astimezone(UTC)
  check(run<=received and abs((received-served).total_seconds())<=600,"receipt time")
  meta,p=decoder(raw,k,run,valid,ref);points[k]=p
  ev[k]={"range":[a,b],"status":206,"total_file_bytes":full,"etag":etag,"bytes":len(raw),"sha256":sha(raw),"received_utc":iso(received),"http_date_utc":iso(served),"metadata":meta}
 received=max([idx_received]+[dt(x['received_utc']) for x in ev.values()]);expires=min(valid,received)+timedelta(hours=2)
 check(run<=idx_received<=received and abs((valid-received).total_seconds())<7200,"receipt outside supported slot")
 rows=[]
 for r in ref:
  p=[points[k][r['id']] for k in FIELDS];check(all(x[:4]==p[0][:4] for x in p),"noncoincident model cells")
  i,a,b,d,t=p[0];u,v,s=[x[-1] for x in p[1:]]
  check(t is None or 183.15<=t<=343.15,"temperature range");check(u is None or abs(u)<=120,"u range");check(v is None or abs(v)<=120,"v range");check(s is None or 0<=s<=30,"depth range")
  w=None if u is None or v is None else math.hypot(u,v);check(w is None or w<=120,"wind range")
  rows.append({"id":r['id'],"name":r['name'],"grid_index":i,"grid_lat":a,"grid_lon":b,"grid_distance_km":round(d,3),"temperature_c":None if t is None else round(t-273.15,2),"wind_kmh":None if w is None else round(w*3.6,2),"snow_depth_cm":None if s is None else round(s*100,2)})
 check(sum(x['bytes'] for x in ev.values())+len(idx)==transport.used<=MAX_SLOT and transport.calls==ATTEMPTS,"slot accounting")
 return {"schema":1,"mode":"central-review","public_eligible":False,"model_only":True,"source":SOURCE,"source_url":url,"license":"NOAA NODD public open data; unrestricted use","attribution":"NOAA/NCEP GFS; Hava360 nearest-grid extraction and unit conversion; model forecast, not observation.","run_utc":iso(run),"valid_utc":iso(valid),"received_utc":iso(received),"expires_at":iso(expires),"lead_hours":lead,"download_bytes":transport.used,"index_sha256":sha(idx),"index_bytes":len(idx),"index_received_utc":iso(idx_received),"fields":ev,"rows":rows}
def envelope(x):return pack({"sha256":sha(pack(x)),"snapshot":x})
def validate(raw,now,explicit=False):
 if not explicit or not isinstance(raw,bytes) or not 0<len(raw)<=65536:return None
 try:
  obj=json.loads(raw);check(pack(obj)==raw and set(obj)=={'sha256','snapshot'} and sha(pack(obj['snapshot']))==obj['sha256'],"canonical digest")
  x=obj['snapshot'];run,valid,got,expiry=map(dt,[x['run_utc'],x['valid_utc'],x['received_utc'],x['expires_at']])
  check(set(x)=={'schema','mode','public_eligible','model_only','source','source_url','license','attribution','run_utc','valid_utc','received_utc','expires_at','lead_hours','download_bytes','index_sha256','index_bytes','index_received_utc','fields','rows'} and x['schema']==1 and x['license']=='NOAA NODD public open data; unrestricted use' and x['attribution']=='NOAA/NCEP GFS; Hava360 nearest-grid extraction and unit conversion; model forecast, not observation.' and x['mode']=='central-review' and x['public_eligible'] is False and x['model_only'] is True and x['source']==SOURCE and x['source_url']==source(run,x['lead_hours']) and valid==run+timedelta(hours=x['lead_hours']) and run<=got and abs((valid-got).total_seconds())<7200 and expiry==min(valid,got)+timedelta(hours=2),"model identity/time")
  rr=roster();rows=x['rows'];check(len(rows)==81 and set(x['fields'])==set(FIELDS) and x['download_bytes']<=MAX_SLOT,"coverage/budget")
  check(type(x['index_bytes']) is int and 0<x['index_bytes']<=INDEX_MAX and re.fullmatch('[0-9a-f]{64}',x['index_sha256']) and run<=dt(x['index_received_utc'])<=got,"index receipt")
  total=x['index_bytes'];last=dt(x['index_received_utc']);ranges=[];etags=set();sizes=set()
  for k,f in x['fields'].items():
   check(set(f)=={'range','status','total_file_bytes','etag','bytes','sha256','received_utc','http_date_utc','metadata'} and f['status']==206 and re.fullmatch('[0-9a-f]{64}',f['sha256']),"field evidence")
   a,b=f['range'];check(type(a) is int and type(b) is int and 0<=a<=b<f['total_file_bytes']<=1_000_000_000 and type(f['bytes']) is int and 0<f['bytes']==b-a+1<=FIELD_MAX,"receipt range")
   t=dt(f['received_utc']);check(run<=t<=got and abs((t-dt(f['http_date_utc'])).total_seconds())<=600,"receipt clock")
   last=max(last,t);total+=f['bytes'];ranges.append((a,b));etags.add(f['etag']);sizes.add(f['total_file_bytes']);m=f['metadata']
   check((m['shortName'],m['units'],m['typeOfLevel'],m['level'])==FIELDS[k][1:] and (m['dataDate'],m['dataTime'],m['validityDate'],m['validityTime'],m['stepType'],m['stepRange'],m['centre'],m['edition'])==(int(run.strftime('%Y%m%d')),run.hour*100,int(valid.strftime('%Y%m%d')),valid.hour*100,'instant',str(x['lead_hours']),'kwbc',2),"source semantics")
   check((m['gridType'],m['Ni'],m['Nj'],m['numberOfDataPoints'],m['iDirectionIncrementInDegrees'],m['jDirectionIncrementInDegrees'])==('regular_ll',1440,721,1038240,.25,.25),"grid metadata")
  ranges.sort();check(last==got and total==x['download_bytes']<=MAX_SLOT and len(sizes)==len(etags)==1 and re.fullmatch(r'"[a-fA-F0-9]+(?:-\d+)?"',next(iter(etags))) and all(a[1]<b[0] for a,b in zip(ranges,ranges[1:])),"field receipts aggregate")
  for r,v in zip(rr,rows):
   check(set(v)=={'id','name','grid_index','grid_lat','grid_lon','grid_distance_km','temperature_c','wind_kmh','snow_depth_cm'},"row schema")
   check(r['id']==v['id'] and r['name']==v['name'] and abs(v['grid_lat']-r['lat'])<=.126 and abs(v['grid_lon']-r['lon'])<=.126 and 0<=v['grid_distance_km']<=20 and v['grid_index']==round((90-v['grid_lat'])*4)*1440+round(v['grid_lon']*4),"row identity")
   for key,lo,hi in [('temperature_c',-90,70),('wind_kmh',0,432),('snow_depth_cm',0,3000)]:
    a=v[key];check(a is None or type(a) in (int,float) and math.isfinite(a) and lo<=a<=hi,"row value")
  if now<got or now>=expiry:return None
  state='future_forecast_only' if now<valid else 'valid_model'
  return {"state":state,"snapshot":x}
 except (ValueError,TypeError,KeyError,IndexError,OverflowError):return None
def atomic(path,raw):
 path.parent.mkdir(parents=True,exist_ok=True);fd,tmp=tempfile.mkstemp(dir=path.parent)
 try:
  with os.fdopen(fd,'wb') as f:f.write(raw);f.flush();os.fsync(f.fileno())
  os.replace(tmp,path)
  d=os.open(path.parent,os.O_RDONLY);os.fsync(d);os.close(d)
 finally:
  if os.path.exists(tmp):os.unlink(tmp)
@contextlib.contextmanager
def lock(root):
 root.mkdir(parents=True,exist_ok=True)
 with (root/'producer.lock').open('a') as f:
  fcntl.flock(f,fcntl.LOCK_EX|fcntl.LOCK_NB);yield
def reserve(root,run,now):
 key=run.strftime('%Y%m%d%H');p=root/'attempts'/key
 day=root/'attempt-days'/now.strftime('%Y%m%d')
 check(not p.exists(),"cycle attempt already consumed")
 count=int(day.read_text()) if day.exists() else 0
 check(0<=count<4,"four attempts per execution UTC day")
 # Write day cap first: a crash may consume a slot, but cannot gain free attempts.
 atomic(day,str(count+1).encode());atomic(p,b'consumed\n')
def publish(root,raw,now):
 check(validate(raw,now,True) is not None,"invalid/stale review")
 digest=sha(raw);obj=root/'objects'/(digest+'.json');atomic(obj,raw)
 manifest=pack({"schema":1,"mode":"central-review","public_eligible":False,"object_sha256":digest})
 md=sha(manifest);atomic(root/'history'/(md+'.json'),manifest);atomic(root/'manifest.json',manifest);return md
def resolve(root,now,explicit=False,manifest=None):
 if not explicit:return None
 try:
  raw=manifest if manifest is not None else (root/'manifest.json').read_bytes();x=json.loads(raw);check(pack(x)==raw and set(x)=={'schema','mode','public_eligible','object_sha256'} and x['schema']==1 and x['mode']=='central-review' and x['public_eligible'] is False,"manifest")
  h=x['object_sha256'];check(re.fullmatch('[0-9a-f]{64}',h),"digest path");b=(root/'objects'/(h+'.json')).read_bytes();check(sha(b)==h,"object hash");return validate(b,now,True)
 except (OSError,ValueError,TypeError,KeyError):return None
def current(root,now,explicit=False):
 value=resolve(root,now,explicit);return value['snapshot'] if value is not None and value['state']=='valid_model' else None
def rollback(root,md,now):
 check(re.fullmatch('[0-9a-f]{64}',md),"history digest");m=(root/'history'/(md+'.json')).read_bytes();check(sha(m)==md and resolve(root,now,True,m) is not None,"rollback unavailable or stale");atomic(root/'manifest.json',m)
def main():
 p=argparse.ArgumentParser();p.add_argument('--run',required=True);p.add_argument('--lead',required=True,type=int);p.add_argument('--out',required=True,type=Path);p.add_argument('--replay',type=Path);p.add_argument('--allow-network-review',action='store_true');p.add_argument('--as-of');a=p.parse_args()
 run=dt(a.run);source(run,a.lead)
 check(bool(a.replay)!=a.allow_network_review,"select offline replay or explicit network review")
 if a.replay:check(a.as_of is not None,"historical explicit review clock")
 else:check(a.as_of is None,"network clock cannot be overridden");now=datetime.now(UTC);check(run<=now<=run+timedelta(hours=48) and abs((run+timedelta(hours=a.lead)-now).total_seconds())<7200,"not current slot")
 with lock(a.out):
  reserve(a.out,run,dt(a.as_of) if a.replay else now);t=Replay(a.replay) if a.replay else Http()
  raw=envelope(collect(run,a.lead,t));now=dt(a.as_of) if a.replay else datetime.now(UTC);md=publish(a.out,raw,now)
  print(json.dumps({"mode":"central-review","calls":t.calls,"bytes":t.used,"manifest":md},indent=2))
if __name__=='__main__':main()
