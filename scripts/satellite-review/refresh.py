#!/usr/bin/env python3
"""Bounded NASA GIBS public imagery review feed; no secrets, no app deployment."""
import argparse,base64,datetime as dt,hashlib,io,json,os,pathlib,re,sys,tempfile,urllib.parse,urllib.request,urllib.error,zlib,xml.etree.ElementTree as ET
ROOT=pathlib.Path(__file__).resolve().parents[2]; DATA=ROOT/'data/satellite-review'; HERE=pathlib.Path(__file__).resolve().parent
API='https://gibs.earthdata.nasa.gov/wms/epsg4326/best/wms.cgi'; NS={'w':'http://www.opengis.net/wms'}
REGIONS=('ege','marmara','akdeniz','karadeniz'); LAYERS={'sst':'GHRSST_L4_MUR_Sea_Surface_Temperature','chl':'VIIRS_NOAA21_Chlorophyll_a'}
MAX_CALLS=17; MAX_BYTES=20*1024*1024; MAX_OBJECTS=256; W=1100; H=700
class Hold(Exception):pass
def utc():return dt.datetime.now(dt.timezone.utc)
def iso(x):return x.isoformat(timespec='seconds').replace('+00:00','Z')
def sha(b):return hashlib.sha256(b).hexdigest()
def stamp(s):return dt.datetime.fromisoformat(s.replace('Z','+00:00'))
def read(p):return json.loads(p.read_text())
def write(p,d):
 p.parent.mkdir(parents=True,exist_ok=True);t=p.with_suffix(p.suffix+'.tmp');t.write_text(json.dumps(d,ensure_ascii=False,sort_keys=True,separators=(',',':'))+'\n');os.replace(t,p)
def slot(now):return now.replace(hour=(now.hour//6)*6,minute=0,second=0,microsecond=0).strftime("%Y-%m-%dT%H:00Z")
def state_slot(d):
 if isinstance(d.get("slot"),str):return d["slot"]
 t=d.get("checkedAt") or d.get("reservedAt")
 return slot(stamp(t)) if t else ""
def state():
 d=read(DATA/'state.json')
 if d.get('version')!=1 or d.get('phase') not in ['idle','reserved','done','hold'] or not isinstance(d.get('day'),str):raise Hold('invalid_state')
 return d
def plan(now=None):
 now=now or utc();d=state();day=now.date().isoformat()
 if d['phase']=='hold':return 'hold'
 if state_slot(d)>=slot(now):return 'skip'
 if len(list((DATA/'objects').glob('*.png')))>=MAX_OBJECTS-16:return 'hold'
 write(DATA/'state.json',{'version':1,'day':day,'slot':slot(now),'phase':'reserved','reservedAt':iso(now)})
 return 'reserved'
class Budget:
 def __init__(self):self.calls=0;self.bytes=0
 def get(self,params,limit):
  if self.calls>=MAX_CALLS or self.bytes+limit>MAX_BYTES:raise Hold('budget')
  self.calls+=1;url=API+'?'+urllib.parse.urlencode(params)
  req=urllib.request.Request(url,headers={'User-Agent':'Hava360 public-data-review/1.0','Accept-Encoding':'identity'})
  try:
   with urllib.request.urlopen(req,timeout=23) as r:
    if urllib.parse.urlparse(r.geturl()).hostname!='gibs.earthdata.nasa.gov':raise Hold('unexpected_redirect')
    b=r.read(limit+1);self.bytes+=len(b)
    if len(b)>limit:raise Hold('byte_limit')
    return b
  except urllib.error.HTTPError as e:
   if e.code in (401,403,429):raise Hold('provider_'+str(e.code))
   raise
def defaults(xml,today):
 root=ET.fromstring(xml);out={}
 for l in root.findall('.//w:Layer',NS):
  n=l.findtext('w:Name',namespaces=NS)
  for kind,layer in LAYERS.items():
   if n!=layer:continue
   d=l.find('w:Dimension',NS);v=d.get('default') if d is not None else None
   try:date=dt.date.fromisoformat(v)
   except (TypeError,ValueError):raise Hold('bad_date')
   if date>today or (today-date).days>5:raise Hold('stale_or_future_source')
   out[kind]=date
 if set(out)!=set(LAYERS):raise Hold('missing_layer')
 return out
def mask(region,masks):
 from PIL import Image
 m=masks[region];raw=zlib.decompress(base64.b64decode(m['compressed']))
 if len(raw)!=W*H//8 or sha(raw)!=m['packed_sha256'] or m['width']!=W or m['height']!=H:raise Hold('mask_invalid')
 im=Image.frombytes('L',(W,H),bytes(255 if byte&(1<<bit) else 0 for byte in raw for bit in range(7,-1,-1)))
 if im.histogram()[255]!=m['water_count']:raise Hold('mask_count_mismatch')
 return im
def image_bytes(raw,land):
 from PIL import Image,ImageChops
 if raw[:8]!=b'\x89PNG\r\n\x1a\n':return None
 im=Image.open(io.BytesIO(raw))
 if im.size!=(W,H):return None
 im=im.convert('RGBA');alpha=ImageChops.multiply(im.getchannel('A'),land);count=W*H-alpha.histogram()[0];water=land.histogram()[255]
 if count<1000 or count/water<.01:return None
 # no invented pixels: transparent where provider alpha or conservative water mask is missing.
 im.putalpha(alpha);neutral=Image.new('RGBA',im.size,(0,0,0,0));neutral.alpha_composite(im)
 colors=neutral.getcolors(maxcolors=W*H)
 if colors is None or len([x for x in colors if x[1][3]>0])<8:return None
 buf=io.BytesIO();neutral.save(buf,format='PNG',optimize=True);b=buf.getvalue()
 if len(b)>1_000_000:return None
 return b,count,water
def valid_entry(e,region,kind,now):
 try:
  date=dt.date.fromisoformat(e['date']);h=e['sha256'];f=e['path']
  if e['region']!=region or e['kind']!=kind or e['layer']!=LAYERS[kind] or date>now.date() or not re.fullmatch('[0-9a-f]{64}',h) or f!='objects/'+h+'.png' or not 1<=e['bytes']<=1000000:return False
  q=DATA/f
  return q.is_file() and q.stat().st_size==e['bytes'] and sha(q.read_bytes())==h
 except Exception:return False
def collect(now=None,budget=None):
 now=now or utc();d=state();budget=budget or Budget()
 if d['phase']!='reserved' or state_slot(d)!=slot(now) or not 0<=(now-stamp(d['reservedAt'])).total_seconds()<1800:raise Hold('no_reservation')
 masks=read(HERE/'masks.json');prev=read(DATA/'manifest.json');old={(x.get('region'),x.get('kind')):x for x in prev.get('entries',[]) if isinstance(x,dict)};out=[];errors=[]
 try:
  dates=defaults(budget.get({'SERVICE':'WMS','REQUEST':'GetCapabilities','VERSION':'1.3.0'},4*1024*1024),now.date())
  for reg in REGIONS:
   land=mask(reg,masks);w,s,e,n=masks[reg]['bounds']
   for kind,layer in LAYERS.items():
    last=old.get((reg,kind));chosen=None
    for date in [dates[kind],dates[kind]-dt.timedelta(days=1)]:
     if last and valid_entry(last,reg,kind,now) and last['date']>=date.isoformat():chosen=last;break
     try:
      params={'SERVICE':'WMS','VERSION':'1.3.0','REQUEST':'GetMap','LAYERS':layer,'STYLES':'','CRS':'EPSG:4326','BBOX':f'{s},{w},{n},{e}','WIDTH':W,'HEIGHT':H,'FORMAT':'image/png','TRANSPARENT':'TRUE','TIME':date.isoformat()}
      raw=budget.get(params,1_000_000);result=image_bytes(raw,land)
      if not result:continue
      b,count,water=result;h=sha(b);f='objects/'+h+'.png';target=DATA/f;target.parent.mkdir(exist_ok=True)
      if target.exists():
       if sha(target.read_bytes())!=h:raise Hold('object_collision')
      else:
       if len(list(target.parent.glob('*.png')))>=MAX_OBJECTS:raise Hold('storage_cap')
       tmp=target.with_suffix('.tmp');tmp.write_bytes(b);os.replace(tmp,target)
      chosen={'region':reg,'kind':kind,'date':date.isoformat(),'layer':layer,'path':f,'sha256':h,'bytes':len(b),'waterCoverage':round(count/water,4)};break
     except Hold:raise
     except Exception:continue
    if chosen:out.append(chosen)
    elif last and valid_entry(last,reg,kind,now):out.append(last);errors.append(reg+':'+kind)
    else:errors.append(reg+':'+kind)
  # Never publish a partial/corrupt snapshot as complete. Per-region missing entries are explicitly listed.
  write(DATA/'manifest.json',{'version':1,'provider':'NASA GIBS','reviewOnly':True,'checkedAt':iso(now),'entries':out,'missing':errors})
  write(DATA/'state.json',{'version':1,'day':d['day'],'slot':slot(now),'phase':'done','checkedAt':iso(now),'calls':budget.calls,'bytes':budget.bytes,'available':len(out)})
  return 'done'
 except Hold as ex:
  write(DATA/'state.json',{'version':1,'day':d['day'],'slot':slot(now),'phase':'hold','checkedAt':iso(now),'reason':str(ex),'calls':budget.calls,'bytes':budget.bytes});return 'hold'
 except Exception:
  write(DATA/'state.json',{'version':1,'day':d['day'],'slot':slot(now),'phase':'done','checkedAt':iso(now),'reason':'source_unavailable','calls':budget.calls,'bytes':budget.bytes});return 'unavailable'
if __name__=='__main__':
 parser=argparse.ArgumentParser();parser.add_argument('command',choices=['plan','collect']);args=parser.parse_args();print(plan() if args.command=='plan' else collect())
