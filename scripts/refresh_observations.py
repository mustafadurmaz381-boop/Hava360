"""Build bounded Türkiye observations from Meteostat public, raw observation dataset.
No secrets, no personal data, no model gap filling. Does not publish automatically."""
import datetime as dt
import json
import math
from pathlib import Path
import tempfile
import urllib.request
import pyarrow.parquet as pq

BASE = "https://data.meteostat.net/"
UA = "Hava360-Observation-Prototype/0.1"
FIELDS = {"temp": (-80,65), "rhum": (0,100), "wspd": (0,300), "wpgt": (0,450), "wdir": (0,360), "pres": (800,1150)}
def get(name, dest, limit=12*1024*1024):
    request=urllib.request.Request(BASE+name,headers={"User-Agent":UA})
    with urllib.request.urlopen(request,timeout=25) as res:
        body=res.read(limit+1)
        if len(body)>limit: raise ValueError("Input exceeds bounded size")
        dest.write_bytes(body)
def number(n, low, high):
    if isinstance(n,(int,float)) and not isinstance(n,bool) and math.isfinite(n) and low<=n<=high:
        return round(float(n),2)
    return None
def convert(station_path, observation_path, now=None):
    now=now or dt.datetime.now(dt.timezone.utc)
    if now.tzinfo is None: raise ValueError("UTC timestamp required")
    meta=pq.read_table(station_path,filters=[("country","=","TR")],columns=["id","name","latitude","longitude","country"]).to_pylist()
    by_id={x["id"]:x for x in meta if x["country"]=="TR" and x["id"] is not None and number(x["latitude"],35.5,42.5) is not None and number(x["longitude"],25.5,45) is not None}
    cols=["station","source","time",*FIELDS]
    observations=pq.read_table(observation_path,filters=[("source","=","dwd_poi")],columns=cols).to_pylist()
    rows={}
    for x in observations:
        m=by_id.get(x["station"])
        if not m or x["source"]!="dwd_poi" or not isinstance(x["time"],dt.datetime):continue
        stamp=x["time"]
        if stamp.tzinfo is None:stamp=stamp.replace(tzinfo=dt.timezone.utc)
        age=(now-stamp).total_seconds()
        if not 0<=age<=7200 or number(x["temp"],*FIELDS["temp"]) is None:continue
        name=str(m["name"] or x["station"])[:80]
        item={"station_id":str(x["station"]),"name":name,"lat":round(m["latitude"],4),"lon":round(m["longitude"],4),"observed_at":stamp.astimezone(dt.timezone.utc).isoformat().replace("+00:00","Z"),"source":"dwd_poi"}
        for k,v in FIELDS.items():item[k]=number(x[k],*v)
        previous=rows.get(item["station_id"])
        if previous is None or previous["observed_at"]<item["observed_at"]:rows[item["station_id"]]=item
    result={"schema":"hava360-tr-observation-v1","generated_at":now.astimezone(dt.timezone.utc).isoformat().replace("+00:00","Z"),"license":"CC BY 4.0","attribution":"Meteostat and its data providers; DWD POI. Filtered, latest-per-station, rounded values.","observations":sorted(rows.values(),key=lambda x:x["station_id"]),"disclaimer":"Raw observations, not independently quality controlled; not official safety alerts. Max observed age 2h."}
    if len(result["observations"])>150:raise ValueError("Unexpected observation count")
    return result
def main():
    import argparse
    p=argparse.ArgumentParser()
    p.add_argument("--stations",type=Path);p.add_argument("--observations",type=Path);p.add_argument("--output",required=True,type=Path)
    a=p.parse_args()
    with tempfile.TemporaryDirectory() as t:
        t=Path(t);s=a.stations or t/"stations.parquet";o=a.observations or t/"observations.parquet"
        if not a.stations:get("stations.parquet",s)
        if not a.observations:get("observations.parquet",o)
        data=convert(s,o)
        tmp=a.output.with_suffix(".tmp");tmp.write_text(json.dumps(data,ensure_ascii=False,separators=(",",":"),allow_nan=False)+"\n");tmp.replace(a.output)
        print(f"Türkiye DWD observations: {len(data['observations'])}")
if __name__=="__main__":main()
