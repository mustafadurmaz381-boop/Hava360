"""Strict data-only stage/push. Workflow invokes only on exact dedicated branch."""
import re,subprocess
BRANCH="hava360-noaa-review"
def git(*args):return subprocess.check_output(["git",*args])
def main():
 if git("branch","--show-current").decode().strip()!=BRANCH:raise SystemExit("wrong branch")
 raw=git("status","--porcelain=v1","-z","--untracked-files=all")
 paths=[]
 for item in filter(None,raw.split(b"\0")):
  if len(item)<4 or item[2:3]!=b" ":raise SystemExit("unexpected status")
  status=item[:2].decode();path=item[3:].decode("utf-8","strict")
  fixed=path in ("data/noaa-review/state.json","data/noaa-review/status.json","data/noaa-review/manifest.json")
  immutable=re.fullmatch(r"data/noaa-review/objects/[a-f0-9]{64}\.json",path) is not None
  if not (fixed or immutable) or status not in (" M","??") or immutable and status!="??":raise SystemExit("unexpected modified path or existing immutable object")
  paths.append(path)
 if not paths:print("unchanged");return
 subprocess.run(["git","add","--",*paths],check=True)
 staged=git("diff","--cached","--name-only","-z").decode().split("\0")
 if set(filter(None,staged))!=set(paths):raise SystemExit("unexpected staged path")
 subprocess.run(["git","-c","user.name=Hava360 NOAA Review","-c","user.email=actions@users.noreply.github.com","commit","-m","Hava360 NOAA data review checkpoint"],check=True)
 subprocess.run(["git","push","origin","HEAD:refs/heads/"+BRANCH],check=True)
if __name__=="__main__":main()
