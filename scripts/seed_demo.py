#!/usr/bin/env python3
"""Generate deterministic funnel/retention data through the public ingest API."""
import argparse, json, random, time, urllib.request, uuid
from datetime import datetime, timedelta, timezone

def post(url, key, batch):
    req=urllib.request.Request(url.rstrip("/")+"/v1/batch",json.dumps({"batch":batch}).encode(),{"Content-Type":"application/json","Authorization":"Bearer "+key},method="POST")
    with urllib.request.urlopen(req,timeout=15) as r: return json.load(r)

def main():
    p=argparse.ArgumentParser();p.add_argument("--url",default="http://localhost:28082");p.add_argument("--key",default="dev_analytics_key");p.add_argument("--users",type=int,default=250);a=p.parse_args()
    random.seed(42);now=datetime.now(timezone.utc);events=[]
    for i in range(a.users):
        user=f"demo-user-{i:04d}";anon=f"anon-{i:04d}";signup=now-timedelta(days=random.randint(0,55),hours=random.randint(0,23))
        steps=[("signup",signup,{"plan":random.choice(["free","pro"]),"source":random.choice(["organic","campaign","referral"])})]
        if random.random()<.72: steps.append(("activation",signup+timedelta(hours=random.randint(1,48)),{"feature":"workspace"}))
        if len(steps)>1 and random.random()<.42: steps.append(("payment",steps[-1][1]+timedelta(hours=random.randint(1,72)),{"amount":random.choice([1900,4900]),"currency":"USD"}))
        for name,at,props in steps: events.append({"event_id":str(uuid.uuid5(uuid.NAMESPACE_URL,f"sd3:{user}:{name}")),"event":name,"user_id":user,"anonymous_id":anon,"timestamp":at.isoformat(),"properties":props})
        for d in range(0,(now-signup).days+1,random.randint(3,8)): events.append({"event_id":str(uuid.uuid5(uuid.NAMESPACE_URL,f"sd3:{user}:session:{d}")),"event":"session_started","user_id":user,"timestamp":(signup+timedelta(days=d)).isoformat(),"properties":{"platform":random.choice(["web","ios","android"])}})
    random.shuffle(events);accepted=duplicates=0
    for i in range(0,len(events),250):
        result=post(a.url,a.key,events[i:i+250]);accepted+=result["accepted"];duplicates+=result["duplicates"];print(f"\r{i+len(events[i:i+250])}/{len(events)}",end="",flush=True);time.sleep(.03)
    print(f"\naccepted={accepted} duplicates={duplicates}")
if __name__=="__main__":main()
