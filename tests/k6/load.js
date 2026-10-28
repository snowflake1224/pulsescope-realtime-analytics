import http from "k6/http";
import {check,sleep} from "k6";
import exec from "k6/execution";
export const options={scenarios:{ingest:{executor:"constant-arrival-rate",rate:100,timeUnit:"1s",duration:"30s",preAllocatedVUs:20,maxVUs:60,exec:"ingest"},query:{executor:"constant-vus",vus:5,duration:"30s",exec:"query"}},thresholds:{http_req_failed:["rate<0.01"],"http_req_duration{kind:ingest}":["p(95)<300"],"http_req_duration{kind:query}":["p(95)<800"]}};
const ingestURL=__ENV.INGEST_URL||"http://host.docker.internal:28082",queryURL=__ENV.QUERY_URL||"http://host.docker.internal:28083",headers={headers:{Authorization:`Bearer ${__ENV.API_KEY||"dev_analytics_key"}`,"Content-Type":"application/json"}};
export function ingest(){const id=`k6-${exec.scenario.iterationInTest}`;const body=JSON.stringify({event_id:id,event:"load_test",user_id:`load-${exec.vu.idInTest%1000}`,timestamp:new Date().toISOString(),properties:{iteration:exec.scenario.iterationInTest}});const r=http.post(`${ingestURL}/v1/events`,body,{...headers,tags:{kind:"ingest"}});check(r,{"ingest accepted":x=>x.status===202})}
export function query(){const r=http.get(`${queryURL}/v1/active-users`,{headers:headers.headers,tags:{kind:"query"}});check(r,{"query ok":x=>x.status===200});sleep(.2)}
