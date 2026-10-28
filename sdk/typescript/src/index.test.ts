import test from "node:test";
import assert from "node:assert/strict";
import {AnalyticsClient} from "./index.js";

test("batches events and supplies envelope defaults",async()=>{
 let payload:any;
 const fakeFetch=async(_url:string|URL|Request,init?:RequestInit)=>{payload=JSON.parse(String(init?.body));return new Response("{}",{status:202})};
 const client=new AnalyticsClient({endpoint:"http://ingest",apiKey:"secret",flushAt:2,flushIntervalMs:60_000,fetch:fakeFetch as typeof fetch});
 client.track({event:"signup",user_id:"u1"});
 client.track({event:"activation",user_id:"u1"});
 await client.flush();
 assert.equal(payload.batch.length,2);
 assert.match(payload.batch[0].event_id,/^[0-9a-f-]{36}$/);
 assert.equal(payload.batch[0].schema_version,1);
 await client.close();
});

test("rejects events without identity",()=>{
 const client=new AnalyticsClient({endpoint:"http://ingest",apiKey:"secret",fetch:async()=>new Response()});
 assert.throws(()=>client.track({event:"signup"}),/identity/);
 return client.close();
});

test("does not retry permanent client errors",async()=>{
 let attempts=0;
 const client=new AnalyticsClient({
  endpoint:"http://ingest",
  apiKey:"secret",
  flushIntervalMs:60_000,
  fetch:async()=>{attempts++;return new Response("invalid event",{status:422})}
 });
 client.track({event:"signup",user_id:"u1"});
 await assert.rejects(client.flush(),/ingest rejected: 422/);
 assert.equal(attempts,1);
 // The failed event is intentionally retained for an operator-controlled retry.
 await assert.rejects(client.close(),/ingest rejected: 422/);
});

test("close drains every server-sized batch",async()=>{
 const sizes:number[]=[];
 const client=new AnalyticsClient({
  endpoint:"http://ingest",
  apiKey:"secret",
  flushAt:500,
  flushIntervalMs:60_000,
  fetch:async(_url,init)=>{sizes.push(JSON.parse(String(init?.body)).batch.length);return new Response("{}",{status:202})}
 });
 for(let i=0;i<1100;i++)client.track({event:"view",user_id:`u${i}`});
 await client.close();
 assert.deepEqual(sizes,[500,500,100]);
 assert.throws(()=>client.track({event:"view",user_id:"late"}),/closed/);
});
