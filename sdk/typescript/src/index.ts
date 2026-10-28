import {randomUUID} from "node:crypto";
export type AnalyticsEvent={event:string;event_id?:string;user_id?:string;anonymous_id?:string;timestamp?:string;properties?:Record<string,unknown>;context?:Record<string,unknown>;schema_version?:number};
export type ClientOptions={endpoint:string;apiKey:string;flushAt?:number;flushIntervalMs?:number;maxRetries?:number;timeoutMs?:number;fetch?:typeof globalThis.fetch};

class PermanentIngestError extends Error {}

export class AnalyticsClient{
 private queue:AnalyticsEvent[]=[];private timer?:ReturnType<typeof setInterval>;private flushing?:Promise<void>;private readonly fetcher:typeof fetch;private closed=false;
 constructor(private options:ClientOptions){
  if(!options.endpoint||!options.apiKey)throw new Error("endpoint and apiKey are required");
  this.fetcher=options.fetch??globalThis.fetch;if(!this.fetcher)throw new Error("fetch implementation required");
  this.options.flushAt??=20;this.options.flushIntervalMs??=1000;this.options.maxRetries??=3;this.options.timeoutMs??=10_000;
  if(!Number.isInteger(this.options.flushAt)||this.options.flushAt<1||this.options.flushAt>500)throw new Error("flushAt must be between 1 and 500");
  if(!Number.isInteger(this.options.maxRetries)||this.options.maxRetries<0)throw new Error("maxRetries must be non-negative");
  if(!Number.isFinite(this.options.flushIntervalMs)||this.options.flushIntervalMs<1||!Number.isFinite(this.options.timeoutMs)||this.options.timeoutMs<1)throw new Error("flushIntervalMs and timeoutMs must be positive");
  this.timer=setInterval(()=>{void this.flush().catch(()=>{})},this.options.flushIntervalMs);this.timer.unref?.();
 }
 track(event:AnalyticsEvent){if(this.closed)throw new Error("client is closed");if(!event.event||event.event.length>128||(!event.user_id&&!event.anonymous_id))throw new Error("event and an identity are required");this.queue.push({...event,event_id:event.event_id??randomUUID(),timestamp:event.timestamp??new Date().toISOString(),schema_version:event.schema_version??1});if(this.queue.length>=this.options.flushAt!)void this.flush().catch(()=>{})}
 identify(userId:string,anonymousId:string,properties:Record<string,unknown>={}){this.track({event:"identify",user_id:userId,anonymous_id:anonymousId,properties})}
 async flush(){
  if(this.flushing)return this.flushing;
  this.flushing=(async()=>{while(this.queue.length){const batch=this.queue.splice(0,500);try{await this.send(batch)}catch(e){this.queue.unshift(...batch);throw e}}})().finally(()=>{this.flushing=undefined});
  return this.flushing
 }
 async close(){if(this.timer){clearInterval(this.timer);this.timer=undefined}this.closed=true;await this.flush()}
 private async send(batch:AnalyticsEvent[]){
  for(let n=0;;n++){
   let retryAfterMs=0;
   try{
    const r=await this.fetcher(`${this.options.endpoint.replace(/\/$/,"")}/v1/batch`,{method:"POST",headers:{"content-type":"application/json",authorization:`Bearer ${this.options.apiKey}`},body:JSON.stringify({batch}),signal:AbortSignal.timeout(this.options.timeoutMs!)});
    if(r.ok)return;
    if(r.status<500&&![408,425,429].includes(r.status))throw new PermanentIngestError(`ingest rejected: ${r.status} ${await r.text()}`);
    retryAfterMs=parseRetryAfter(r.headers.get("retry-after"));
    if(n>=this.options.maxRetries!)throw new Error(`ingest unavailable: ${r.status}`);
   }catch(e){
    if(e instanceof PermanentIngestError||n>=this.options.maxRetries!)throw e;
   }
   await new Promise(r=>setTimeout(r,Math.max(retryAfterMs,Math.min(5000,100*2**n+Math.random()*100))));
  }
 }
}

function parseRetryAfter(value:string|null){
 if(!value)return 0;
 const seconds=Number(value);if(Number.isFinite(seconds)&&seconds>=0)return Math.min(30_000,seconds*1000);
 const date=Date.parse(value);return Number.isNaN(date)?0:Math.min(30_000,Math.max(0,date-Date.now()));
}
