"use client";
import {useEffect,useState} from "react";
import {Area,AreaChart,Bar,BarChart,CartesianGrid,ResponsiveContainer,Tooltip,XAxis,YAxis} from "recharts";

type Active={date:string;users:number};
type Funnel={step:string;users:number};
type Event={event_id:string;event:string;user_id:string;anonymous_id:string;timestamp:string;late:boolean;properties:Record<string,unknown>};
type Retention={cohort:string;week:number;users:number};

async function load<T>(path:string):Promise<T>{const r=await fetch(`/api/analytics/${path}`);if(!r.ok)throw new Error(await r.text());return r.json()}
export default function Dashboard(){
 const [active,setActive]=useState<Active[]>([]),[funnel,setFunnel]=useState<Funnel[]>([]),[events,setEvents]=useState<Event[]>([]),[retention,setRetention]=useState<Retention[]>([]),[filter,setFilter]=useState(""),[error,setError]=useState("");
 const refresh=()=>Promise.all([load<Active[]>("active-users").then(setActive),load<Funnel[]>("funnels?steps=signup,activation,payment").then(setFunnel),load<Event[]>(`explorer?limit=50&event=${encodeURIComponent(filter)}`).then(setEvents),load<Retention[]>("retention").then(setRetention)]).catch(e=>setError(String(e)));
 useEffect(()=>{refresh();const id=setInterval(refresh,15000);return()=>clearInterval(id)},[filter]);
 const latest=active.at(-1)?.users||0,total=funnel[0]?.users||0,paid=funnel.at(-1)?.users||0;
 return <main>
  <section className="hero"><div><p className="eyebrow">LIVE OVERVIEW</p><h1>Understand every product moment.</h1><p>Queryable events, behavioral funnels, and retention in one laptop-safe stack.</p></div><button onClick={refresh}>Refresh now</button></section>
  {error&&<div className="error">{error}</div>}
  <section className="stats"><article><small>DAILY ACTIVE</small><strong>{latest.toLocaleString()}</strong></article><article><small>30D SIGNUPS</small><strong>{total.toLocaleString()}</strong></article><article><small>FUNNEL CONVERSION</small><strong>{total?Math.round(paid/total*100):0}%</strong></article><article><small>EVENTS SHOWN</small><strong>{events.length}</strong></article></section>
  <section className="grid">
   <article className="panel wide"><h2>Active users</h2><ResponsiveContainer width="100%" height={260}><AreaChart data={active}><defs><linearGradient id="fill" x1="0" y1="0" x2="0" y2="1"><stop offset="0" stopColor="#67e8b2" stopOpacity=".7"/><stop offset="1" stopColor="#67e8b2" stopOpacity="0"/></linearGradient></defs><CartesianGrid stroke="#24332f"/><XAxis dataKey="date" stroke="#82978f"/><YAxis stroke="#82978f"/><Tooltip/><Area dataKey="users" stroke="#67e8b2" fill="url(#fill)"/></AreaChart></ResponsiveContainer></article>
   <article className="panel"><h2>Signup → payment</h2><ResponsiveContainer width="100%" height={260}><BarChart data={funnel} layout="vertical"><XAxis type="number" hide/><YAxis dataKey="step" type="category" stroke="#a5b8b1"/><Tooltip/><Bar dataKey="users" fill="#ffb86b" radius={6}/></BarChart></ResponsiveContainer></article>
  </section>
  <section className="panel"><div className="title"><h2>Event explorer</h2><input value={filter} onChange={e=>setFilter(e.target.value)} placeholder="Filter event name"/></div><div className="table"><table><thead><tr><th>Event</th><th>Identity</th><th>Time</th><th>Flags</th><th>Properties</th></tr></thead><tbody>{events.map(e=><tr key={e.event_id}><td><b>{e.event}</b><small>{e.event_id.slice(0,8)}</small></td><td>{e.user_id||e.anonymous_id}</td><td>{new Date(e.timestamp).toLocaleString()}</td><td>{e.late?<i>late</i>:"—"}</td><td><code>{JSON.stringify(e.properties).slice(0,80)}</code></td></tr>)}</tbody></table></div></section>
  <section className="panel"><h2>Retention cohorts</h2><div className="cohorts">{retention.map((r,i)=><span key={i} title={`${r.cohort} week ${r.week}: ${r.users}`}>{r.users}</span>)}</div></section>
 </main>
}
