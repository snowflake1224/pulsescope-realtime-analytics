import { NextRequest } from "next/server";

const queryKeys:Record<string,Set<string>>={
  catalog:new Set(),
  explorer:new Set(["event","user_id","limit"]),
  "active-users":new Set(),
  funnels:new Set(["steps"]),
  retention:new Set(),
};

export async function GET(req: NextRequest, {params}:{params:Promise<{path:string[]}>}) {
  const {path} = await params;
  if(path.length!==1 || !Object.hasOwn(queryKeys,path[0])) {
    return Response.json({error:"not found"},{status:404});
  }
  const apiKey=process.env.API_KEY;
  if(!apiKey) return Response.json({error:"proxy is not configured"},{status:503});
  const base=new URL(process.env.QUERY_URL || "http://localhost:18083");
  if(!["http:","https:"].includes(base.protocol)) {
    return Response.json({error:"proxy is not configured"},{status:503});
  }
  const target=new URL(`/v1/${path[0]}`,base);
  for(const [key,value] of req.nextUrl.searchParams) {
    if(!queryKeys[path[0]].has(key)) return Response.json({error:`unsupported query parameter: ${key}`},{status:400});
    target.searchParams.append(key,value);
  }
  try {
    const response=await fetch(target,{headers:{Authorization:`Bearer ${apiKey}`,Accept:"application/json"},cache:"no-store",signal:AbortSignal.timeout(10_000)});
    return new Response(response.body,{status:response.status,headers:{"content-type":"application/json","cache-control":"no-store","x-content-type-options":"nosniff"}});
  } catch {
    return Response.json({error:"analytics service unavailable"},{status:502});
  }
}
