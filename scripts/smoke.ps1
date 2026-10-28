$ErrorActionPreference = "Stop"
$key = if ($env:API_KEY) { $env:API_KEY } else { "dev_analytics_key" }
$ingest = if ($env:INGEST_URL) { $env:INGEST_URL } else {
  $p = if ($env:INGEST_PORT) { $env:INGEST_PORT } else { "28082" }
  "http://localhost:$p"
}
$query = if ($env:QUERY_URL) { $env:QUERY_URL } else {
  $p = if ($env:QUERY_PORT) { $env:QUERY_PORT } else { "28083" }
  "http://localhost:$p"
}
$headers = @{ Authorization = "Bearer $key"; "Content-Type" = "application/json" }

function Wait-Ready([string]$Url) {
  Write-Host "Waiting for $Url ..."
  for ($i = 0; $i -lt 60; $i++) {
    try {
      Invoke-RestMethod -Uri $Url -TimeoutSec 3 | Out-Null
      return
    } catch {
      Start-Sleep -Seconds 2
    }
  }
  throw "not ready: $Url"
}

Wait-Ready "$ingest/health/ready"
Wait-Ready "$query/health/ready"

$id = [guid]::NewGuid().ToString()
$body = @{
  event_id = $id
  event = "signup"
  user_id = "smoke-user"
  timestamp = (Get-Date).ToUniversalTime().ToString("o")
  properties = @{ source = "smoke" }
} | ConvertTo-Json -Depth 4

$accepted = Invoke-RestMethod -Method Post -Uri "$ingest/v1/events" -Headers $headers -Body $body
if ($accepted.accepted -ne 1) { throw "Event was not accepted: $($accepted | ConvertTo-Json -Compress)" }

Start-Sleep -Seconds 3
$funnel = Invoke-RestMethod -Uri "$query/v1/funnels?steps=signup,activation,payment" -Headers $headers
$signup = $funnel | Where-Object { $_.step -eq "signup" }
if (-not $signup) { throw "Funnel response missing signup step: $($funnel | ConvertTo-Json -Compress)" }

Write-Host "SMOKE_OK event_id=$id funnel_signup_users=$($signup.users)"
