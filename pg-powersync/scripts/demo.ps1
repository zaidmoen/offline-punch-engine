# Walks the whole flow over HTTP from Windows PowerShell 5.1+ (no extra tools):
#   enroll -> offline batch upload -> lost response + retry -> two-tablet conflict -> PowerSync download
#   -> outbox (SNS) messages -> manager resolution.
# Needs the stack: .\scripts\up.ps1
$ErrorActionPreference = "Stop"
$API = "http://127.0.0.1:18081"; $PS = "http://127.0.0.1:18091"
$admin = @{ "X-Admin-Key" = "local-admin-key-not-a-secret" }
function New-Tablet([string]$tenant, [string]$location) {
    $code = (Invoke-RestMethod -Method Post "$API/v1/admin/enrollment-codes" -Headers $admin -ContentType "application/json" `
        -Body (@{ tenant_id = $tenant; location_id = $location } | ConvertTo-Json)).enrollment_code
    Invoke-RestMethod -Method Post "$API/v1/auth/enroll" -ContentType "application/json" `
        -Body (@{ enrollment_code = $code; device_label = "demo" } | ConvertTo-Json)
}
function New-Op([int]$seq, [string]$employee, [string]$type, [datetime]$at) {
    @{ op_id = [guid]::NewGuid().ToString(); seq = $seq
       payload = @{ punch_id = [guid]::NewGuid().ToString(); employee_id = $employee; punch_type = $type
                    device_time = $at.ToUniversalTime().ToString("o") } }
}
function Send-Upload($tablet, $ops, [string]$fault) {
    $h = @{ Authorization = "Bearer $($tablet.access_token)" }
    if ($fault) { $h["X-Debug-Fault"] = $fault }
    Invoke-RestMethod -Method Post "$API/v1/clock/upload" -Headers $h -ContentType "application/json" `
        -Body (@{ ops = @($ops) } | ConvertTo-Json -Depth 6)
}
function Get-PowerSyncRows([string]$token) {
    # One PowerSync sync session (the same HTTP stream the SDK uses), read until the first checkpoint completes.
    Add-Type -AssemblyName System.Net.Http
    $client = New-Object System.Net.Http.HttpClient
    $req = New-Object System.Net.Http.HttpRequestMessage([System.Net.Http.HttpMethod]::Post, "$PS/sync/stream")
    $req.Headers.TryAddWithoutValidation("Authorization", "Token $token") | Out-Null
    $req.Content = New-Object System.Net.Http.StringContent('{"buckets":[],"raw_data":true}', [Text.Encoding]::UTF8, "application/json")
    $resp = $client.SendAsync($req, [System.Net.Http.HttpCompletionOption]::ResponseHeadersRead).Result
    $reader = New-Object System.IO.StreamReader($resp.Content.ReadAsStreamAsync().Result)
    $rows = [ordered]@{}   # the bucket is an operation log: apply in order, last PUT per row wins (as the SDK does)
    while (($line = $reader.ReadLine()) -ne $null) {
        if (-not $line) { continue }
        $msg = $line | ConvertFrom-Json
        if ($msg.data) { foreach ($d in $msg.data.data) {
            $key = "$($d.object_type)/$($d.object_id)"
            if ($d.op -eq "PUT") { $rows[$key] = [pscustomobject]@{ table = $d.object_type; row = ($d.data | ConvertFrom-Json) } }
            elseif ($d.op -eq "REMOVE") { $rows.Remove($key) } } }
        if ($msg.checkpoint_complete) { break }
    }
    $client.Dispose(); return @($rows.Values)
}

$emp = "demo" + ([guid]::NewGuid().ToString("N").Substring(0, 6))
Invoke-RestMethod -Method Post "$API/v1/internal/offline-clock-sync" -Headers $admin -ContentType "application/json" -Body (@{
    message_id = "demo-$emp"; body = @{ code = "EMPLOYEE-UPSERT"; data = @{ user_id = "u$emp"; employee_id = $emp; entries = @(@{ brand_id = "loc-a1" }) } } } | ConvertTo-Json -Depth 6) | Out-Null
"0. inbound adapter (Offline Clock Sync stand-in) added employee $emp to loc-a1"

$a = New-Tablet "tenant-a" "loc-a1"; $b = New-Tablet "tenant-a" "loc-a1"
"1. two tablets enrolled at tenant-a/loc-a1 (access JWT + rotating refresh token each)"

$now = Get-Date
$batch = @((New-Op 1 $emp "CLOCK_IN" $now.AddMinutes(-30)), (New-Op 2 "e200" "CLOCK_IN" $now.AddMinutes(-30)))
"2. tablet A uploads its offline queue: own employee + a tenant-b employee id"
(Send-Upload $a $batch).results | Select-Object op_id, status, code, outcome | Format-Table -AutoSize

"3. same batch again, server commits but the response is 'lost' (X-Debug-Fault: after-commit) ..."
try { Send-Upload $a $batch "after-commit" | Out-Null } catch { "   client saw: $($_.Exception.Message)" }
"   ... the SDK retries the identical batch:"
(Send-Upload $a $batch).results | Select-Object op_id, status, code | Format-Table -AutoSize

"4. both tablets clock the employee OUT 20 s apart (tablet B's arrives first) -> auto-resolved conflict"
(Send-Upload $b @(New-Op 1 $emp "CLOCK_OUT" $now.AddSeconds(20))).results | Select-Object status, outcome, flags | Format-Table -AutoSize
(Send-Upload $a @(New-Op 3 $emp "CLOCK_OUT" $now)).results | Select-Object status, outcome, flags, conflict_id | Format-Table -AutoSize

"5. tablet B downloads from PowerSync (PostgreSQL -> logical replication -> PowerSync -> device)"
Start-Sleep -Seconds 2
$rows = Get-PowerSyncRows $b.access_token
$rows | Group-Object table | Select-Object Name, Count | Format-Table -AutoSize
$rows | Where-Object { $_.table -eq "actual_clocks" -and $_.row.employee_id -eq $emp } | ForEach-Object { $_.row } |
    Select-Object status, clock_in, clock_out, version | Format-Table -AutoSize
$rows | Where-Object { $_.table -eq "clock_conflicts" -and $_.row.employee_id -eq $emp } | ForEach-Object { $_.row } |
    Select-Object attribute, resolution, reason | Format-Table -AutoSize
$tenants = ($rows | ForEach-Object { if ($_.row.tenant_id) { $_.row.tenant_id } } | Sort-Object -Unique) -join ","
"   tenants present on tablet B: $tenants"

"6. outbox -> existing SNS topics (relayed in-process; local stack logs instead of publishing)"
Start-Sleep -Seconds 2
(Invoke-RestMethod "$API/v1/admin/outbox?limit=200" -Headers $admin).messages |
    Where-Object { $_.payload.data.employee_id -eq $emp } | Select-Object message_code, topic, dedup_key, published_at | Format-Table -AutoSize

"7. clock-out with no clock-in -> NEEDS_USER_ACTION -> manager resolves on the server"
$orphan = "demo" + ([guid]::NewGuid().ToString("N").Substring(0, 6))
Invoke-RestMethod -Method Post "$API/v1/internal/offline-clock-sync" -Headers $admin -ContentType "application/json" -Body (@{
    message_id = "demo-$orphan"; body = @{ code = "EMPLOYEE-UPSERT"; data = @{ user_id = "u$orphan"; employee_id = $orphan; entries = @(@{ brand_id = "loc-a1" }) } } } | ConvertTo-Json -Depth 6) | Out-Null
$r = (Send-Upload $a @(New-Op 4 $orphan "CLOCK_OUT" $now)).results[0]
"   outcome=$($r.outcome) conflict=$($r.conflict_id)"
Invoke-RestMethod -Method Post "$API/v1/admin/tenants/tenant-a/conflicts/$($r.conflict_id)/resolve" -Headers $admin -ContentType "application/json" `
    -Body (@{ value = $now.AddHours(-8).ToUniversalTime().ToString("o") } | ConvertTo-Json) | Format-List
Start-Sleep -Seconds 2
Get-PowerSyncRows $a.access_token | Where-Object { $_.table -eq "actual_clocks" -and $_.row.employee_id -eq $orphan } |
    ForEach-Object { $_.row } | Select-Object status, clock_in, clock_in_source, clock_out, version | Format-Table -AutoSize
