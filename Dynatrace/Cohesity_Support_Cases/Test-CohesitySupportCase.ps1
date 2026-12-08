# Windows PowerShell 5.1 / PowerShell 7; GET only.
[CmdletBinding()]
param([string]$ShortDescription, [string]$CaseNumberField = 'caseNumber', [ValidateRange(1,1000)][int]$MaxPages = 100)
$ErrorActionPreference = 'Stop'
if (-not $ShortDescription) { $ShortDescription = Read-Host 'Paste SNOW short description' }
$pattern = '(?i)\b(?:support\s+case|case|sr)\s*(?:number|no\.?|id)?\s*[:#-]?\s*(\d{6,10})\b'
$numbers = @([regex]::Matches($ShortDescription,$pattern) | ForEach-Object { $_.Groups[1].Value } | Select-Object -Unique)
if (!$numbers.Count) { throw 'No case number extracted. Check the description format.' }
Write-Host "Extracted: $($numbers -join ', ')"
$secret = Read-Host 'Helios API key' -AsSecureString
$ptr = [Runtime.InteropServices.Marshal]::SecureStringToBSTR($secret)
$headers = @{}
$out = Join-Path $env:LOCALAPPDATA ('CohesityCaseTest\' + [guid]::NewGuid().ToString())
$null = New-Item -ItemType Directory -Path $out -Force
$base = 'https://helios.cohesity.com/irisservices/api/v1/public/mcm/supportCases'
$found = @{}
$complete = $false
try {
    $headers = @{apiKey = [Runtime.InteropServices.Marshal]::PtrToStringBSTR($ptr); Accept = 'application/json'}
    for ($i = 0; $i -lt $MaxPages; $i++) {
        $uri = "${base}?from=$($i * 100)&maxCount=100"
        $r = Invoke-WebRequest -Uri $uri -Method Get -Headers $headers -UseBasicParsing -TimeoutSec 60 -MaximumRedirection 0
        $r.Content | Set-Content -LiteralPath (Join-Path $out "page-$i.json") -Encoding UTF8
        $data = ConvertFrom-Json -InputObject $r.Content
        if ($r.Content.TrimStart().StartsWith('[')) { $page = @($data | Where-Object { $null -ne $_ }) }
        else {
            $field = @('supportCases','cases','items','data') | Where-Object { $data.PSObject.Properties.Name -contains $_ -and $data.$_ -is [array] } | Select-Object -First 1
            if (-not $field) { throw "Unknown response schema. Inspect JSON in $out" }
            $page = @($data.$field)
        }
        if ($page.Count -gt 0 -and $page[0].PSObject.Properties.Name -notcontains $CaseNumberField) { throw "Case field '$CaseNumberField' missing. Available fields: $($page[0].PSObject.Properties.Name -join ', '). Inspect $out and rerun with -CaseNumberField." }
        foreach ($case in $page) {
            $id = [string]$case.$CaseNumberField
            if ($numbers -ccontains $id) { $found[$id] = $case }
        }
        if ($found.Count -eq $numbers.Count -or $page.Count -lt 100) { $complete = $true; break }
    }
    $result = @($numbers | ForEach-Object { [pscustomobject]@{CaseNumber = $_; Matched = $found.ContainsKey($_); CaseDetails = $found[$_]} })
    ConvertTo-Json -InputObject $result -Depth 100 | Set-Content -LiteralPath (Join-Path $out 'matches.json') -Encoding UTF8
    $result | Select-Object CaseNumber, Matched | Format-Table -AutoSize
    if (!$complete) { Write-Warning 'Page limit reached; unmatched cases are inconclusive.' }
} finally {
    [Runtime.InteropServices.Marshal]::ZeroFreeBSTR($ptr)
    $headers.Clear()
    $secret.Dispose()
    Write-Host "Local output: $out (may contain sensitive case details; do not commit)"
}
