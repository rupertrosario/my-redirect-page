# =====================================================================
# Cohesity Support Case Details - Helios
# READ-ONLY / GET-only
#
# Input: SNOW short description containing a support case number
# Output: Case matching summary and raw JSON (local only)
# =====================================================================

[CmdletBinding()]
param (
    [Parameter()][string]$ShortDescription,
    [Parameter()][string]$CaseNumberField = "id",
    [Parameter()][ValidateRange(1,1000)][int]$MaxPages = 100
)

$ErrorActionPreference = "Stop"

# -------------------------------------------------------------
# 1) Extract support case numbers
# -------------------------------------------------------------
if (-not $ShortDescription) {
    $ShortDescription = Read-Host "Enter SNOW short description"
}

$pattern = '(?i)\b(?:support\s+case|case|sr)\s*(?:number|no\.?|id)?\s*[:#-]?\s*(\d{6,10})\b'
$caseNumbers = @(
    [regex]::Matches($ShortDescription, $pattern) |
        ForEach-Object { $_.Groups[1].Value } |
        Sort-Object -Unique
)

if ($caseNumbers.Count -eq 0) {
    throw "No support case number found. Check the short description format."
}

# -------------------------------------------------------------
# 2) Existing AES/master-password API-key flow
# -------------------------------------------------------------
$Helper  = "X:\PowerShell\Cohesity_API_Scripts\Common\ApiKeyAesHelper.ps1"
$KeyFile = "X:\PowerShell\Cohesity_API_Scripts\Common\Secure\cohesity_apikey.enc"

if (-not (Test-Path -LiteralPath $Helper)) {
    throw "AES helper not found: $Helper"
}

if (-not (Test-Path -LiteralPath $KeyFile)) {
    throw "Encrypted Cohesity API key not found: $KeyFile"
}

. $Helper
$apiKey = Get-CohesityApiKeyFromAes -EncryptedFile $KeyFile

if ([string]::IsNullOrWhiteSpace([string]$apiKey)) {
    throw "Empty Cohesity API key returned by AES helper."
}

$baseUrl = "https://helios.cohesity.com"
$commonHeaders = @{
    apiKey = $apiKey
    accept = "application/json"
}

# -------------------------------------------------------------
# 3) GET-only wrapper (retain raw response for validation)
# -------------------------------------------------------------
function Invoke-HeliosGetJson {
    param(
        [Parameter(Mandatory)][string]$Uri,
        [Parameter(Mandatory)][hashtable]$Headers,
        [Parameter(Mandatory)][string]$OutputFile
    )

    $params = @{
        Uri = $Uri
        Headers = $Headers
        Method = "Get"
        TimeoutSec = 60
        MaximumRedirection = 0
    }

    if ($PSVersionTable.PSVersion.Major -lt 6) {
        $params.UseBasicParsing = $true
    }

    $response = Invoke-WebRequest @params
    $response.Content | Set-Content -LiteralPath $OutputFile -Encoding UTF8
    return (ConvertFrom-Json -InputObject $response.Content)
}

# -------------------------------------------------------------
# 4) Retrieve support cases and correlate
# -------------------------------------------------------------
$outputDir = Join-Path "X:\PowerShell\Data\Cohesity\SupportCases" ([guid]::NewGuid().ToString())
$null = New-Item -ItemType Directory -Path $outputDir -Force

$matchedCases = @{}
$pageSize = 100
$complete = $false

try {
    for ($i = 0; $i -lt $MaxPages; $i++) {
        $from = $i * $pageSize
        $uri = "$baseUrl/irisservices/api/v1/public/mcm/supportCases?from=$from&maxCount=$pageSize"
        $outputFile = Join-Path $outputDir "page-$i.json"
        $json = Invoke-HeliosGetJson -Uri $uri -Headers $commonHeaders -OutputFile $outputFile

        if ((Get-Content -LiteralPath $outputFile -Raw).TrimStart().StartsWith("[")) {
            $cases = @($json | Where-Object { $null -ne $_ })
        }
        else {
            $field = @("supportCases", "cases", "items", "data") |
                Where-Object { $json.PSObject.Properties[$_] -and $json.$_ -is [array] } |
                Select-Object -First 1

            if (-not $field) {
                throw "Unexpected support case response. Inspect $outputFile"
            }

            $cases = @($json.$field)
        }

        foreach ($case in $cases) {
            if ($case.status -eq "kClosed") {
                continue
            }
            if (-not $case.PSObject.Properties[$CaseNumberField]) {
                throw "Case number field '$CaseNumberField' not found. Inspect $outputFile and rerun with -CaseNumberField."
            }

            $caseNumber = [string]$case.$CaseNumberField
            if ($caseNumber -cin $caseNumbers) {
                $matchedCases[$caseNumber] = $case
            }
        }

        if ($matchedCases.Count -eq $caseNumbers.Count -or $cases.Count -lt $pageSize) {
            $complete = $true
            break
        }
    }

    # ---------------------------------------------------------
    # 5) Summary and local JSON
    # ---------------------------------------------------------
    $records = @(
        foreach ($caseNumber in $caseNumbers) {
            if (-not $matchedCases.ContainsKey($caseNumber)) {
                continue
            }
            [pscustomobject]@{
                CaseNumber  = $caseNumber
                Matched     = $matchedCases.ContainsKey($caseNumber)
                Status      = $matchedCases[$caseNumber].status
                Priority    = $matchedCases[$caseNumber].priority
                Subject     = $matchedCases[$caseNumber].subject
                IsEscalated = $matchedCases[$caseNumber].isEscalated
                CaseDetails = $matchedCases[$caseNumber]
            }
        }
    )

    ConvertTo-Json -InputObject $records -Depth 100 |
        Set-Content -LiteralPath (Join-Path $outputDir "matches.json") -Encoding UTF8

    Write-Host ""
    Write-Host "================ SUPPORT CASE SUMMARY ================" -ForegroundColor Cyan
    $records | Select-Object CaseNumber, Status, Priority, IsEscalated, Subject | Format-Table -AutoSize -Wrap
    if ($records.Count -eq 0) {
        Write-Host "No matching non-closed support cases found." -ForegroundColor Yellow
    }

    if (-not $complete) {
        Write-Warning "Page limit reached. Unmatched cases are inconclusive."
    }
}
finally {
    $commonHeaders.Clear()
    $apiKey = $null
    Write-Host "JSON output: $outputDir (local only; do not commit)" -ForegroundColor Yellow
}
