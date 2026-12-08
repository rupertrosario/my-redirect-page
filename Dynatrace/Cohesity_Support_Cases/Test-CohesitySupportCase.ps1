# =====================================================================
# Cohesity Support Case Details - Helios
# READ-ONLY / GET-only
#
# Output: All non-closed support cases in console table format
# =====================================================================

[CmdletBinding()]
param (
    [Parameter()][ValidateRange(1,1000)][int]$MaxPages = 100
)

$ErrorActionPreference = "Stop"

# -------------------------------------------------------------
# 1) Existing AES/master-password API-key flow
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
# 2) GET-only wrapper
# -------------------------------------------------------------
function Invoke-HeliosGetJson {
    param(
        [Parameter(Mandatory)][string]$Uri,
        [Parameter(Mandatory)][hashtable]$Headers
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
    return (ConvertFrom-Json -InputObject $response.Content)
}

# -------------------------------------------------------------
# 3) Retrieve support cases
# -------------------------------------------------------------
$openCases = @{}
$pageSize = 100
$complete = $false

try {
    for ($i = 0; $i -lt $MaxPages; $i++) {
        $from = $i * $pageSize
        $uri = "$baseUrl/irisservices/api/v1/public/mcm/supportCases?from=$from&maxCount=$pageSize"
        $json = Invoke-HeliosGetJson -Uri $uri -Headers $commonHeaders

        if (-not $json -or -not $json.PSObject.Properties["cases"] -or $json.cases -isnot [array]) {
            throw "Unexpected support case response."
        }

        $cases = @($json.cases)

        foreach ($case in $cases) {
            if ($case.status -eq "kClosed") {
                continue
            }
            if ([string]::IsNullOrWhiteSpace([string]$case.id)) {
                throw "Case id missing in API response."
            }
            $openCases[[string]$case.id] = $case
        }

        if ($cases.Count -lt $pageSize) {
            $complete = $true
            break
        }
    }

    # ---------------------------------------------------------
    # 4) Summary
    # ---------------------------------------------------------
    $records = @(
        foreach ($case in ($openCases.Values | Sort-Object priority, id)) {
            [pscustomobject]@{
                CaseNumber  = [string]$case.id
                Status      = $case.status
                Priority    = $case.priority
                Subject     = $case.subject
                IsEscalated = $case.isEscalated
            }
        }
    )

    Write-Host ""
    Write-Host "================ SUPPORT CASE SUMMARY ================" -ForegroundColor Cyan
    $records | Select-Object CaseNumber, Status, Priority, IsEscalated, Subject | Format-Table -AutoSize -Wrap
    if ($records.Count -eq 0) {
        Write-Host "No non-closed support cases found." -ForegroundColor Yellow
    }

    if (-not $complete) {
        Write-Warning "Page limit reached. Case inventory may be incomplete."
    }
}
finally {
    $commonHeaders.Clear()
    $apiKey = $null
}
