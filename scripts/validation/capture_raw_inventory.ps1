# ============================================================================
# BANKFLOW
# RAW STORAGE INVENTORY CAPTURE
# ============================================================================
#
# Purpose:
# Capture ADLS Gen2 Raw file metadata before and after ADF replay.
#
# Execution:
# .\scripts\validation\capture_raw_inventory.ps1 -Phase BEFORE
# .\scripts\validation\capture_raw_inventory.ps1 -Phase AFTER
#
# Azure operation:
# Read-only storage metadata inspection.
#
# ============================================================================

param(
    [Parameter(Mandatory = $true)]
    [ValidateSet("BEFORE", "AFTER")]
    [string]$Phase
)

$ErrorActionPreference = "Stop"

$Phase = $Phase.ToUpperInvariant()

# ---------------------------------------------------------------------------
# 1. PROJECT CONFIGURATION
# ---------------------------------------------------------------------------

$StorageAccount = "dkdatahub2027"
$Container = "bankflow"
$RawDirectory = "raw"

$DeliveryId = "INCREMENTAL_001"
$IngestionDate = "2026-12-30"

$SqlRunId = "3129b78f-ba79-4e19-a17b-1e51f710b9e0"

$CaptureUTC = (Get-Date).ToUniversalTime().ToString("o")

$ProjectRoot = (
    Resolve-Path (
        Join-Path $PSScriptRoot "..\.."
    )
).Path

$EvidenceDirectory = Join-Path `
    $ProjectRoot `
    "docs\evidence\day_10"

# ---------------------------------------------------------------------------
# 2. OUTPUT FILE CONFIGURATION
# ---------------------------------------------------------------------------

if ($Phase -eq "BEFORE") {

    $OutputFile = Join-Path `
        $EvidenceDirectory `
        "10_07_02_raw_inventory_before_replay.csv"

}
else {

    $OutputFile = Join-Path `
        $EvidenceDirectory `
        "10_07_06_raw_inventory_after_replay.csv"
}

New-Item `
    -ItemType Directory `
    -Path $EvidenceDirectory `
    -Force | Out-Null

# Protect previously captured evidence.

if (Test-Path -LiteralPath $OutputFile) {

    throw "Inventory already exists. Preserve the previous capture: $OutputFile"
}

# ---------------------------------------------------------------------------
# 3. DISPLAY EXECUTION CONTEXT
# ---------------------------------------------------------------------------

Write-Host ("=" * 80) -ForegroundColor Cyan
Write-Host "BANKFLOW RAW STORAGE INVENTORY" -ForegroundColor Cyan
Write-Host ("=" * 80) -ForegroundColor Cyan

Write-Host "Phase           : $Phase"
Write-Host "Delivery ID     : $DeliveryId"
Write-Host "Capture UTC     : $CaptureUTC"
Write-Host "Storage account : $StorageAccount"
Write-Host "Container       : $Container"
Write-Host "Raw directory   : $RawDirectory"
Write-Host "Ingestion date  : $IngestionDate"

# ---------------------------------------------------------------------------
# 4. VERIFY AZURE CLI
# ---------------------------------------------------------------------------

if (-not (Get-Command az -ErrorAction SilentlyContinue)) {

    throw "Azure CLI is unavailable."
}

$Subscription = az account show `
    --query name `
    --output tsv `
    --only-show-errors

if ($LASTEXITCODE -ne 0) {

    throw "Azure CLI authentication failed. Run az login."
}

Write-Host "Subscription    : $Subscription"

# ---------------------------------------------------------------------------
# 5. CAPTURE RAW STORAGE FILE METADATA
# ---------------------------------------------------------------------------

Write-Host ("-" * 80)
Write-Host "Retrieving Raw storage metadata..."

$RawJson = az storage fs file list `
    --account-name $StorageAccount `
    --file-system $Container `
    --path $RawDirectory `
    --recursive true `
    --exclude-dir `
    --auth-mode login `
    --num-results 5000 `
    --output json `
    --only-show-errors

if ($LASTEXITCODE -ne 0) {

    throw "Unable to list ADLS Raw files. Check storage access."
}

# Keep the JSON array inside an object so PowerShell versions that
# enumerate arrays differently still produce one record per file.
$JsonText = ($RawJson -join "`n").Trim()
if (-not $JsonText.StartsWith('[')) {
    throw "Expected an Azure CLI JSON array. Check the storage listing."
}

$Listing = ConvertFrom-Json -InputObject ('{"files":' + $JsonText + '}')
$RawFiles = @(
    foreach ($Entry in $Listing.files) {
        foreach ($Item in $Entry) {
            if ($null -eq $Item -or $Item -isnot [PSCustomObject]) {
                throw "Unexpected record in the Azure CLI file listing."
            }
            $Item
        }
    }
)

Write-Host "Raw file objects returned: $($RawFiles.Count)"
if ($RawFiles.Count -eq 0) {
    throw "No Raw files were returned."
}

# Prevent incomplete inventory acceptance.

if ($RawFiles.Count -ge 5000) {

    throw "Inventory reached the listing limit. Pagination is required."
}

# ---------------------------------------------------------------------------
# 6. PREPARE FILE INVENTORY
# ---------------------------------------------------------------------------

$Inventory = @(

    foreach ($File in $RawFiles) {

        $FilePath = [string]$File.name
        if ([string]::IsNullOrWhiteSpace($FilePath) -or $File.name -is [array]) {
            throw "Expected one path per file in the storage listing."
        }

        foreach ($Field in @('etag', 'lastModified', 'contentLength')) {
            $Value = $File.$Field
            if ($Value -is [array] -or [string]::IsNullOrWhiteSpace([string]$Value)) {
                throw "Expected one non-empty $Field value for $FilePath"
            }
        }

        # Accept both JSON integers and digit strings, including zero bytes.
        [long]$FileSizeBytes = 0
        $SizeText = ([string]$File.contentLength).Trim()
        if ($SizeText -notmatch '^[0-9]+$' -or
            -not [long]::TryParse($SizeText, [ref]$FileSizeBytes)) {
            throw "Invalid byte count '$SizeText' for $FilePath"
        }

        $PathParts = $FilePath.Split("/")

        $SourceType = if ($PathParts.Count -ge 2) {
            $PathParts[1]
        }
        else {
            "UNKNOWN"
        }

        $DatasetName = if ($PathParts.Count -ge 3) {
            $PathParts[2]
        }
        else {
            "UNKNOWN"
        }

        $FileName = $PathParts[-1]

        $FileExtension = (
            [System.IO.Path]::GetExtension($FileName)
        ).TrimStart(".").ToLowerInvariant()

        $FileIngestionDate = "UNKNOWN"

        if ($FilePath -match "ingestion_date=(\d{4}-\d{2}-\d{2})") {

            $FileIngestionDate = $Matches[1]
        }

        $RunId = ""

        if ($FilePath -match "run_id=([^/]+)") {

            $RunId = $Matches[1]
        }

        $FileId = ""

        if ($FilePath -match "file_id=(\d+)") {

            $FileId = $Matches[1]
        }

        [PSCustomObject]@{

            capture_phase    = $Phase
            capture_utc      = $CaptureUTC
            storage_account  = $StorageAccount
            container        = $Container
            source_type      = $SourceType
            dataset_name     = $DatasetName
            ingestion_date   = $FileIngestionDate
            pipeline_run_id  = $RunId
            file_id          = $FileId
            file_name        = $FileName
            file_format      = $FileExtension
            file_size_bytes  = $FileSizeBytes
            last_modified    = [string]$File.lastModified
            etag             = [string]$File.etag
            file_path        = $FilePath
        }
    }
)

$Inventory = @(
    $Inventory | Sort-Object file_path
)

# ---------------------------------------------------------------------------
# 7. EXPECTED INCREMENTAL FILES
# ---------------------------------------------------------------------------

$ExpectedFiles = @{

    "raw/sql_incremental/customers/ingestion_date=$IngestionDate/run_id=$SqlRunId/customers.parquet" = 1535

    "raw/sql_incremental/accounts/ingestion_date=$IngestionDate/run_id=$SqlRunId/accounts.parquet" = 1548

    "raw/sql_incremental/transactions/ingestion_date=$IngestionDate/run_id=$SqlRunId/transactions.parquet" = 2819

    "raw/csv/settlements/ingestion_date=$IngestionDate/file_id=5/settlements.csv" = 343

    "raw/csv/settlement_batches/ingestion_date=$IngestionDate/file_id=6/settlement_batches.csv" = 293

    "raw/json/payment_events/ingestion_date=$IngestionDate/file_id=7/payment_events.json" = 7911

    "raw/json/transaction_adjustments/ingestion_date=$IngestionDate/file_id=8/transaction_adjustments.json" = 303
}

# ---------------------------------------------------------------------------
# 8. IDENTIFY EXPECTED INCREMENTAL DELIVERY
# ---------------------------------------------------------------------------

$IncrementalFiles = @(

    $Inventory | Where-Object {

        $_.file_path -cin $ExpectedFiles.Keys
    }
)

$IncrementalDateFiles = @(

    $Inventory | Where-Object {

        $_.ingestion_date -eq $IngestionDate -and
        $_.source_type -in @(
            "sql_incremental",
            "csv",
            "json"
        )
    }
)

$TotalRawBytes = (
    $Inventory |
    Measure-Object -Property file_size_bytes -Sum
).Sum

$IncrementalBytes = (
    $IncrementalFiles |
    Measure-Object -Property file_size_bytes -Sum
).Sum

# ---------------------------------------------------------------------------
# 9. DISPLAY COMPLETE RAW INVENTORY
# ---------------------------------------------------------------------------

Write-Host ("=" * 80) -ForegroundColor Cyan
Write-Host "COMPLETE RAW FILE INVENTORY"
Write-Host ("=" * 80) -ForegroundColor Cyan

$Inventory |
    Select-Object `
        dataset_name,
        ingestion_date,
        file_name,
        file_size_bytes |
    Format-Table -AutoSize

# ---------------------------------------------------------------------------
# 10. DISPLAY INCREMENTAL RAW INVENTORY
# ---------------------------------------------------------------------------

Write-Host ("=" * 80) -ForegroundColor Cyan
Write-Host "INCREMENTAL RAW FILE INVENTORY"
Write-Host ("=" * 80) -ForegroundColor Cyan

$IncrementalFiles |
    Select-Object `
        dataset_name,
        file_format,
        file_id,
        file_size_bytes |
    Format-Table -AutoSize

# ---------------------------------------------------------------------------
# 11. INDIVIDUAL FILE VALIDATION
# ---------------------------------------------------------------------------

$FileValidationResults = @(

    foreach ($ExpectedPath in $ExpectedFiles.Keys) {

        $MatchedFiles = @(

            $Inventory | Where-Object {

                $_.file_path -ceq $ExpectedPath
            }
        )

        $ExpectedSize = $ExpectedFiles[$ExpectedPath]

        $ActualSize = if ($MatchedFiles.Count -eq 1) {

            $MatchedFiles[0].file_size_bytes
        }
        else {

            0
        }

        $ValidationStatus = if (
            $MatchedFiles.Count -eq 1 -and
            $ActualSize -eq $ExpectedSize
        ) {

            "PASS"
        }
        else {

            "FAIL"
        }

        [PSCustomObject]@{

            file_name = $ExpectedPath.Split("/")[-1]
            expected_bytes = $ExpectedSize
            actual_bytes = $ActualSize
            matched_files = $MatchedFiles.Count
            validation_status = $ValidationStatus
        }
    }
)

Write-Host ("=" * 80) -ForegroundColor Cyan
Write-Host "INCREMENTAL FILE VALIDATION"
Write-Host ("=" * 80) -ForegroundColor Cyan

$FileValidationResults |
    Sort-Object file_name |
    Format-Table -AutoSize

# ---------------------------------------------------------------------------
# 12. INVENTORY QUALITY CHECKS
# ---------------------------------------------------------------------------

$DuplicatePaths = @(

    $Inventory |
    Group-Object file_path -CaseSensitive |
    Where-Object { $_.Count -gt 1 }
)

$MissingETags = @(

    $Inventory | Where-Object {

        [string]::IsNullOrWhiteSpace($_.etag)
    }
)

$FailedFileChecks = @(

    $FileValidationResults | Where-Object {

        $_.validation_status -eq "FAIL"
    }
)

$UnexpectedIncrementalFiles = @(

    $IncrementalDateFiles | Where-Object {

        $_.file_path -cnotin $ExpectedFiles.Keys
    }
)

$InventoryChecks = [ordered]@{

    "Raw files available" = (
        $Inventory.Count -gt 0
    )

    "Expected incremental file count" = (
        $IncrementalFiles.Count -eq 7
    )

    "Expected incremental physical size" = (
        $IncrementalBytes -eq 14752
    )

    "Individual incremental file validation" = (
        $FailedFileChecks.Count -eq 0
    )

    "Duplicate physical path prevention" = (
        $DuplicatePaths.Count -eq 0
    )

    "ETag availability" = (
        $MissingETags.Count -eq 0
    )

    "Unexpected incremental file prevention" = (
        $UnexpectedIncrementalFiles.Count -eq 0
    )
}

Write-Host ("=" * 80) -ForegroundColor Cyan
Write-Host "RAW INVENTORY QUALITY CHECKS"
Write-Host ("=" * 80) -ForegroundColor Cyan

foreach ($Check in $InventoryChecks.GetEnumerator()) {

    if ($Check.Value) {

        Write-Host (
            "{0,-55} PASS" -f $Check.Key
        ) -ForegroundColor Green
    }
    else {

        Write-Host (
            "{0,-55} FAIL" -f $Check.Key
        ) -ForegroundColor Red
    }
}

$FailedChecks = @(

    $InventoryChecks.GetEnumerator() |
    Where-Object { -not $_.Value }
)

# ---------------------------------------------------------------------------
# 13. EXPORT COMPLETE INVENTORY (keep failed captures separate)
# ---------------------------------------------------------------------------

if ($FailedChecks.Count -gt 0) {
    $Stamp = (Get-Date).ToUniversalTime().ToString("yyyyMMdd_HHmmss_fff")
    $OutputFile = Join-Path $EvidenceDirectory "raw_inventory_${Phase}_FAILED_$Stamp.csv"
}

$Inventory |
    Export-Csv `
        -LiteralPath $OutputFile `
        -NoTypeInformation `
        -Encoding UTF8 `
        -NoClobber

# ---------------------------------------------------------------------------
# 14. FINAL INVENTORY SUMMARY
# ---------------------------------------------------------------------------

Write-Host ("=" * 80) -ForegroundColor Cyan
Write-Host "BANKFLOW RAW INVENTORY SUMMARY"
Write-Host ("=" * 80) -ForegroundColor Cyan

Write-Host "Capture phase                : $Phase"
Write-Host "Total Raw files              : $($Inventory.Count)"
Write-Host "Total Raw bytes              : $TotalRawBytes"
Write-Host "Incremental files            : $($IncrementalFiles.Count)"
Write-Host "Incremental bytes            : $IncrementalBytes"
Write-Host "Duplicate paths              : $($DuplicatePaths.Count)"
Write-Host "Missing ETags                : $($MissingETags.Count)"
Write-Host "Unexpected incremental files : $($UnexpectedIncrementalFiles.Count)"

Write-Host ("-" * 80)

Write-Host "Total checks                 : $($InventoryChecks.Count)"

Write-Host "Passed checks                : $(
    $InventoryChecks.Count - $FailedChecks.Count
)"

Write-Host "Failed checks                : $($FailedChecks.Count)"

Write-Host ("-" * 80)

Write-Host "Evidence saved:"
Write-Host $OutputFile

if ($UnexpectedIncrementalFiles.Count -gt 0) {

    Write-Host "Unexpected files:" -ForegroundColor Yellow

    $UnexpectedIncrementalFiles |
        Select-Object file_path |
        Format-Table -Wrap
}

if ($FailedChecks.Count -gt 0) {

    throw "Raw inventory validation failed. Review the saved inventory."
}

Write-Host ("=" * 80) -ForegroundColor Green
Write-Host "RAW STORAGE INVENTORY CAPTURE PASSED" -ForegroundColor Green
Write-Host "INCREMENTAL FILE METADATA VERIFIED" -ForegroundColor Green
Write-Host "NO AZURE STORAGE FILES MODIFIED" -ForegroundColor Green
Write-Host ("=" * 80) -ForegroundColor Green
