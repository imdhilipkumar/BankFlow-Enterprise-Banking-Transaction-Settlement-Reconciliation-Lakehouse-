# ============================================================================
# BANKFLOW
# DAY 10.7.6.2
# RAW STORAGE INVENTORY REPLAY COMPARISON
# ============================================================================
#
# Purpose:
# Compare BEFORE and AFTER Raw storage inventories.
#
# Execution:
# .\scripts\validation\compare_raw_inventory.ps1
#
# Operation:
# Local CSV comparison only.
# No Azure storage or SQL modifications.
# ============================================================================

$ErrorActionPreference = "Stop"

Set-StrictMode -Version Latest

# ============================================================================
# 1. PROJECT CONFIGURATION
# ============================================================================

$ProjectRoot = Split-Path -Parent (
    Split-Path -Parent $PSScriptRoot
)

$EvidenceDirectory = Join-Path `
    $ProjectRoot "docs\evidence\day_10"

$BeforeFile = Join-Path `
    $EvidenceDirectory `
    "10_07_02_raw_inventory_before_replay.csv"

$AfterFile = Join-Path `
    $EvidenceDirectory `
    "10_07_06_raw_inventory_after_replay.csv"

$ComparisonFile = Join-Path `
    $EvidenceDirectory `
    "10_07_07_raw_inventory_comparison.csv"

$SummaryFile = Join-Path `
    $EvidenceDirectory `
    "10_07_08_raw_inventory_validation_summary.csv"

$ExpectedRawFiles = 20
$ExpectedRawBytes = 1297546
$ExpectedIncrementalFiles = 7
$ExpectedIncrementalBytes = 14752

$IngestionDate = "2026-12-30"

$SqlReplayRunId = "116c9b84-e77a-4eb0-b6b3-541833901646"
$FileReplayRunId = "9089b075-a4a6-4deb-80cc-f9536601b2fa"

# ============================================================================
# 2. EXECUTION INFORMATION
# ============================================================================

Write-Host ("=" * 80) -ForegroundColor Cyan
Write-Host "BANKFLOW RAW INVENTORY REPLAY COMPARISON" `
    -ForegroundColor Cyan
Write-Host ("=" * 80) -ForegroundColor Cyan

Write-Host "Validation UTC       : $([DateTime]::UtcNow.ToString('o'))"
Write-Host "Ingestion date       : $IngestionDate"
Write-Host "SQL replay run ID    : $SqlReplayRunId"
Write-Host "File replay run ID   : $FileReplayRunId"

Write-Host ("-" * 80)

# ============================================================================
# 3. INPUT FILE VALIDATION
# ============================================================================

foreach ($File in @($BeforeFile, $AfterFile)) {

    if (-not (Test-Path -LiteralPath $File -PathType Leaf)) {
        throw "Inventory file not found: $File"
    }

    if ((Get-Item -LiteralPath $File).Length -eq 0) {
        throw "Inventory file is empty: $File"
    }
}

$Before = @(Import-Csv -LiteralPath $BeforeFile)
$After = @(Import-Csv -LiteralPath $AfterFile)

if ($Before.Count -eq 0 -or $After.Count -eq 0) {
    throw "One or both inventories contain no records."
}

Write-Host "BEFORE inventory loaded: $($Before.Count) records"
Write-Host "AFTER inventory loaded : $($After.Count) records"

# ============================================================================
# 4. INVENTORY SCHEMA VALIDATION
# ============================================================================

$RequiredColumns = @(
    "capture_phase",
    "file_path",
    "file_size_bytes",
    "last_modified",
    "etag"
)

foreach ($Column in $RequiredColumns) {

    if ($Column -notin $Before[0].PSObject.Properties.Name) {
        throw "Missing BEFORE inventory column: $Column"
    }

    if ($Column -notin $After[0].PSObject.Properties.Name) {
        throw "Missing AFTER inventory column: $Column"
    }
}

Write-Host "Inventory schema validation PASS" `
    -ForegroundColor Green

# ============================================================================
# 5. INVENTORY RECORD VALIDATION
# ============================================================================

function New-InventoryIndex {

    param(
        [Parameter(Mandatory)]
        [object[]]$Records,

        [Parameter(Mandatory)]
        [string]$ExpectedPhase
    )

    $Index = [System.Collections.Generic.Dictionary[string,object]]::new(
        [System.StringComparer]::Ordinal
    )

    foreach ($Record in $Records) {

        if ($Record.capture_phase -cne $ExpectedPhase) {
            throw "Unexpected inventory capture phase: $ExpectedPhase"
        }

        $Path = [string]$Record.file_path

        if ([string]::IsNullOrWhiteSpace($Path)) {
            throw "Empty file path in $ExpectedPhase inventory."
        }

        if ($Index.ContainsKey($Path)) {
            throw "Duplicate file path in $ExpectedPhase inventory: $Path"
        }

        if ([string]::IsNullOrWhiteSpace($Record.etag)) {
            throw "Missing ETag: $Path"
        }

        if ([string]::IsNullOrWhiteSpace($Record.last_modified)) {
            throw "Missing last modified timestamp: $Path"
        }

        [long]$Size = 0

        if (-not [long]::TryParse(
            [string]$Record.file_size_bytes,
            [ref]$Size
        )) {
            throw "Invalid file size: $Path"
        }

        if ($Size -lt 0) {
            throw "Negative file size: $Path"
        }

        $Index.Add($Path, $Record)
    }

    return $Index
}

$BeforeIndex = New-InventoryIndex `
    -Records $Before `
    -ExpectedPhase "BEFORE"

$AfterIndex = New-InventoryIndex `
    -Records $After `
    -ExpectedPhase "AFTER"

Write-Host "Inventory record validation PASS" `
    -ForegroundColor Green

# ============================================================================
# 6. BUILD COMPLETE FILE PATH INVENTORY
# ============================================================================

$AllPaths = [System.Collections.Generic.HashSet[string]]::new(
    [System.StringComparer]::Ordinal
)

foreach ($Path in $BeforeIndex.Keys) {
    [void]$AllPaths.Add($Path)
}

foreach ($Path in $AfterIndex.Keys) {
    [void]$AllPaths.Add($Path)
}

# ============================================================================
# 7. FILE-LEVEL METADATA COMPARISON
# ============================================================================

Write-Host ("=" * 80) -ForegroundColor Cyan
Write-Host "FILE-LEVEL METADATA COMPARISON" `
    -ForegroundColor Cyan
Write-Host ("=" * 80) -ForegroundColor Cyan

$Comparison = @(
    foreach ($Path in ($AllPaths | Sort-Object -CaseSensitive)) {

        $ExistsBefore = $BeforeIndex.ContainsKey($Path)
        $ExistsAfter = $AfterIndex.ContainsKey($Path)

        $BeforeSize = $null
        $AfterSize = $null

        $BeforeETag = $null
        $AfterETag = $null

        $BeforeModified = $null
        $AfterModified = $null

        $SizeMatch = $false
        $ETagMatch = $false
        $ModifiedMatch = $false

        $SizeDifference = $null

        if ($ExistsBefore) {

            $BeforeRecord = $BeforeIndex[$Path]

            $BeforeSize = [long]$BeforeRecord.file_size_bytes
            $BeforeETag = [string]$BeforeRecord.etag
            $BeforeModified = [string]$BeforeRecord.last_modified
        }

        if ($ExistsAfter) {

            $AfterRecord = $AfterIndex[$Path]

            $AfterSize = [long]$AfterRecord.file_size_bytes
            $AfterETag = [string]$AfterRecord.etag
            $AfterModified = [string]$AfterRecord.last_modified
        }

        if (-not $ExistsBefore) {

            $FileStatus = "ADDED"

        }
        elseif (-not $ExistsAfter) {

            $FileStatus = "DELETED"

        }
        else {

            $SizeMatch = $BeforeSize -eq $AfterSize
            $ETagMatch = $BeforeETag -ceq $AfterETag

            $ModifiedMatch = $BeforeModified -ceq $AfterModified

            $SizeDifference = $AfterSize - $BeforeSize

            if ($SizeMatch -and $ETagMatch -and $ModifiedMatch) {

                $FileStatus = "UNCHANGED"

            }
            else {

                $FileStatus = "MODIFIED"
            }
        }

        $ValidationStatus = if ($FileStatus -eq "UNCHANGED") {
            "PASS"
        }
        else {
            "FAIL"
        }

        [PSCustomObject]@{
            file_name              = ($Path -split '/')[-1]
            file_path              = $Path
            exists_before          = $ExistsBefore
            exists_after           = $ExistsAfter
            before_size_bytes      = $BeforeSize
            after_size_bytes       = $AfterSize
            size_difference_bytes  = $SizeDifference
            before_etag            = $BeforeETag
            after_etag             = $AfterETag
            before_last_modified   = $BeforeModified
            after_last_modified    = $AfterModified
            size_match             = $SizeMatch
            etag_match             = $ETagMatch
            last_modified_match    = $ModifiedMatch
            file_status            = $FileStatus
            validation_status      = $ValidationStatus
        }
    }
)

$Comparison |
    Select-Object `
        file_name,
        before_size_bytes,
        after_size_bytes,
        size_match,
        etag_match,
        last_modified_match,
        file_status |
    Format-Table -AutoSize

# ============================================================================
# 8. STORAGE RECONCILIATION
# ============================================================================

$AddedFiles = @(
    $Comparison | Where-Object {
        $_.file_status -eq "ADDED"
    }
)

$DeletedFiles = @(
    $Comparison | Where-Object {
        $_.file_status -eq "DELETED"
    }
)

$ModifiedFiles = @(
    $Comparison | Where-Object {
        $_.file_status -eq "MODIFIED"
    }
)

$UnchangedFiles = @(
    $Comparison | Where-Object {
        $_.file_status -eq "UNCHANGED"
    }
)

$CommonFiles = @(
    $Comparison | Where-Object {
        $_.exists_before -and $_.exists_after
    }
)

$SizeChanges = @(
    $CommonFiles | Where-Object {
        -not $_.size_match
    }
)

$ETagChanges = @(
    $CommonFiles | Where-Object {
        -not $_.etag_match
    }
)

$TimestampChanges = @(
    $CommonFiles | Where-Object {
        -not $_.last_modified_match
    }
)

$BeforeBytes = [long](
    ($Before | Measure-Object -Property file_size_bytes -Sum).Sum
)

$AfterBytes = [long](
    ($After | Measure-Object -Property file_size_bytes -Sum).Sum
)

$BeforeIncremental = @(
    $Before | Where-Object {
        $_.file_path -clike "*/ingestion_date=$IngestionDate/*"
    }
)

$AfterIncremental = @(
    $After | Where-Object {
        $_.file_path -clike "*/ingestion_date=$IngestionDate/*"
    }
)

$BeforeIncrementalBytes = [long](
    ($BeforeIncremental |
        Measure-Object -Property file_size_bytes -Sum).Sum
)

$AfterIncrementalBytes = [long](
    ($AfterIncremental |
        Measure-Object -Property file_size_bytes -Sum).Sum
)

$ReplayGeneratedFiles = @(
    $After | Where-Object {
        $_.file_path.Contains($SqlReplayRunId) -or
        $_.file_path.Contains($FileReplayRunId)
    }
)

# ============================================================================
# 9. IDEMPOTENCY VALIDATION CHECKS
# ============================================================================

$Checks = [ordered]@{

    "BEFORE Raw file count" = @(
        $ExpectedRawFiles
        $Before.Count
    )

    "AFTER Raw file count" = @(
        $ExpectedRawFiles
        $After.Count
    )

    "Raw file count difference" = @(
        0
        ($After.Count - $Before.Count)
    )

    "BEFORE Raw storage bytes" = @(
        $ExpectedRawBytes
        $BeforeBytes
    )

    "AFTER Raw storage bytes" = @(
        $ExpectedRawBytes
        $AfterBytes
    )

    "Raw storage byte difference" = @(
        0
        ($AfterBytes - $BeforeBytes)
    )

    "BEFORE incremental file count" = @(
        $ExpectedIncrementalFiles
        $BeforeIncremental.Count
    )

    "AFTER incremental file count" = @(
        $ExpectedIncrementalFiles
        $AfterIncremental.Count
    )

    "BEFORE incremental storage bytes" = @(
        $ExpectedIncrementalBytes
        $BeforeIncrementalBytes
    )

    "AFTER incremental storage bytes" = @(
        $ExpectedIncrementalBytes
        $AfterIncrementalBytes
    )

    "Additional file prevention" = @(
        0
        $AddedFiles.Count
    )

    "File deletion prevention" = @(
        0
        $DeletedFiles.Count
    )

    "File modification prevention" = @(
        0
        $ModifiedFiles.Count
    )

    "File size preservation" = @(
        0
        $SizeChanges.Count
    )

    "ETag preservation" = @(
        0
        $ETagChanges.Count
    )

    "Last modified timestamp preservation" = @(
        0
        $TimestampChanges.Count
    )

    "Complete Raw file preservation" = @(
        $ExpectedRawFiles
        $UnchangedFiles.Count
    )

    "Replay run ID file prevention" = @(
        0
        $ReplayGeneratedFiles.Count
    )
}

# ============================================================================
# 10. BUILD VALIDATION REPORT
# ============================================================================

$ValidationResults = @(
    foreach ($Check in $Checks.GetEnumerator()) {

        $Expected = [long]$Check.Value[0]
        $Actual = [long]$Check.Value[1]

        $Status = if ($Expected -eq $Actual) {
            "PASS"
        }
        else {
            "FAIL"
        }

        [PSCustomObject]@{
            validation_name   = $Check.Key
            expected_value    = $Expected
            actual_value      = $Actual
            difference        = $Actual - $Expected
            validation_status = $Status
        }
    }
)

$PassedChecks = @(
    $ValidationResults | Where-Object {
        $_.validation_status -eq "PASS"
    }
)

$FailedChecks = @(
    $ValidationResults | Where-Object {
        $_.validation_status -eq "FAIL"
    }
)

# ============================================================================
# 11. SAVE EVIDENCE
# ============================================================================

$Comparison |
    Export-Csv `
        -LiteralPath $ComparisonFile `
        -NoTypeInformation `
        -Encoding UTF8

$ValidationResults |
    Export-Csv `
        -LiteralPath $SummaryFile `
        -NoTypeInformation `
        -Encoding UTF8

# ============================================================================
# 12. DISPLAY VALIDATION RESULTS
# ============================================================================

Write-Host ("=" * 80) -ForegroundColor Cyan
Write-Host "RAW STORAGE IDEMPOTENCY VALIDATION" `
    -ForegroundColor Cyan
Write-Host ("=" * 80) -ForegroundColor Cyan

$ValidationResults | Format-Table -AutoSize

Write-Host ("=" * 80) -ForegroundColor Cyan
Write-Host "BANKFLOW RAW INVENTORY COMPARISON SUMMARY" `
    -ForegroundColor Cyan
Write-Host ("=" * 80) -ForegroundColor Cyan

Write-Host "BEFORE Raw files          : $($Before.Count)"
Write-Host "AFTER Raw files           : $($After.Count)"
Write-Host "BEFORE Raw bytes          : $BeforeBytes"
Write-Host "AFTER Raw bytes           : $AfterBytes"

Write-Host ("-" * 80)

Write-Host "Unchanged files           : $($UnchangedFiles.Count)"
Write-Host "Added files               : $($AddedFiles.Count)"
Write-Host "Deleted files             : $($DeletedFiles.Count)"
Write-Host "Modified files            : $($ModifiedFiles.Count)"

Write-Host ("-" * 80)

Write-Host "File size changes         : $($SizeChanges.Count)"
Write-Host "ETag changes              : $($ETagChanges.Count)"
Write-Host "Timestamp changes         : $($TimestampChanges.Count)"
Write-Host "Replay generated files    : $($ReplayGeneratedFiles.Count)"

Write-Host ("-" * 80)

Write-Host "Total checks              : $($ValidationResults.Count)"
Write-Host "Passed checks             : $($PassedChecks.Count)"
Write-Host "Failed checks             : $($FailedChecks.Count)"

Write-Host ("-" * 80)

Write-Host "Comparison evidence: $ComparisonFile"
Write-Host "Validation evidence: $SummaryFile"

Write-Host ("=" * 80)

# ============================================================================
# 13. FINAL VALIDATION GATE
# ============================================================================

if ($FailedChecks.Count -gt 0) {

    Write-Host "FAILED VALIDATION CHECKS" -ForegroundColor Red

    $FailedChecks | Format-Table -AutoSize

    $Comparison |
        Where-Object {
            $_.validation_status -eq "FAIL"
        } |
        Format-List

    throw "Raw inventory replay comparison failed."
}

Write-Host "RAW STORAGE INVENTORY COMPARISON PASSED" `
    -ForegroundColor Green

Write-Host "ALL RAW FILE METADATA PRESERVED" `
    -ForegroundColor Green

Write-Host "NO ADDITIONAL FILES DETECTED" `
    -ForegroundColor Green

Write-Host "NO DELETED OR MODIFIED FILES DETECTED" `
    -ForegroundColor Green

Write-Host "RAW STORAGE REPLAY IDEMPOTENCY VERIFIED" `
    -ForegroundColor Green

Write-Host "READY FOR POST-REPLAY SQL VALIDATION" `
    -ForegroundColor Green

Write-Host ("=" * 80) -ForegroundColor Green