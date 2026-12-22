# Summary

Enhancement of Cohesity User and Group Access Review Automation.

## Description

Automate user, group and role inventory across Cohesity clusters and Helios to improve access review consistency and identify role assignment discrepancies.

## Comments – Updates

- Enhanced PowerShell and Dynatrace JavaScript scripts using strictly GET-only Cohesity APIs.
- Standardized role names to align with the Cohesity UI.
- Consolidated user and group assignments across clusters.
- Included separate Helios principals reporting and improved cluster failure handling.
- Added production documentation for audit reference.

## Status

Implementation and testing completed.

## Next Steps

Review inconsistent role assignments for identical groups across clusters. For example, an Oracle group may have roles `Oracle`, `Oracle-2024` and `Oracle-2026` across different clusters.

Identify the appropriate standard role and align the respective group assignments across all applicable clusters through the change management process.
