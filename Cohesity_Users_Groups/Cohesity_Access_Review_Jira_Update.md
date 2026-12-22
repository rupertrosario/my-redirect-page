# Jira Update – Cohesity User and Group Access Review

## Implementation update

Enhanced the existing Cohesity access review scripts to provide a consistent inventory of users, groups, domains and assigned roles across Helios-managed Cohesity clusters. The updated PowerShell and Dynatrace JavaScript scripts have been placed in a dedicated folder in the working GitHub branch; the original scripts in `Old_Branch` remain unchanged.

## Changes completed

- PowerShell uses the existing AES-encrypted API key helper. The Dynatrace JavaScript uses the Dynatrace Credential Vault.
- Both scripts use Cohesity Helios APIs with strictly GET-only requests. No user, group, role, permission or cluster configuration is modified.
- Generate cluster-wise and consolidated user/group reports with assigned roles, cluster names and review summary counts.
- Report Helios-level principals separately so they do not affect cluster review counts.
- Align system role labels with the UI, including Admin, Data Security, SMB Security, SMB Backup Operator and Viewer, with explicit Helios-specific mappings for Operator, Super Admin, Operator-Backup Team and Oracle-DBA.
- Display N/A when no role is assigned; exclude this placeholder from unique role counts. Other custom role names remain unchanged except for the specified Helios mappings.
- Dynatrace: retain the horizontal review summary, place failed/skipped clusters immediately below it, and return Markdown for downstream reporting. Both user and group API responses must be valid before a cluster is counted as successfully reviewed. Timeouts, HTTP failures, invalid responses and missing cluster IDs are flagged; valid empty inventories count as successful.
- PowerShell: retain timestamped CSV exports and the separate Helios principals report.
- Add production audit comments to the JavaScript covering API safety, authentication, validation logic and report scope.

## Validation and status

- JavaScript syntax and mocked API scenario tests passed, including role formatting, empty role assignments, partial API failures, timeouts and invalid responses.
- Both scripts have been verified as GET-only through source review.
- Production execution and PowerShell runtime validation remain pending confirmation. The enhanced cluster failure-classification logic is currently implemented in JavaScript; PowerShell retains its existing cluster validation logic.
- The report represents returned role assignments, not expanded group membership or a separate assessment of effective permissions.

## GitHub location

- Repository: `rupertrosario/my-redirect-page`
- Branch: `Cohesity_Automations`
- Folder: `Cohesity_Users_Groups/`
- PowerShell: `Get-CohesityUsersAndGroups.ps1`
- Dynatrace: `Get-CohesityUsersAndGroups-Dynatrace.js`
- Latest implementation commit: `1a577fb3eee3143543583e8c75233779acc2a890`

## Next step

Validate a production run and confirm the generated Markdown and CSV outputs against the Cohesity UI before final Jira closure.
