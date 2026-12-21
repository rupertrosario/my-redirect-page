# Production differences — Cohesity backup failures

Baseline: `Dynatrace/dyna_auto_inc_bkp_fail` on `Cohesity_Automations` (747 lines).
Baseline blob SHA: `7117902e512ee4e7f8ce654c9ae9d8e44fc42951`.

The deployed production script also contains 747 lines. The following differences were identified in the PowerShell comparison supplied by the owner on 21 December 2026 and confirmed by the owner as the only differences.

| Item | GitHub baseline | Production |
| --- | --- | --- |
| Credential vault fallback ID | `credentials_vault-312312` | Production vault ID (redacted) |
| Request timeout | `45000` ms | `90000` ms |
| Warning formatter | `toWarningMarkdown()` | `toWarning()` |
| Table formatter | `toMarkdownTable(rows)` | `toTable(rows)` |
| Warning variable | `warningMarkdown` | `warning` |
| Table result variable and output key | `markdownTable` | `Table` |
| Email output key | `markdownEmail` | `Email` |

### Production code changes (relative to baseline)

```diff
- //   markdownTable: "<markdown string including intro + table (NO Environment col, FULL Message)>",
- //   markdownEmail: "<markdownTable>"
+ //   Table: "<string including intro + table (NO Environment col, FULL Message)>",
+ //   Email: "<Table>"

- const vaultId   = "credentials_vault-312312";
+ const vaultId   = "REPLACE_WITH_PRODUCTION_VAULT_ID";

- const REQUEST_TIMEOUT_MS = 45000;
+ const REQUEST_TIMEOUT_MS = 90000;

- function toWarningMarkdown() {
+ function toWarning() {

- // 7) Email markdown table (NO Environment col, FULL Message)
+ // 7) Email table (NO Environment col, FULL Message)

- function toMarkdownTable(rows) {
-   const warningMarkdown = toWarningMarkdown();
+ function toTable(rows) {
+   const warning = toWarning();

- return warningMarkdown ? warningMarkdown + "\n\n" + noFailuresText : noFailuresText;
+ return warning ? warning + "\n\n" + noFailuresText : noFailuresText;

- // Markdown tables break if cells contain '|'
+ // tables break if cells contain '|'

- return warningMarkdown ? warningMarkdown + "\n\n" + report : report;
+ return warning ? warning + "\n\n" + report : report;

- const markdownTable = toMarkdownTable(failures);
+ const Table = toTable(failures);

- markdownTable: markdownTable,
- markdownEmail: markdownTable
+ Table: Table,
+ Email: Table
```

The production vault ID is intentionally omitted from this public repository; obtain it from the deployed workflow or authorized credential vault configuration. No API key is included.

### Scope

This record documents the original production-versus-GitHub differences, not the subsequent OOM optimization. The separate optimized script retains the production output keys and a configured 90-second ceiling, but caps effective individual GET requests at 15 seconds and collection at 105 seconds. No live production execution was performed as part of this comparison.
