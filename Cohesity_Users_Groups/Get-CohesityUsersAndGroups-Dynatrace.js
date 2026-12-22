/**
 * COHESITY ACCESS REVIEW - Dynatrace JavaScript Workflow
 *
 * Purpose: collect assigned users, groups and roles from Cohesity clusters
 * registered in Helios and list Helios-level principals independently.
 * Output: dated Markdown access-review report for the downstream workflow.
 *
 * READ-ONLY CONTROL: STRICTLY GET-ONLY for all Cohesity/Helios REST requests.
 * The requestJson helper hardcodes HTTP GET. No POST, PUT, PATCH or DELETE
 * requests are implemented; no users, groups, roles, permissions, policies
 * or cluster configurations are created, modified or deleted by this script.
 *
 * API inventory (all via https://helios.cohesity.com):
 *   GET /v2/mcm/cluster-mgmt/info                - discover registered clusters
 *   GET /irisservices/api/v1/public/users      - cluster users
 *   GET /irisservices/api/v1/public/groups     - cluster groups
 *   GET /irisservices/api/v1/public/mcm/users  - Helios principals
 *
 * Authentication: read the API key from Dynatrace Credential Vault by name,
 * falling back to the configured vault ID. No plaintext key fallback or key
 * logging. Use a suitably restricted API key and authorized workflow access.
 *
 * Coverage: a cluster is fully reviewed only when BOTH inventory calls
 * succeed and return recognized principal records (empty arrays are valid).
 * Failed, incomplete or skipped clusters appear in the exception table.
 * Their partial records are excluded from the reviewed totals and tables.
 * Helios principal records are never included in the cluster-level totals.
 *
 * Scope: reports assignments returned by these APIs, not expanded AD group
 * membership, effective permissions or independent approval of access.
 * This script does not send mail or modify tickets itself; it returns Markdown.
 */
import { credentialVaultClient } from "@dynatrace-sdk/client-classic-environment-v2";

export default async function () {
  const baseUrl = "https://helios.cohesity.com";

  // ------------------------------
  // AUTH
  // ------------------------------
  // Resolve the existing vault entry and retrieve its secret at runtime.
  const vaultName = "Cohesity_API_Key";
  const vaultId = "credentials_vault-312312";

  let apiKey = null;
  let authMode = "vault-name";

  async function getKeyByName(name) {
    const allCreds = await credentialVaultClient.getCredentials();
    const found = allCreds.credentials.find(c => c.name === name);
    if (!found) return null;

    const detail = await credentialVaultClient.getCredentialsDetails({ id: found.id });
    return detail?.token || detail?.password || null;
  }

  try {
    apiKey = await getKeyByName(vaultName);
    if (!apiKey) throw new Error("not-found");
  } catch {
    try {
      const d2 = await credentialVaultClient.getCredentialsDetails({ id: vaultId });
      apiKey = d2?.token || d2?.password || null;
      authMode = "vault-id";
    } catch {
      apiKey = null;
    }
  }

  // Fail closed if authentication cannot be established; do not query Helios.
  if (!apiKey) throw new Error("No API key available.");

  const headers = {
    accept: "application/json",
    apiKey
  };

  // ------------------------------
  // HELPERS
  // ------------------------------
  const toArray = (x) => (!x ? [] : Array.isArray(x) ? x : [x]);

  // Escape table separators in report values to preserve Markdown columns.
  const safe = (v) => {
    if (v === null || v === undefined) return "";
    return String(v).replace(/\|/g, " ");
  };

  // Match the PowerShell role formatting, with Helios-specific UI labels.
  const heliosRoleNames = new Map([
    ["COHESITY_VIEWER", "Viewer"],
    ["COHESITY_ADMIN", "Admin"],
    ["OPERATOR_BACKUP_TEAM", "Operator-Backup Team"],
    ["COHESITY_USER", "Operator"],
    ["ORACLE_DBA", "Oracle-DBA"],
    ["COHESITY_MCM_SUPER_ADMIN", "Super Admin"]
  ]);

  // UI display normalization only: no role definitions or assignments are changed.
  // Helios has explicit aliases (e.g. COHESITY_USER = Operator); cluster roles
  // keep their separate naming rules and non-prefixed custom roles are preserved.
  function formatRoleName(value, isHelios = false) {
    const name = String(value || "").trim();
    const key = name.toUpperCase();
    if (isHelios && heliosRoleNames.has(key)) return heliosRoleNames.get(key);
    if (key === "COHESITY_SMB") return "SMB Security";
    if (!/^COHESITY_/i.test(name)) return name;
    return name.replace(/^COHESITY_/i, "")
      .split("_").filter(Boolean)
      .map(word => word.toUpperCase() === "SMB" ? "SMB" :
        word.charAt(0).toUpperCase() + word.slice(1).toLowerCase())
      .join(" ");
  }

  // Normalize, deduplicate and sort role labels before consolidating records.
  // Display N/A if no roles are returned; N/A is not an assigned role.
  const getRoles = (roles, isHelios = false) =>
    [...new Set(toArray(roles)
      .map(r => typeof r === "string" ? r : r?.name || r?.roleName || "")
      .map(r => formatRoleName(r, isHelios))
      .filter(Boolean))]
      .sort((a, b) => a.localeCompare(b))
      .join(", ") || "N/A";

  // Single GET request per endpoint, with a 30-second timeout; no retry loop.
  // Aborted requests, HTTP failures, invalid JSON and transport exceptions
  // are returned as reasons, not interpreted as proof that a cluster is offline.
  const requestTimeoutMs = 30000;

  // All Cohesity HTTP requests go through this read-only helper; callers
  // cannot supply or override the HTTP method.
  async function requestJson(url, hdrs) {
    const controller = new AbortController();
    const timer = setTimeout(() => controller.abort(), requestTimeoutMs);
    try {
      const r = await fetch(url, { method: "GET", headers: hdrs, signal: controller.signal });
      if (!r.ok) return { ok: false, reason: "HTTP " + r.status };
      try {
        const data = await r.json();
        return { ok: true, data };
      } catch {
        return { ok: false, reason: controller.signal.aborted ? "Timeout (30s)" : "Invalid JSON response" };
      }
    } catch {
      return { ok: false, reason: controller.signal.aborted ? "Timeout (30s)" : "Request failed" };
    } finally {
      clearTimeout(timer);
    }
  }

  // Validate the principal identity using the supported user/group name fields.
  function principalName(item, kind) {
    if (!item || typeof item !== "object") return "";
    const name = kind === "users"
      ? item.username || item.name || item.userName
      : item.name || item.groupName;
    return typeof name === "string" ? name.trim() : "";
  }

  // Accept known list shapes and named single records. A recognized empty
  // list is valid; unexpected payloads or unnamed records fail validation.
  // Scope is the records returned by each endpoint; no additional pagination
  // or directory membership expansion is performed here.
  async function getInventory(url, hdrs, kind) {
    const result = await requestJson(url, hdrs);
    if (!result.ok) return result;
    const raw = result.data;
    const items = Array.isArray(raw) ? raw :
      Array.isArray(raw?.[kind]) ? raw[kind] :
      Array.isArray(raw?.data) ? raw.data :
      principalName(raw, kind) ? [raw] : null;
    if (!items || items.some(item => !principalName(item, kind))) {
      return { ok: false, reason: "Unexpected " + kind + " response" };
    }
    return { ok: true, items };
  }

  function mdTable(cols, rows) {
    if (!rows || rows.length === 0) return "No data.\n";

    const header = "| " + cols.join(" | ") + " |";
    const sep = "| " + cols.map(() => "---").join(" | ") + " |";
    const body = rows.map(r => {
      return "| " + cols.map(c => safe(r[c])).join(" | ") + " |";
    });

    return [header, sep].concat(body).join("\n");
  }

  // Helios is a separate administrative scope. Fetch once and display in
  // its own report section; inaccessible or malformed results are flagged.
  // Query Helios-level principals once, with no accessClusterId header.
  async function getHeliosPrincipalsReport() {
    const heading = "### Helios Principals\n\n";
    try {
      const result = await requestJson(`${baseUrl}/irisservices/api/v1/public/mcm/users`, headers);
      const raw = result.data;
      if (!result.ok || raw === null || raw === undefined) {
        return heading + "**MANUAL CHECK REQUIRED:** Helios principals could not be retrieved.\n\n";
      }

      const items = Array.isArray(raw) ? raw :
        Array.isArray(raw.users) ? raw.users :
        Array.isArray(raw.data) ? raw.data :
        (raw.username || raw.userName || raw.name) ? [raw] : null;

      if (!items) {
        return heading + "**MANUAL CHECK REQUIRED:** Unexpected Helios principals response.\n\n";
      }

      const rows = items.map(p => ({
        Name: p?.username || p?.userName || p?.name || "",
        Domain: p?.domain || p?.domainName || "",
        Roles: getRoles(p?.roles, true)
      })).filter(p => String(p.Name).trim() !== "")
        .sort((a, b) => String(a.Name).localeCompare(String(b.Name)));

      const warning = rows.length !== items.length
        ? "**MANUAL CHECK REQUIRED:** Some Helios principal records had no name.\n\n" : "";
      return heading + warning + mdTable(["Name", "Domain", "Roles"], rows) + "\n\n";
    } catch {
      return heading + "**MANUAL CHECK REQUIRED:** Helios principals could not be retrieved.\n\n";
    }
  }

  // Group records by the supplied principal attributes for consolidation.
  function groupBy(arr, keys) {
    const map = {};
    for (const o of arr) {
      const k = keys.map(x => o[x]).join("|");
      if (!map[k]) map[k] = [];
      map[k].push(o);
    }
    return Object.values(map);
  }

  // ------------------------------
  // DATE
  // ------------------------------
  // Report date is UTC (ISO format) and does not alter cluster time settings.
  const today = new Date().toISOString().split("T")[0];

  // ------------------------------
  // GET CLUSTERS
  // ------------------------------
  // Discover clusters using the Helios management endpoint, not direct cluster IPs.
  // A discovery failure is reported explicitly rather than returning a false success.
  const discovery = await requestJson(`${baseUrl}/v2/mcm/cluster-mgmt/info`, headers);
  const cluData = discovery.data;
  const clusters = Array.isArray(cluData) ? cluData :
    Array.isArray(cluData?.cohesityClusters) ? cluData.cohesityClusters :
    Array.isArray(cluData?.data) ? cluData.data :
    (cluData?.clusterId || cluData?.id) ? [cluData] : null;

  if (!discovery.ok || !clusters || clusters.length === 0) {
    const reason = !discovery.ok ? discovery.reason :
      !clusters ? "Unexpected cluster inventory response" : "No clusters returned from Helios";
    const md = `## Cohesity Access Review (${today})\n\n---\n\n**MANUAL CHECK REQUIRED:** Cluster inventory: ${reason}.\n\n` + await getHeliosPrincipalsReport();
    return {
      authMode,
      markdownTable: md,
      markdownEmail: md
    };
  }

  let all = [];
  let failed = [];
  // Count coverage by distinct cluster ID, including fully reviewed empty inventories.
  // Ignore repeated cluster IDs to avoid repeated API calls and duplicate results.
  const reviewedClusterIds = new Set();
  const seenClusterIds = new Set();

  // ------------------------------
  // FETCH USERS + GROUPS
  // ------------------------------
  for (const c of clusters) {
    const clusterName = c?.clusterName || c?.name || "Unknown";
    const clusterId = c?.clusterId ?? c?.id;

    if (clusterId === null || clusterId === undefined || String(clusterId).trim() === "") {
      failed.push({
        Cluster: clusterName,
        Reason: "Skipped: Missing ClusterId"
      });
      continue;
    }

    const clusterKey = String(clusterId);
    if (seenClusterIds.has(clusterKey)) continue;
    seenClusterIds.add(clusterKey);
    // Scope the GET requests to the selected cluster using the Helios access header.
    const h = {
      ...headers,
      accessClusterId: clusterKey
    };

    const users = await getInventory(`${baseUrl}/irisservices/api/v1/public/users`, h, "users");
    const groups = await getInventory(`${baseUrl}/irisservices/api/v1/public/groups`, h, "groups");

    // Both endpoints must return recognized, valid inventories, including empty arrays.
    // Status definitions: Failed = neither inventory is valid;
    // Incomplete = one inventory is valid; Skipped = no usable cluster ID.
    // Only both successful inventories qualify for the reviewed count.
    if (!users.ok || !groups.ok) {
      const status = !users.ok && !groups.ok ? "Failed" : "Incomplete";
      const reasons = [];
      if (!users.ok) reasons.push("Users API: " + users.reason);
      if (!groups.ok) reasons.push("Groups API: " + groups.reason);
      failed.push({
        Cluster: clusterName,
        Reason: status + ": " + reasons.join("; ")
      });
      // Do not include partial inventories in the reviewed counts or principal tables.
      continue;
    }
    reviewedClusterIds.add(clusterKey);

    // Collect returned user identities, domains and assigned role labels.
    for (const u of users.items) {
      const name = principalName(u, "users");
      if (!name) continue;

      all.push({
        cluster: clusterName,
        type: "User",
        name,
        domain: u.domain || u.domainName || "",
        roles: getRoles(u.roles)
      });
    }

    // Collect group assignments only; do not enumerate individual group members.
    for (const g of groups.items) {
      const name = principalName(g, "groups");
      if (!name) continue;

      all.push({
        cluster: clusterName,
        type: "Group",
        name,
        domain: g.domain || g.domainName || "",
        roles: getRoles(g.roles)
      });
    }
  }

  // ------------------------------
  // CONSOLIDATION
  // ------------------------------
  // Consolidate matching Name + Domain + Roles across clusters.
  // The same name/domain with different role assignments has separate rows.
  const usersCon = groupBy(
    all.filter(x => x.type === "User"),
    ["name", "domain", "roles"]
  ).map(g => ({
    Name: g[0].name,
    Domain: g[0].domain,
    Roles: g[0].roles,
    Clusters: [...new Set(g.map(x => x.cluster))].join(", ")
  }));

  const groupsCon = groupBy(
    all.filter(x => x.type === "Group"),
    ["name", "domain", "roles"]
  ).map(g => ({
    Name: g[0].name,
    Domain: g[0].domain,
    Roles: g[0].roles,
    Clusters: [...new Set(g.map(x => x.cluster))].join(", ")
  }));

  // FIX: remap raw rows for cluster-wise mixed-case table headers
  const clusterWiseRows = all
    .slice()
    .sort((a, b) =>
      String(a.cluster).localeCompare(String(b.cluster)) ||
      String(a.type).localeCompare(String(b.type)) ||
      String(a.name).localeCompare(String(b.name))
    )
    .map(r => ({
      Cluster: r.cluster,
      Type: r.type,
      Name: r.name,
      Domain: r.domain,
      Roles: r.roles
    }));

  // ------------------------------
  // SUMMARY
  // ------------------------------
  // Summary scope is fully reviewed clusters only; Helios principals are separate.
  // "Unique" user/group counts reflect the consolidated name/domain/roles tuples.
  const successfulClusters = reviewedClusterIds.size;
  const failedClusterCount = failed.length;

  const clusterWiseUserCount = all.filter(x => x.type === "User").length;
  const clusterWiseGroupCount = all.filter(x => x.type === "Group").length;

  const uniqueUserCount = usersCon.length;
  const uniqueGroupCount = groupsCon.length;
  const totalUniquePrincipals = uniqueUserCount + uniqueGroupCount;

  const uniqueRoles = [...new Set(
    all.flatMap(x => (x.roles || "").split(","))
      .map(x => x.trim())
      // Exclude the display-only placeholder from the number of distinct roles.
      .filter(x => x && x.toUpperCase() !== "N/A")
  )];

  const uniqueRoleCount = uniqueRoles.length;

  const reviewStatement =
    `Reviewed ${uniqueUserCount} unique users, ${uniqueGroupCount} unique groups, and ${uniqueRoleCount} unique roles across ${successfulClusters} successfully queried clusters.`;

  // ------------------------------
  // MARKDOWN BUILD
  // ------------------------------
  // Preserve the horizontal summary and list exceptions immediately beneath it.
  // Consolidated and cluster-wise tables follow, then the separate Helios section.
  let md = `## Cohesity Access Review (${today})\n\n`;

  md += `---\n\n`;

  md += `### Review Summary\n\n`;
  md += mdTable(
    [
      "Successful Clusters Reviewed",
      "Failed Or Skipped Clusters",
      "Cluster-Wise Users Reviewed",
      "Cluster-Wise Groups Reviewed",
      "Unique Users Reviewed",
      "Unique Groups Reviewed",
      "Total Unique Principals",
      "Unique Roles Reviewed"
    ],
    [{
      "Successful Clusters Reviewed": successfulClusters,
      "Failed Or Skipped Clusters": failedClusterCount,
      "Cluster-Wise Users Reviewed": clusterWiseUserCount,
      "Cluster-Wise Groups Reviewed": clusterWiseGroupCount,
      "Unique Users Reviewed": uniqueUserCount,
      "Unique Groups Reviewed": uniqueGroupCount,
      "Total Unique Principals": totalUniquePrincipals,
      "Unique Roles Reviewed": uniqueRoleCount
    }]
  ) + "\n\n";

  if (failed.length > 0) {
    md += `---\n\n`;
    md += `### Failed Or Skipped Clusters\n\n`;
    md += mdTable(["Cluster", "Reason"], failed) + "\n\n";
  }

  md += `**Review Statement:**\n\n${reviewStatement}\n\n`;

  if (uniqueRoles.length > 0) {
    md += `**Role List:** ${uniqueRoles.join(", ")}\n\n`;
  }

  md += `---\n\n`;

  md += `### Consolidated Users\n\n`;
  md += mdTable(["Name", "Domain", "Roles", "Clusters"], usersCon) + "\n\n";

  md += `### Consolidated Groups\n\n`;
  md += mdTable(["Name", "Domain", "Roles", "Clusters"], groupsCon) + "\n\n";

  md += `---\n\n`;

  md += `### Cluster-Wise Users And Groups\n\n`;
  md += mdTable(["Cluster", "Type", "Name", "Domain", "Roles"], clusterWiseRows) + "\n\n";

  md += `---\n\n`;
  md += await getHeliosPrincipalsReport();



  // Return identical Markdown outputs for existing downstream report/email steps.
  // Authentication mode is descriptive only; the secret itself is never returned.
  return {
    authMode,
    markdownTable: md,
    markdownEmail: md
  };
}
