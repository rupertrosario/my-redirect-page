// Cohesity Helios – Backup Failures (All Environments, per Protection Group)
// Only FAILED runs with NO later successful backup (per RunType),
// and includes Host + ObjectName (object-level) similar to your PowerShell script.
//
// Output:
// {
//   authMode: "vault-name" | "vault-id" | "manual",
//   count: <number>,
//   failures: [ { ... } ],
//   clusterWarningCount: <number>,
//   clusterWarnings: [ { Cluster, Message, Detail } ],
//   incidentText_create: "<plain text, NO FailedMessage>",
//   incidentText_update: "<plain text, WITH FailedMessage>",
//   Table: "<markdown string including intro + table (NO Environment col, FULL Message)>",
//   Email: "<Table>",
//   markdownTable: "<Table>",
//   markdownEmail: "<Table>"
// }

import { credentialVaultClient } from "@dynatrace-sdk/client-classic-environment-v2";

export default async function () {
  const baseUrl = "https://helios.cohesity.com";
  const startedAt = Date.now();

  // ------------------------------
  // 1) Credential vault: name -> id -> manual
  // ------------------------------
  const vaultName = "Cohesity_API_Key";
  const vaultId   = "REPLACE_WITH_PRODUCTION_VAULT_ID"; // Set only if vault-name lookup fails.

  let apiKey   = null;
  let authMode = "vault-name";

  async function getKeyByName(name) {
    const all = await credentialVaultClient.getCredentials();
    const found = all.credentials.find(function (c) { return c.name === name; });
    if (!found) return null;
    const detail = await credentialVaultClient.getCredentialsDetails({ id: found.id });
    console.log("✓ Helios key from vault (name): " + found.name);
    return (detail && (detail.token || detail.password)) || null;
  }

  try {
    apiKey = await getKeyByName(vaultName);
    if (!apiKey) throw new Error("not-found");
  } catch (e) {
    try {
      const detail = await credentialVaultClient.getCredentialsDetails({ id: vaultId });
      apiKey       = (detail && (detail.token || detail.password)) || null;
      authMode     = "vault-id";
      console.log("✓ Helios key from vault (id): " + (detail && detail.name ? detail.name : vaultId));
    } catch (e2) {
      throw new Error("No Helios API key available from vault.");
    }
  }

  if (!apiKey) throw new Error("No Helios API key available (vault + manual failed).");

  const commonHeaders = { accept: "application/json", apiKey: apiKey };

  // ------------------------------
  // 2) Helpers (GET-only)
  // ------------------------------
  const REQUEST_TIMEOUT_MS = 90000;
  const MAX_REQUEST_MS = 15000;
  const CLUSTER_CONCURRENCY = 4;
  const deadline = startedAt + 105000;
  const clusterWarnings = [];
  const clusterWarningKeys = new Set();

  function addClusterWarning(clusterName, detail) {
    const name = String(clusterName || "Unknown cluster").trim() || "Unknown cluster";
    if (clusterWarningKeys.has(name)) return;

    clusterWarningKeys.add(name);
    clusterWarnings.push({
      Cluster: name,
      Message: "Cluster was not fully queried during this workflow run; outage is not confirmed. Manually check backup failures.",
      Detail: detail ? String(detail).replace(/[\r\n]+/g, " ").trim() : ""
    });
  }

  function reason(e) { return e && e.message ? e.message : String(e); }
  function blockCluster(state, detail) {
    state.blocked = true;
    state.reason = detail;
    addClusterWarning(state.name, detail);
    console.log("Remaining queries skipped: " + state.name + ": " + detail);
  }

  const RETRY_DELAY_MS = 2000;
  const TRANSIENT_HTTP = new Set([502, 503, 504]);

  function requestError(message, kind, retryAfterMs) {
    const error = new Error(message);
    error.kind = kind;
    error.retryAfterMs = retryAfterMs || 0;
    return error;
  }

  function retryAfterMs(response) {
    const value = response.headers && response.headers.get("Retry-After");
    if (!value) return 0;
    if (/^\d+$/.test(value.trim())) return Number(value.trim()) * 1000;
    const when = Date.parse(value);
    return Number.isFinite(when) ? Math.max(0, when - Date.now()) : 0;
  }

  async function getJsonOnce(url, headers) {
    const remaining = deadline - Date.now();
    if (remaining <= 0) throw requestError("Collection budget exhausted", "budget");
    const requestLimit = Math.min(REQUEST_TIMEOUT_MS, MAX_REQUEST_MS);
    const timeout = Math.min(requestLimit, remaining);
    const controller = new AbortController();
    const timeoutId = setTimeout(() => controller.abort(), timeout);
    const timeoutKind = remaining < requestLimit ? "budget" : "connectivity";
    try {
      let resp;
      try {
        resp = await fetch(url, { method: "GET", headers, signal: controller.signal });
      } catch (e) {
        throw requestError("GET transport/timeout failure: " + reason(e),
          controller.signal.aborted ? timeoutKind : "connectivity");
      }
      if (!resp.ok) {
        const delay = retryAfterMs(resp);
        const kind = resp.status === 429 ? "rate-limit" :
          (TRANSIENT_HTTP.has(resp.status) ? "connectivity" : "http");
        if (resp.body && typeof resp.body.cancel === "function") {
          try { await resp.body.cancel(); } catch (_) {}
        }
        throw requestError("GET " + url + " -> HTTP " + resp.status, kind, delay);
      }
      try { return await resp.json(); }
      catch (e) {
        if (controller.signal.aborted) throw requestError("GET response timeout", timeoutKind);
        throw e;
      }
    } finally { clearTimeout(timeoutId); }
  }

  async function getJson(url, headers, state) {
    if (state && state.blocked) throw new Error("Remaining cluster queries suspended");
    let firstError;
    try {
      return await getJsonOnce(url, headers);
    } catch (e) {
      firstError = e;
      if (e.kind !== "connectivity" && e.kind !== "rate-limit") throw e;
    }
    // Retry only on transient errors. Healthy requests incur no extra API calls.
    const delay = Math.max(RETRY_DELAY_MS, firstError.retryAfterMs || 0);
    if (deadline - Date.now() <= delay) {
      if (state) blockCluster(state, "Remaining queries skipped: " +
        (firstError.kind === "rate-limit" ? "Helios rate limited; Retry-After exceeds remaining budget" :
          "Insufficient time for connectivity retry") + ". Cluster availability not established.");
      throw requestError("Retry skipped: workflow time budget", "budget");
    }
    console.log("Transient GET failure; retrying once in " + delay + " ms: " + reason(firstError));
    await new Promise(resolve => setTimeout(resolve, delay));
    try {
      return await getJsonOnce(url, headers);
    } catch (secondError) {
      if (state && firstError.kind === "connectivity" && secondError.kind === "connectivity") {
        blockCluster(state, "Two connectivity attempts failed: " + reason(secondError) +
          ". Remaining queries suspended for this execution; cluster outage not confirmed.");
      } else if (state && secondError.kind === "rate-limit") {
        // Do not hammer Helios or label a rate-limited cluster unavailable.
        blockCluster(state, "Helios rate limited after retry; remaining queries suspended. Cluster outage not confirmed.");
      }
      throw secondError;
    }
  }

  // Time in US Eastern (ET) WITHOUT appending EST/EDT in the value
  function usecsToDateString(usecs) {
    if (!usecs) return null;
    var ms = Number(usecs) / 1000; // microseconds -> ms
    if (!Number.isFinite(ms)) return null;

    return new Date(ms).toLocaleString("en-US", {
      timeZone: "America/New_York",
      year: "numeric",
      month: "2-digit",
      day: "2-digit",
      hour: "2-digit",
      minute: "2-digit",
      second: "2-digit",
      hour12: false
    });
  }

  function cleanMessage(msg) {
    if (msg == null) return "";
    if (Array.isArray(msg)) msg = msg.join(" | ");
    msg = String(msg);
    return msg
      .replace(/[\r\n]+/g, " ")
      .replace(/,/g, " ")
      .replace(/"/g, "'")
      .trim();
  }

  function buildQuery(params) {
    const usp = new URLSearchParams();
    for (const k in params) {
      if (!Object.prototype.hasOwnProperty.call(params, k)) continue;
      const v = params[k];
      if (v === undefined || v === null) continue;
      if (Array.isArray(v)) v.forEach(function (val) { usp.append(k, String(val)); });
      else usp.append(k, String(v));
    }
    return usp.toString();
  }

  function toInfoArray(localBackupInfo) {
    if (!localBackupInfo) return [];
    if (Array.isArray(localBackupInfo)) return localBackupInfo;
    return [localBackupInfo];
  }

  // Environment maps (kept for incident text + failures array)
  const ENV_LABELS = {
    kOracle:        "Oracle",
    kSQL:           "SQL",
    kPhysical:      "Physical",
    kGenericNas:    "NAS",
    kIsilon:        "NAS",
    kHyperV:        "HyperV",
    kAcropolis:     "Acropolis",
    kRemoteAdapter: "RemoteAdapter"
  };

  const ENV_OBJECT_TYPES = {
    kOracle:        "kDatabase",
    kSQL:           "kDatabase",
    kPhysical:      "kHost",
    kGenericNas:    "kHost",
    kIsilon:        "kHost",
    kHyperV:        "kVirtualMachine",
    kAcropolis:     "kVirtualMachine",
    kRemoteAdapter: "kRemoteAdapter"
  };

  const ENV_FILTERS = {
    kOracle:        ["kOracle"],
    kSQL:           ["kSQL"],
    kPhysical:      ["kPhysical"],
    kGenericNas:    ["kGenericNas", "kIsilon"],
    kIsilon:        ["kIsilon", "kGenericNas"],
    kHyperV:        ["kHyperV"],
    kAcropolis:     ["kAcropolis"],
    kRemoteAdapter: ["kRemoteAdapter"]
  };

  function getEnvCode(pg) {
    let envRaw = pg.environment;
    if (!envRaw && Array.isArray(pg.environmentTypes) && pg.environmentTypes.length > 0) {
      envRaw = pg.environmentTypes[0];
    }
    return envRaw || null;
  }

  function mapEnvironmentLabel(envCode) {
    if (!envCode) return "Unknown";
    return ENV_LABELS[envCode] || envCode;
  }

  function isFailedStatus(status) { return status === "Failed"; }
  function isSuccessStatus(status) { return status === "Succeeded" || status === "SucceededWithWarning"; }

  // RemoteAdapter: extract host + DB name
  function extractRemoteAdapterInfo(pg) {
    var raHost = null;
    var raDB   = null;

    var ra = pg.remoteAdapterParams || {};
    var hosts = ra.hosts || ra.host || ra.hostList || null;
    var firstHost = null;

    if (Array.isArray(hosts) && hosts.length > 0) firstHost = hosts[0];
    else if (hosts && typeof hosts === "object") firstHost = hosts;

    if (firstHost) {
      raHost = firstHost.hostname || firstHost.hostName || firstHost.name || null;

      var inc =
        firstHost.incrementalBackupScript ||
        firstHost.backupScript ||
        ra.incrementalBackupScript ||
        ra.backupScript ||
        {};

      var args = inc.params || inc.arguments || inc.args || null;
      if (Array.isArray(args)) args = args.join(" ");
      if (typeof args === "string") {
        var m = args.match(/-o\s+(\S+)/i);
        if (m) raDB = m[1];
      }
    }

    return { raHost: raHost, raDB: raDB };
  }

  // ------------------------------
  // 3) Per-PG collector
  // ------------------------------
  async function collectPgFailure(clusterName, headers, pg, state) {
    const pgId       = pg.id;
    const pgName     = pg.name || "Unknown PG";
    const envCode    = getEnvCode(pg);
    const envLbl     = mapEnvironmentLabel(envCode);
    const targetType = ENV_OBJECT_TYPES[envCode] || null;
    const envFilter  = ENV_FILTERS[envCode] || null;
    const parentHostNeeded = (envCode === "kOracle" || envCode === "kSQL");

    var raHost = null;
    var raDB   = null;
    if (envCode === "kRemoteAdapter") {
      var raInfo = extractRemoteAdapterInfo(pg);
      raHost = raInfo.raHost;
      raDB   = raInfo.raDB;
    }

    const runQuery = buildQuery({
      numRuns: 30,
      excludeNonRestorableRuns: false,
      includeObjectDetails: false
    });

    let runData;
    try {
      runData = await getJson(
        baseUrl + "/v2/data-protect/protection-groups/" + encodeURIComponent(pgId) + "/runs?" + runQuery,
        headers, state
      );
      if (!Array.isArray(runData.runs)) throw new Error("Unexpected run-list response");
    } catch (e) {
      addClusterWarning(clusterName, "Protection Group " + pgName + ": " + (e && e.message ? e.message : String(e)));
      return [];
    }

    const runs = runData.runs || [];
    if (!runs.length) {
      state.emptyRunPgs++;
      return [];
    }

    const records = [];
    for (let i = 0; i < runs.length; i++) {
      const run = runs[i];
      const infos = toInfoArray(run.localBackupInfo);
      if (!infos.length) continue;
      const info = infos[0];

      const status     = info.status || "Unknown";
      const runType    = info.runType || "";
      const startUsecs = info.startTimeUsecs || 0;
      const endUsecs   = info.endTimeUsecs || 0;

      records.push({
        status:       status,
        runType:      runType,
        startUsecs:   startUsecs,
        endUsecs:     endUsecs,
        startTimeStr: usecsToDateString(startUsecs),
        endTimeStr:   usecsToDateString(endUsecs),
        message:      cleanMessage(info.messages),
        run:          run
      });
    }

    if (!records.length) return [];

    // Group by RunType
    const byType = {};
    for (let i = 0; i < records.length; i++) {
      const rec = records[i];
      const key = rec.runType || "UNKNOWN";
      if (!byType[key]) byType[key] = [];
      byType[key].push(rec);
    }

    const typeKeys = Object.keys(byType);
    const out = [];

    for (let t = 0; t < typeKeys.length; t++) {
      const rType = typeKeys[t];
      const rows  = byType[rType];
      if (!rows.length) continue;

      rows.sort(function (a, b) { return (a.endUsecs || 0) - (b.endUsecs || 0); });

      let latestFailed = null;
      for (let i = rows.length - 1; i >= 0; i--) {
        if (isFailedStatus(rows[i].status)) { latestFailed = rows[i]; break; }
      }
      if (!latestFailed) continue;

      const failEnd = latestFailed.endUsecs || 0;

      let hasLaterSuccess = false;
      for (let i = 0; i < rows.length; i++) {
        const r = rows[i];
        if (!isSuccessStatus(r.status)) continue;
        if ((r.startUsecs || 0) > failEnd) { hasLaterSuccess = true; break; }
      }
      if (hasLaterSuccess) continue;

      // RemoteAdapter: PG-level row
      if (envCode === "kRemoteAdapter") {
        out.push({
          Environment:     envLbl,
          Cluster:         clusterName,
          ProtectionGroup: pgName,
          RunType:         rType,
          StartTime:       latestFailed.startTimeStr,
          EndTime:         latestFailed.endTimeStr,
          Status:          latestFailed.status,
          Host:            raHost,
          ObjectName:      raDB || raHost || "Unknown RemoteAdapter",
          FailedMessage:   latestFailed.message,
          StartTimeUsecs:  latestFailed.startUsecs,
          EndTimeUsecs:    latestFailed.endUsecs
        });
        continue;
      }

      // Expand objects
      // Fetch object details for the selected unresolved failed run only.
      let runObj = null;
      const runId = String(latestFailed.run.id || latestFailed.run.runId || "");
      if (!/^\d+:\d+$/.test(runId)) {
        addClusterWarning(clusterName, "PG " + pgName + ": missing/invalid run ID; PG-level failure only");
      } else if (!state.blocked && Date.now() < deadline) {
        try {
          runObj = await getJson(baseUrl + "/v2/data-protect/protection-groups/" +
            encodeURIComponent(pgId) + "/runs/" + encodeURIComponent(runId) +
            "?includeObjectDetails=true", headers, state);
          if (!runObj || !Array.isArray(runObj.objects)) addClusterWarning(clusterName, "PG " + pgName + ": object details absent");
        } catch (e) {
          addClusterWarning(clusterName, "PG " + pgName + ": object details incomplete: " + reason(e));
        }
      } else {
        addClusterWarning(clusterName, "PG " + pgName + ": object-details request skipped");
      }
      const objects = runObj && Array.isArray(runObj.objects) ? runObj.objects : [];

      if (!objects.length) {
        out.push({
          Environment:     envLbl,
          Cluster:         clusterName,
          ProtectionGroup: pgName,
          RunType:         rType,
          StartTime:       latestFailed.startTimeStr,
          EndTime:         latestFailed.endTimeStr,
          Status:          latestFailed.status,
          Host:            null,
          ObjectName:      null,
          FailedMessage:   latestFailed.message,
          StartTimeUsecs:  latestFailed.startUsecs,
          EndTimeUsecs:    latestFailed.endUsecs
        });
        continue;
      }

      // id -> name map for parent-host resolution
      const idToName = {};
      for (let oi = 0; oi < objects.length; oi++) {
        const ob  = objects[oi];
        const obj = ob && ob.object ? ob.object : null;
        if (obj && obj.id != null && obj.name) idToName[String(obj.id)] = obj.name;
      }

      const envSet         = envFilter;
      const hasTargetType  = !!targetType;
      const rowsForRunType = [];

      // Host-level rows for Oracle/SQL
      if (parentHostNeeded) {
        for (let oi = 0; oi < objects.length; oi++) {
          const ob  = objects[oi];
          const obj = ob && ob.object ? ob.object : {};
          const isHostObj = (obj.objectType === "kHost") || (obj.environment === "kPhysical");
          if (!isHostObj) continue;

          const lsi            = ob.localSnapshotInfo || {};
          const failedAttempts = lsi.failedAttempts || [];
          if (!failedAttempts.length) continue;

          let msgCombined = "";
          for (let fi = 0; fi < failedAttempts.length; fi++) {
            const part = cleanMessage(failedAttempts[fi] && failedAttempts[fi].message);
            if (!part) continue;
            msgCombined = msgCombined ? (msgCombined + " | " + part) : part;
          }
          if (!msgCombined) continue;

          rowsForRunType.push({
            Environment:     envLbl,
            Cluster:         clusterName,
            ProtectionGroup: pgName,
            RunType:         rType,
            StartTime:       latestFailed.startTimeStr,
            EndTime:         latestFailed.endTimeStr,
            Status:          latestFailed.status,
            Host:            obj.name || null,
            ObjectName:      "No DBs Found (Host-Level Failure)",
            FailedMessage:   msgCombined,
            StartTimeUsecs:  latestFailed.startUsecs,
            EndTimeUsecs:    latestFailed.endUsecs
          });
        }
      }

      // Object-level rows
      for (let oi = 0; oi < objects.length; oi++) {
        const ob  = objects[oi];
        const obj = ob && ob.object ? ob.object : {};

        if (hasTargetType && obj.objectType !== targetType) continue;
        if (envSet && obj.environment && envSet.indexOf(obj.environment) === -1) continue;

        const lsi            = ob.localSnapshotInfo || {};
        const failedAttempts = lsi.failedAttempts || [];
        if (!failedAttempts.length) continue;

        let msgCombined = "";
        for (let fi = 0; fi < failedAttempts.length; fi++) {
          const part = cleanMessage(failedAttempts[fi] && failedAttempts[fi].message);
          if (!part) continue;
          msgCombined = msgCombined ? (msgCombined + " | " + part) : part;
        }
        if (!msgCombined) continue;

        let hostName = null;
        if (parentHostNeeded && obj.sourceId != null) {
          const sid = String(obj.sourceId);
          if (idToName[sid]) hostName = idToName[sid];
        }

        rowsForRunType.push({
          Environment:     envLbl,
          Cluster:         clusterName,
          ProtectionGroup: pgName,
          RunType:         rType,
          StartTime:       latestFailed.startTimeStr,
          EndTime:         latestFailed.endTimeStr,
          Status:          latestFailed.status,
          Host:            hostName,
          ObjectName:      obj.name || null,
          FailedMessage:   msgCombined,
          StartTimeUsecs:  latestFailed.startUsecs,
          EndTimeUsecs:    latestFailed.endUsecs
        });
      }

      if (rowsForRunType.length === 0) {
        out.push({
          Environment:     envLbl,
          Cluster:         clusterName,
          ProtectionGroup: pgName,
          RunType:         rType,
          StartTime:       latestFailed.startTimeStr,
          EndTime:         latestFailed.endTimeStr,
          Status:          latestFailed.status,
          Host:            null,
          ObjectName:      null,
          FailedMessage:   latestFailed.message,
          StartTimeUsecs:  latestFailed.startUsecs,
          EndTimeUsecs:    latestFailed.endUsecs
        });
      } else {
        for (let i = 0; i < rowsForRunType.length; i++) out.push(rowsForRunType[i]);
      }
    }

    return out;
  }

  // ------------------------------
  // 4) Per-cluster collector
  // ------------------------------
  function clusterLabel(c) {
    return c.name || c.clusterName || c.displayName || ("Unknown-" + c.clusterId);
  }
  // A successful, structurally empty inventory can omit protectionGroups.
  // An empty response is not interchangeable with an arbitrary error envelope.
  function getInventoryGroups(data) {
    if (!data || typeof data !== "object" || Array.isArray(data)) {
      throw new Error("Unexpected PG response: non-object payload");
    }
    const keys = Object.keys(data);
    const hasError = keys.some(k => /^(error|errors|errorCode|errorMessage|message)$/i.test(k) && data[k] != null && data[k] !== "");
    if (hasError) throw new Error("Unexpected PG response: error envelope");
    if (Array.isArray(data.protectionGroups)) return data.protectionGroups;
    // Keep the original empty-inventory behavior for {} and null/omitted arrays,
    // but only for known empty shapes with no continuation token or unknown fields.
    const emptyShape = keys.every(k => k === "protectionGroups" || k === "paginationCookie") &&
      data.protectionGroups == null && !data.paginationCookie;
    if (emptyShape) return [];
    throw new Error("Unexpected PG response: keys=" + keys.slice(0, 20).join(", "));
  }

  async function collectClusterFailures(cluster) {
    const clusterName = clusterLabel(cluster);
    const state = { name: clusterName, blocked: false, reason: "", emptyRunPgs: 0 };
    const allRows = [];
    if (cluster.clusterId == null || Date.now() >= deadline) {
      addClusterWarning(clusterName, "Missing cluster ID or collection budget exhausted; cluster not checked.");
      return allRows;
    }
    const headers = { accept: "application/json", apiKey, accessClusterId: String(cluster.clusterId) };
    const pgQuery = buildQuery({ isDeleted: false, isPaused: false, isActive: true });
    let pgData, pgs;
    // The scoped PG list is the availability check.
    try {
      pgData = await getJson(baseUrl + "/v2/data-protect/protection-groups?" + pgQuery, headers, state);
      pgs = getInventoryGroups(pgData);
    } catch (e) {
      if (!state.blocked) addClusterWarning(clusterName, "PG inventory could not be obtained: " + reason(e) + ". Availability not established.");
      return allRows;
    }
    const hasMorePgPages = !!pgData.paginationCookie;
    if (hasMorePgPages) {
      addClusterWarning(clusterName, "PG inventory has a continuation token; complete inventory was not checked.");
    }
    if (!pgs.length) {
      if (!hasMorePgPages) console.log("No active, unpaused Protection Groups returned: " + clusterName);
      return allRows;
    }
    console.log("Checking " + clusterName + ": " + pgs.length + " Protection Groups");
    for (const pg of pgs) {
      if (state.blocked || Date.now() >= deadline) {
        addClusterWarning(clusterName, state.reason || "Time budget exhausted; remaining PGs skipped");
        break;
      }
      try {
        const rows = await collectPgFailure(clusterName, headers, pg, state);
        for (const row of rows) allRows.push(row);
      } catch (e) {
        addClusterWarning(clusterName, "PG " + pg.name + ": " + reason(e));
      }
    }
    // A cluster-level no-runs result requires every eligible PG to return zero runs.
    // A single empty or failed PG cannot classify the cluster as having no backups.
    if (!hasMorePgPages && !state.blocked && state.emptyRunPgs === pgs.length) {
      console.log("No backup runs returned across all " + pgs.length + " Protection Groups: " + clusterName);
    }
    return allRows;
  }

  async function collectAllFailures() {
    let clusterData;
    try {
      clusterData = await getJson(baseUrl + "/v2/mcm/cluster-mgmt/info", commonHeaders);
      if (!Array.isArray(clusterData.cohesityClusters)) throw new Error("Unexpected cluster list");
    } catch (e) {
      addClusterWarning("ALL CLUSTERS", reason(e));
      return [];
    }
    const clusters = clusterData.cohesityClusters;
    if (!clusters.length) {
      addClusterWarning("ALL CLUSTERS", "Helios returned no clusters; verify inventory");
      return [];
    }
    let next = 0;
    const allRows = [];
    async function worker() {
      while (next < clusters.length) {
        const cluster = clusters[next++];
        try {
          const rows = await collectClusterFailures(cluster);
          for (const row of rows) allRows.push(row);
        } catch (e) {
          addClusterWarning(clusterLabel(cluster), reason(e));
        }
      }
    }
    // Four workers maximum, one GET at a time per worker.
    await Promise.all(Array.from({ length: Math.min(CLUSTER_CONCURRENCY, clusters.length) }, worker));
    allRows.sort((a, b) => (b.EndTimeUsecs || 0) - (a.EndTimeUsecs || 0));
    return allRows;
  }

  function appendManualCheckWarning(lines) {
    if (!clusterWarnings.length) return;
    lines.push("MANUAL CHECK REQUIRE");
    for (const warning of clusterWarnings) {
      lines.push("- " + warning.Cluster);
    }
    lines.push("");
  }

  function toWarning() {
    if (!clusterWarnings.length) return "";
    const lines = ["> ⚠️ **MANUAL CHECK REQUIRE**"];
    for (const warning of clusterWarnings) {
      const clusterName = String(warning.Cluster || "Unknown cluster").replace(/\|/g, " ");
      lines.push("> - **" + clusterName + "**");
    }
    return lines.join("\n");
  }

  // ------------------------------
  // 6) Incident text (create/update)
  // ------------------------------
  function toIncidentTextCreate(rows) {
    if ((!rows || rows.length === 0) && clusterWarnings.length === 0) {
      return "✅ No FAILED backup runs without a later successful run.";
    }

    const lines = [];
    appendManualCheckWarning(lines);

    if (!rows || rows.length === 0) {
      lines.push("No FAILED backup runs were returned from the clusters that were successfully checked.");
      return lines.join("\n");
    }

    lines.push("=== Backup Failures Without a Later Successful Run ===");
    lines.push("");
    lines.push("Count: " + rows.length);
    lines.push("");

    for (let i = 0; i < rows.length; i++) {
      const r = rows[i];
      lines.push(
        `#${i + 1} [${r.Environment}] Cluster=${r.Cluster} | PG=${r.ProtectionGroup} | RunType=${r.RunType} | ` +
        `Host=${r.Host || "-"} | Obj=${r.ObjectName || "-"} | Start(ET)=${r.StartTime || "-"} | End(ET)=${r.EndTime || "-"}`
      );
    }
    return lines.join("\n");
  }

  function toIncidentTextUpdate(rows) {
    if ((!rows || rows.length === 0) && clusterWarnings.length === 0) {
      return "✅ No FAILED backup runs without a later successful run.";
    }

    const lines = [];
    appendManualCheckWarning(lines);

    if (!rows || rows.length === 0) {
      lines.push("No FAILED backup runs were returned from the clusters that were successfully checked.");
      return lines.join("\n");
    }

    lines.push("=== Backup Failures Without a Later Successful Run ===");
    lines.push("");
    lines.push("Count: " + rows.length);
    lines.push("");

    for (let i = 0; i < rows.length; i++) {
      const r = rows[i];
      lines.push(
        `#${i + 1} [${r.Environment}] Cluster=${r.Cluster} | PG=${r.ProtectionGroup} | RunType=${r.RunType} | ` +
        `Host=${r.Host || "-"} | Obj=${r.ObjectName || "-"} | Start(ET)=${r.StartTime || "-"} | End(ET)=${r.EndTime || "-"}`
      );
      if (r.FailedMessage) lines.push("    Message: " + String(r.FailedMessage));
      lines.push("");
    }
    return lines.join("\n");
  }

  // ------------------------------
  // 7) Email markdown table (NO Environment col, FULL Message)
  // ------------------------------
  function toTable(rows) {
    const warning = toWarning();

    if (!rows || rows.length === 0) {
      const noFailuresText = clusterWarnings.length
        ? "✅ No FAILED backup runs were returned from the clusters that were successfully checked."
        : "✅ No FAILED backup runs without a later successful run.";

      return warning ? warning + "\n\n" + noFailuresText : noFailuresText;
    }

    // Markdown tables break if cells contain '|'
    function safeCell(v) {
      if (v == null) return "";
      return String(v).replace(/\|/g, " ");
    }

    const headerLabels = [
      "Cluster",
      "ProtectionGroup",
      "Host",
      "ObjectName",
      "RunType",
      "StartTime ET",
      "EndTime ET",
      "Message"
    ];

    const headerRow = "| " + headerLabels.join(" | ") + " |";
    const separator = "| " + headerLabels.map(function () { return "---"; }).join(" | ") + " |";

    const bodyRows = rows.map(function (r) {
      const vals = [
        safeCell(r.Cluster),
        safeCell(r.ProtectionGroup),
        safeCell(r.Host),
        safeCell(r.ObjectName),
        safeCell(r.RunType),
        safeCell(r.StartTime),
        safeCell(r.EndTime),
        safeCell(r.FailedMessage)
      ];
      return "| " + vals.join(" | ") + " |";
    });

    const introLines = [
      "### Backup failures without a latest successful run",
      "",
      "_Scope: last 30 runs per Protection Group / RunType. Only **FAILED** runs that have **no later** Succeeded/SucceededWithWarning run are shown._",
      ""
    ];

    const report = introLines.join("\n") + "\n" + [headerRow, separator].concat(bodyRows).join("\n");
    return warning ? warning + "\n\n" + report : report;
  }

  // ------------------------------
  // 8) Run + return
  // ------------------------------
  const failures = await collectAllFailures();
  const Table = toTable(failures);

  return {
    authMode: authMode,
    count: failures.length,
    failures: failures,
    clusterWarningCount: clusterWarnings.length,
    clusterWarnings: clusterWarnings,
    incidentText_create: toIncidentTextCreate(failures),
    incidentText_update: toIncidentTextUpdate(failures),
    Table: Table,
    Email: Table,
    markdownTable: Table,
    markdownEmail: Table
  };
}
