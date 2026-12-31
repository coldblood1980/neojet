const NATIVE_HOST = "com.neojet.downloader";
const IPC_BASE = "http://127.0.0.1:19888";
const MENU_ID_LINK = "neojet-download-link";
const MENU_ID_YTDLP_PAGE = "neojet-ytdlp-parse-page";

const DEFAULT_SETTINGS = {
  enabled: true,
  autoStart: false,
  minSizeMb: 0,
  blacklist: [],
  schemaVersion: 5
};

const ALWAYS_INTERCEPT_EXTS = [
  "zip", "7z", "rar", "tar", "gz", "bz2", "xz", "tgz",
  "exe", "msi", "dmg", "pkg", "deb", "rpm", "apk", "iso", "img",
  "mp4", "mkv", "mp3", "flac", "pdf", "torrent"
];

function isSupportedTargetUrl(u) {
  if (!u || typeof u !== "string") return false;
  const lower = u.trim().toLowerCase();
  return (
    lower.startsWith("http://") ||
    lower.startsWith("https://") ||
    lower.startsWith("ftp://") ||
    lower.startsWith("ftps://") ||
    lower.startsWith("magnet:?") ||
    lower.startsWith("ed2k://")
  );
}

let cachedSettings = { ...DEFAULT_SETTINGS };
const handledDownloadIds = new Set();

function flashBadge(text, bgColor) {
  try {
    chrome.action.setBadgeBackgroundColor({ color: bgColor });
    chrome.action.setBadgeText({ text });
    setTimeout(() => {
      chrome.action.setBadgeText({ text: "" });
    }, 2500);
  } catch (_) {}
}

function normalizeBlacklist(raw) {
  if (!Array.isArray(raw)) return [];
  return raw
    .map((x) => (typeof x === "string" ? x.trim().toLowerCase() : ""))
    .filter((x) => x && !x.startsWith("#"));
}

function applyRemoteBrowserSettings(bs) {
  if (!bs || typeof bs !== "object") return;
  const next = {
    enabled: bs.enabled !== undefined ? Boolean(bs.enabled) : true,
    autoStart: Boolean(bs.auto_start),
    minSizeMb: Math.max(0, Number(bs.min_size_mb || 0)),
    blacklist: normalizeBlacklist(bs.blacklist),
    schemaVersion: 5
  };
  cachedSettings = next;
  chrome.storage.local.set(next).catch(() => {});
}

async function loadSettings() {
  try {
    const stored = await chrome.storage.local.get(DEFAULT_SETTINGS);
    if (!stored.schemaVersion || stored.schemaVersion < 5) {
      const migrated = {
        ...DEFAULT_SETTINGS,
        enabled: stored.enabled !== undefined ? Boolean(stored.enabled) : true,
        autoStart: Boolean(stored.autoStart),
        minSizeMb: Math.max(0, Number(stored.minSizeMb || 0)),
        blacklist: normalizeBlacklist(stored.blacklist),
        schemaVersion: 5
      };
      await chrome.storage.local.set(migrated);
      cachedSettings = migrated;
    } else {
      cachedSettings = {
        ...DEFAULT_SETTINGS,
        ...stored,
        blacklist: normalizeBlacklist(stored.blacklist)
      };
    }
  } catch (_) {}
}

function registerContextMenusSync() {
  chrome.contextMenus.removeAll(() => {
    void chrome.runtime.lastError;
    chrome.contextMenus.create(
      {
        id: MENU_ID_LINK,
        title: "使用 Neojet 多线程下载",
        contexts: ["link", "video", "audio", "selection"]
      },
      () => void chrome.runtime.lastError
    );
    chrome.contextMenus.create(
      {
        id: MENU_ID_YTDLP_PAGE,
        title: "使用 Neojet (yt-dlp) 解析当前网页视频",
        contexts: ["page", "frame"]
      },
      () => void chrome.runtime.lastError
    );
  });
}

loadSettings().then(() => {
  queryHostStatus().catch(() => {});
});

chrome.storage.onChanged.addListener((changes, area) => {
  if (area !== "local") return;
  for (const [k, v] of Object.entries(changes)) {
    cachedSettings[k] = v.newValue;
  }
});

chrome.runtime.onInstalled.addListener(() => {
  registerContextMenusSync();
  loadSettings();
});

// 1. 右键菜单：直链多线程下载 / 当前网页交由 yt-dlp 解析
chrome.contextMenus.onClicked.addListener((info, tab) => {
  if (info.menuItemId === MENU_ID_YTDLP_PAGE) {
    const pageUrl = info.pageUrl || (tab && tab.url) || "";
    if (!pageUrl.startsWith("http://") && !pageUrl.startsWith("https://")) {
      flashBadge("!", "#f59e0b");
      return;
    }
    const title = tab && tab.title ? tab.title.trim() : null;
    (async () => {
      const ok = await dispatchToNeojet({
        url: pageUrl,
        fileName: title,
        referer: pageUrl,
        autoStart: false,
        ytdlpExtract: true
      });
      flashBadge(ok ? "OK" : "ERR", ok ? "#10b981" : "#ef4444");
    })();
    return;
  }

  if (info.menuItemId !== MENU_ID_LINK) return;

  const candidate =
    info.linkUrl ||
    info.srcUrl ||
    (info.selectionText ? info.selectionText.trim() : "");

  if (!isSupportedTargetUrl(candidate)) {
    flashBadge("!", "#f59e0b");
    return;
  }

  const referer = info.pageUrl || (tab && tab.url) || "";
  (async () => {
    await queryHostStatus().catch(() => {});
    await loadSettings();
    const ok = await dispatchToNeojet({
      url: candidate,
      fileName: null,
      referer,
      autoStart: Boolean(cachedSettings.autoStart),
      ytdlpExtract: false
    });
    flashBadge(ok ? "OK" : "ERR", ok ? "#10b981" : "#ef4444");
  })();
});

// 2. 主拦截器：在浏览器完成 302 重定向并拿到真实文件名、落盘前挂起并移交 Neojet
chrome.downloads.onDeterminingFilename.addListener((item, suggest) => {
  if (!item || handledDownloadIds.has(item.id)) {
    return false;
  }

  const targetUrl = item.finalUrl || item.url || "";
  if (
    !targetUrl.startsWith("http://") &&
    !targetUrl.startsWith("https://") &&
    !targetUrl.startsWith("ftp://") &&
    !targetUrl.startsWith("ftps://")
  ) {
    return false;
  }

  if (!cachedSettings.enabled) {
    return false;
  }

  if (!shouldInterceptItem(item, targetUrl)) {
    return false;
  }

  markHandled(item.id);

  (async () => {
    try {
      await queryHostStatus().catch(() => {});
      const referer = await resolveReferer(item.referrer);
      if (!cachedSettings.enabled || !shouldInterceptItem(item, targetUrl, referer)) {
        try {
          suggest();
        } catch (_) {}
        return;
      }
      const baseName = extractBaseName(item.filename);
      const accepted = await dispatchToNeojet({
        url: targetUrl,
        fileName: baseName,
        referer,
        autoStart: Boolean(cachedSettings.autoStart),
        ytdlpExtract: false
      });

      if (accepted) {
        flashBadge("OK", "#10b981");
        chrome.downloads.cancel(item.id, () => {
          void chrome.runtime.lastError;
          chrome.downloads.erase({ id: item.id }, () => void chrome.runtime.lastError);
        });
      } else {
        try {
          suggest();
        } catch (_) {}
      }
    } catch (err) {
      console.warn("[Neojet] onDeterminingFilename 接管失败，回退浏览器下载:", err);
      try {
        suggest();
      } catch (_) {}
    }
  })();

  return true;
});

// 3. 后备拦截器
chrome.downloads.onCreated.addListener((item) => {
  if (!item || handledDownloadIds.has(item.id)) return;
  if (item.state && item.state !== "in_progress") return;

  setTimeout(() => {
    if (handledDownloadIds.has(item.id)) return;

    chrome.downloads.search({ id: item.id }, (results) => {
      void chrome.runtime.lastError;
      const latest = (results && results[0]) || item;
      if (!latest || latest.state === "interrupted") return;
      if (handledDownloadIds.has(latest.id)) return;

      const targetUrl = latest.finalUrl || latest.url || "";
      if (
        !targetUrl.startsWith("http://") &&
        !targetUrl.startsWith("https://") &&
        !targetUrl.startsWith("ftp://") &&
        !targetUrl.startsWith("ftps://")
      ) return;
      if (!cachedSettings.enabled) return;
      if (!shouldInterceptItem(latest, targetUrl)) return;

      markHandled(latest.id);
      chrome.downloads.pause(latest.id, () => void chrome.runtime.lastError);

      (async () => {
        await queryHostStatus().catch(() => {});
        const referer = await resolveReferer(latest.referrer);
        if (!cachedSettings.enabled || !shouldInterceptItem(latest, targetUrl, referer)) {
          chrome.downloads.resume(latest.id, () => void chrome.runtime.lastError);
          return;
        }
        const baseName = extractBaseName(latest.filename);
        const accepted = await dispatchToNeojet({
          url: targetUrl,
          fileName: baseName,
          referer,
          autoStart: Boolean(cachedSettings.autoStart),
          ytdlpExtract: false
        });

        if (accepted) {
          flashBadge("OK", "#10b981");
          chrome.downloads.cancel(latest.id, () => {
            void chrome.runtime.lastError;
            chrome.downloads.erase({ id: latest.id }, () => void chrome.runtime.lastError);
          });
        } else {
          chrome.downloads.resume(latest.id, () => void chrome.runtime.lastError);
        }
      })();
    });
  }, 350);
});

function wildcardGlobMatch(pattern, text) {
  let pi = 0;
  let ti = 0;
  let starIdx = -1;
  let matchIdx = 0;

  while (ti < text.length) {
    if (pi < pattern.length && (pattern[pi] === "?" || pattern[pi] === text[ti])) {
      pi++;
      ti++;
    } else if (pi < pattern.length && pattern[pi] === "*") {
      starIdx = pi;
      matchIdx = ti;
      pi++;
    } else if (starIdx !== -1) {
      pi = starIdx + 1;
      matchIdx++;
      ti = matchIdx;
    } else {
      return false;
    }
  }

  while (pi < pattern.length && pattern[pi] === "*") {
    pi++;
  }
  return pi === pattern.length;
}

function matchesBlacklistHost(ruleHost, urlHost, urlHostPort) {
  const r = ruleHost.trim().toLowerCase();
  if (!r) return false;
  const hasPort =
    (r.includes(":") && !r.startsWith("[")) ||
    (r.startsWith("[") && r.includes("]:"));
  const target = hasPort ? urlHostPort : urlHost;

  if (r.includes("*") || r.includes("?")) {
    if (r.startsWith("*.")) {
      const base = r.slice(2);
      if (urlHost === base) return true;
    }
    return wildcardGlobMatch(r, target);
  }
  if (r.startsWith(".")) {
    const base = r.slice(1);
    return urlHost === base || urlHost.endsWith(`.${base}`);
  }
  return target === r || (!hasPort && urlHost.endsWith(`.${r}`));
}

function isUrlMatchedByBlacklistRule(rawUrl, rawRule) {
  if (!rawUrl || typeof rawUrl !== "string") return false;
  const trimmedRule = (rawRule || "").trim().toLowerCase();
  if (!trimmedRule || trimmedRule.startsWith("#")) return false;

  let parsed;
  try {
    parsed = new URL(rawUrl.trim());
  } catch (_) {
    return false;
  }

  const host = (parsed.hostname || "").toLowerCase();
  if (!host) return false;
  const hostPort = parsed.port ? `${host}:${parsed.port}` : host;
  const path = (parsed.pathname || "/").toLowerCase();

  const normalizedRule = trimmedRule.replace(/^(https?|ftps?):\/\//, "").split(/[?#]/)[0];
  const slashIdx = normalizedRule.indexOf("/");
  const ruleHost = slashIdx >= 0 ? normalizedRule.slice(0, slashIdx) : normalizedRule;
  const rulePath = slashIdx >= 0 ? normalizedRule.slice(slashIdx) : "";

  if (!matchesBlacklistHost(ruleHost, host, hostPort)) {
    return false;
  }
  if (!rulePath || rulePath === "/") {
    return true;
  }
  if (rulePath.includes("*") || rulePath.includes("?")) {
    return wildcardGlobMatch(rulePath, path);
  }
  return path.startsWith(rulePath);
}

function isDownloadBlacklisted(candidateUrls, blacklist) {
  if (!Array.isArray(blacklist) || blacklist.length === 0) return false;
  for (const rawUrl of candidateUrls) {
    if (!rawUrl) continue;
    for (const rule of blacklist) {
      if (isUrlMatchedByBlacklistRule(rawUrl, rule)) {
        return true;
      }
    }
  }
  return false;
}

function shouldInterceptItem(item, targetUrl, extraReferer = "") {
  const candidates = [targetUrl, item.url, item.finalUrl, item.referrer, extraReferer];
  if (isDownloadBlacklisted(candidates, cachedSettings.blacklist)) {
    return false;
  }

  const minBytes = Math.max(0, Number(cachedSettings.minSizeMb || 0)) * 1024 * 1024;
  if (minBytes <= 0) return true;

  const lowerUrlPath = safeExtractPathname(targetUrl).toLowerCase();
  const lowerName = (item.filename || "").toLowerCase();
  const isKnownExt = ALWAYS_INTERCEPT_EXTS.some(
    (ext) => lowerUrlPath.endsWith(`.${ext}`) || lowerName.endsWith(`.${ext}`)
  );
  if (isKnownExt) return true;

  if (item.totalBytes > 0 && item.totalBytes < minBytes) {
    return false;
  }
  return true;
}

function markHandled(id) {
  handledDownloadIds.add(id);
  setTimeout(() => handledDownloadIds.delete(id), 60_000);
}

async function resolveReferer(itemReferrer) {
  if (itemReferrer && itemReferrer.startsWith("http")) {
    return itemReferrer;
  }
  try {
    const [activeTab] = await chrome.tabs.query({ active: true, lastFocusedWindow: true });
    if (activeTab && activeTab.url && activeTab.url.startsWith("http")) {
      return activeTab.url;
    }
  } catch (_) {}
  return "";
}

// 4. 供 Popup 面板调用
chrome.runtime.onMessage.addListener((msg, _sender, sendResponse) => {
  if (!msg || !msg.type) return false;

  if (msg.type === "QUERY_STATUS") {
    queryHostStatus()
      .then((res) => sendResponse(res))
      .catch((err) => sendResponse({ ok: false, online: false, nativeReady: false, error: String(err) }));
    return true;
  }

  if (msg.type === "FOCUS_OR_LAUNCH_CLIENT") {
    focusOrLaunchClient()
      .then((ok) => sendResponse({ ok }))
      .catch((err) => sendResponse({ ok: false, error: String(err) }));
    return true;
  }

  if (msg.type === "DISPATCH_MANUAL_URL") {
    dispatchToNeojet({
      url: msg.url,
      fileName: null,
      referer: msg.referer || "",
      autoStart: msg.autoStart !== undefined ? Boolean(msg.autoStart) : Boolean(cachedSettings.autoStart),
      ytdlpExtract: false
    })
      .then((ok) => sendResponse({ ok }))
      .catch((err) => sendResponse({ ok: false, error: String(err) }));
    return true;
  }

  if (msg.type === "PARSE_CURRENT_TAB_YTDLP") {
    dispatchToNeojet({
      url: msg.url,
      fileName: msg.title || null,
      referer: msg.url || "",
      autoStart: false,
      ytdlpExtract: true
    })
      .then((ok) => sendResponse({ ok }))
      .catch((err) => sendResponse({ ok: false, error: String(err) }));
    return true;
  }

  return false;
});

function sendNativeMessagePromise(message) {
  return new Promise((resolve, reject) => {
    try {
      chrome.runtime.sendNativeMessage(NATIVE_HOST, message, (response) => {
        const lastErr = chrome.runtime.lastError;
        if (lastErr) {
          reject(new Error(lastErr.message || "native_messaging_error"));
          return;
        }
        resolve(response);
      });
    } catch (e) {
      reject(e);
    }
  });
}

async function queryHostStatus() {
  try {
    const res = await sendNativeMessagePromise({ action: "status" });
    if (res && res.ok) {
      if (res.browser_settings) {
        applyRemoteBrowserSettings(res.browser_settings);
      }
      return {
        ok: true,
        online: Boolean(res.online),
        nativeReady: true,
        active_tasks: res.active_tasks || 0,
        global_speed_bps: res.global_speed_bps || 0,
        version: res.version || "0.4.0",
        browser_settings: { ...cachedSettings }
      };
    }
  } catch (_) {}

  const ctrl = new AbortController();
  const timer = setTimeout(() => ctrl.abort(), 600);
  try {
    const resp = await fetch(`${IPC_BASE}/api/v1/status`, {
      method: "GET",
      signal: ctrl.signal
    });
    if (resp.ok) {
      const data = await resp.json();
      if (data.browser_settings) {
        applyRemoteBrowserSettings(data.browser_settings);
      }
      return {
        ok: true,
        online: true,
        nativeReady: false,
        active_tasks: data.active_tasks || 0,
        global_speed_bps: data.global_speed_bps || 0,
        version: data.version || "0.4.0",
        browser_settings: { ...cachedSettings }
      };
    }
  } catch (_) {
  } finally {
    clearTimeout(timer);
  }

  return { ok: false, online: false, nativeReady: false, browser_settings: { ...cachedSettings } };
}

async function focusOrLaunchClient() {
  try {
    const res = await sendNativeMessagePromise({ action: "focus" });
    if (res && res.ok) return true;
  } catch (_) {}

  try {
    const resp = await fetch(`${IPC_BASE}/api/v1/focus`, {
      method: "POST",
      headers: {
        "Content-Type": "application/json",
        "X-Neojet-Client": "browser-extension"
      },
      body: "{}"
    });
    return resp.ok;
  } catch (_) {
    return false;
  }
}

async function collectCookiesHeader(url) {
  if (!url || (!url.startsWith("http://") && !url.startsWith("https://"))) {
    return null;
  }
  try {
    const cookies = await chrome.cookies.getAll({ url });
    if (!cookies || cookies.length === 0) return null;
    return cookies.map((c) => `${c.name}=${c.value}`).join("; ");
  } catch (_) {
    return null;
  }
}

async function dispatchToNeojet({ url, fileName, referer, autoStart, ytdlpExtract }) {
  const cookieHeader = await collectCookiesHeader(url);
  const payload = {
    url,
    file_name: fileName || null,
    referer: referer || null,
    cookie: cookieHeader,
    user_agent: navigator.userAgent,
    auto_start: Boolean(autoStart),
    ytdlp_extract: Boolean(ytdlpExtract)
  };

  try {
    const nativeRes = await sendNativeMessagePromise({
      action: "download",
      payload
    });
    if (nativeRes && nativeRes.ok) {
      return true;
    }
    console.warn("[Neojet] Native Host 返回失败:", nativeRes);
  } catch (nativeErr) {
    console.warn("[Neojet] Native Messaging 调用异常:", nativeErr.message);
  }

  const ctrl = new AbortController();
  const timer = setTimeout(() => ctrl.abort(), 2500);
  try {
    const resp = await fetch(`${IPC_BASE}/api/v1/tasks`, {
      method: "POST",
      headers: {
        "Content-Type": "application/json",
        "X-Neojet-Client": "browser-extension"
      },
      body: JSON.stringify(payload),
      signal: ctrl.signal
    });
    return resp.ok;
  } catch (err) {
    console.warn("[Neojet] 备用 HTTP 通道也无法连接客户端:", err);
    return false;
  } finally {
    clearTimeout(timer);
  }
}

function safeExtractPathname(rawUrl) {
  try {
    return new URL(rawUrl).pathname || "";
  } catch (_) {
    return "";
  }
}

function extractBaseName(fullPath) {
  if (!fullPath) return null;
  const normalized = fullPath.replace(/\\/g, "/");
  const parts = normalized.split("/");
  const last = parts[parts.length - 1];
  return last && last.trim() ? last.trim() : null;
}
