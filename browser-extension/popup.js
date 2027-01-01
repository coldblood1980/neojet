const DEFAULT_SETTINGS = {
  enabled: true,
  autoStart: false,
  minSizeMb: 0,
  blacklist: []
};

const statusText = document.getElementById("statusText");
const focusBtn = document.getElementById("focusBtn");
const parseTabBtn = document.getElementById("parseTabBtn");
const takeoverSummary = document.getElementById("takeoverSummary");
const manualUrlInput = document.getElementById("manualUrl");
const sendUrlBtn = document.getElementById("sendUrlBtn");
const feedbackMsg = document.getElementById("feedbackMsg");

function renderTakeoverSummary(bs) {
  if (!takeoverSummary) return;
  if (!bs || !bs.enabled) {
    takeoverSummary.textContent = "自动接管: 已关闭（请在客户端全局设置中调整）";
    return;
  }
  const modeText = bs.autoStart ? "静默下载" : "弹窗确认";
  const minMb = Math.max(0, Number(bs.minSizeMb || 0));
  const sizeText = minMb > 0 ? `≥${minMb} MB` : "不限体积";
  const blCount = Array.isArray(bs.blacklist) ? bs.blacklist.length : 0;
  const blText = blCount > 0 ? ` · 黑名单 ${blCount} 项` : "";
  takeoverSummary.textContent = `自动接管: 已开启 · ${modeText} · ${sizeText}${blText}`;
}

document.addEventListener("DOMContentLoaded", async () => {
  const settings = await chrome.storage.local.get(DEFAULT_SETTINGS);
  renderTakeoverSummary(settings);

  parseTabBtn.addEventListener("click", async () => {
    try {
      const [activeTab] = await chrome.tabs.query({ active: true, currentWindow: true });
      const url = activeTab && activeTab.url ? activeTab.url : "";
      if (!url.startsWith("http://") && !url.startsWith("https://")) {
        feedbackMsg.textContent = "当前标签页不是可解析的 HTTP/HTTPS 网页";
        return;
      }
      feedbackMsg.textContent = "正在将网页与 Cookie 发送到 Neojet yt-dlp...";
      const res = await chrome.runtime.sendMessage({
        type: "PARSE_CURRENT_TAB_YTDLP",
        url,
        title: activeTab.title || ""
      });
      if (res && res.ok) {
        feedbackMsg.textContent = "已拉起 Neojet 视频解析面板！";
        setTimeout(refreshStatus, 600);
      } else {
        feedbackMsg.textContent = "发送失败，请先启动 Neojet 客户端或刷新插件";
      }
    } catch (_) {
      feedbackMsg.textContent = "获取当前标签页失败";
    }
  });

  focusBtn.addEventListener("click", async () => {
    feedbackMsg.textContent = "正在唤醒 / 启动 Neojet 客户端...";
    const res = await chrome.runtime.sendMessage({ type: "FOCUS_OR_LAUNCH_CLIENT" });
    if (res && res.ok) {
      feedbackMsg.textContent = "已拉起并置顶 Neojet 主窗口";
      setTimeout(refreshStatus, 600);
    } else {
      feedbackMsg.textContent = "未能拉起客户端，请先运行一次 neojet-app.exe";
    }
  });

  sendUrlBtn.addEventListener("click", async () => {
    const url = manualUrlInput.value.trim();
    const lower = url.toLowerCase();
    if (
      !lower.startsWith("http://") &&
      !lower.startsWith("https://") &&
      !lower.startsWith("ftp://") &&
      !lower.startsWith("ftps://") &&
      !lower.startsWith("magnet:?") &&
      !lower.startsWith("ed2k://")
    ) {
      feedbackMsg.textContent = "请输入有效的 http(s)://、ftp(s)://、magnet:? 或 ed2k:// 链接";
      return;
    }

    let referer = "";
    try {
      const [activeTab] = await chrome.tabs.query({ active: true, currentWindow: true });
      if (activeTab && activeTab.url && activeTab.url.startsWith("http")) {
        referer = activeTab.url;
      }
    } catch (_) {}

    feedbackMsg.textContent = "正在投递至 Neojet...";
    const res = await chrome.runtime.sendMessage({
      type: "DISPATCH_MANUAL_URL",
      url,
      referer
    });

    if (res && res.ok) {
      manualUrlInput.value = "";
      feedbackMsg.textContent = "已拉起并发送至 Neojet 客户端！";
      setTimeout(refreshStatus, 600);
    } else {
      feedbackMsg.textContent = "发送失败，请在扩展管理页刷新一下本插件";
    }
  });

  await refreshStatus();
  setInterval(refreshStatus, 1500);
});

async function refreshStatus() {
  try {
    const data = await chrome.runtime.sendMessage({ type: "QUERY_STATUS" });
    if (data && data.browser_settings) {
      renderTakeoverSummary(data.browser_settings);
    }
    if (data && data.online) {
      const speedStr = formatBytes(data.global_speed_bps || 0);
      statusText.className = "status online";
      focusBtn.textContent = "主窗口";
      statusText.textContent =
        data.active_tasks > 0
          ? `● 已连接 | 下载中 ${data.active_tasks} 项 (↓ ${speedStr}/s)`
          : `● 客户端在线 v${data.version || "0.5.0"}`;
    } else if (data && data.nativeReady) {
      statusText.className = "status online";
      focusBtn.textContent = "启动客户端";
      statusText.textContent = "⚡ 自动拉起就绪（下载时自动启动客户端）";
    } else {
      statusText.className = "status offline";
      focusBtn.textContent = "启动";
      statusText.textContent = "○ 请在 chrome://extensions 点一次刷新按钮";
    }
  } catch (_) {
    statusText.className = "status offline";
    statusText.textContent = "○ 状态检测异常";
  }
}

function formatBytes(bytes) {
  if (bytes >= 1073741824) return `${(bytes / 1073741824).toFixed(2)} GB`;
  if (bytes >= 1048576) return `${(bytes / 1048576).toFixed(2)} MB`;
  if (bytes >= 1024) return `${(bytes / 1024).toFixed(1)} KB`;
  return `${bytes} B`;
}
