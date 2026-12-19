/* ==========================================================================
   页面骨架与全局挂件：导航、更新提示与一键升级、AI 起草、日志、用户菜单、分页、即时提示。
   app.js 拆分文件之一：顶部从 window.Jync 取用前序文件的助手，
   文件末尾把自己的顶层名字注册回 Jync。代码本体为原样搬运。
   纯原生 JS(ES5)，不依赖任何框架，全部本地资源。
   ========================================================================== */
(function () {
  'use strict';

  var Jync = window.Jync;
  var JyncDialog = Jync.JyncDialog;
  var bindPurgeDatePicker = Jync.bindPurgeDatePicker;
  var busyLabel = Jync.busyLabel;
  var describeError = Jync.describeError;
  var el = Jync.el;
  var getJson = Jync.getJson;
  var icon = Jync.icon;
  var iconHtml = Jync.iconHtml;
  var postJson = Jync.postJson;
  var postSse = Jync.postSse;
  var setModalOpen = Jync.setModalOpen;
  var t = Jync.t;
  var toast = Jync.toast;
  var withBusy = Jync.withBusy;


  /* ─── AI 协议切换：预填 base URL ─────────────────────────── */

  function bindProtocolSelect(select) {
    var url = document.getElementById('baseUrl');
    if (url) {
      // 手动改过就不再覆盖 —— 内网端点几乎一定和默认值不同，抹掉它最恼人
      url.addEventListener('input', function () { url.dataset.autofilled = 'false'; });
    }

    var timeout = document.getElementById('timeoutSeconds');
    if (timeout) {
      timeout.addEventListener('input', function () { timeout.dataset.autofilled = 'false'; });
    }
    var effort = document.getElementById('reasoningEffort');
    if (effort) {
      effort.addEventListener('change', function () { effort.dataset.autofilled = 'false'; });
    }
    var isNew = select.dataset.newProvider === 'true';

    /* 本地端点（Ollama 这类）没有密钥、也不需要 60 秒就判超时，把不适用的东西收起来。
       隐藏而不是留着不管：输入框少一个，用户就少一次「这里要不要填」的犹豫。
       密钥框停用而不是清空 —— 折叠起来的旧值不该被悄悄提交上去。 */
    function applyLocalPreset(protocol) {
      var local = protocol === 'OLLAMA';
      var keyField = document.getElementById('api-key-field');
      if (keyField) {
        keyField.hidden = local;
        var keyInput = keyField.querySelector('input');
        if (keyInput) keyInput.disabled = local;
      }
      var note = document.getElementById('api-key-local-note');
      if (note) note.hidden = !local;

      // 预填只对新建有意义：编辑已有供应商时，存下来的值就是用户的选择，不能改。
      if (!isNew) return;
      if (timeout && local && timeout.dataset.autofilled !== 'false') {
        timeout.value = '300';
        timeout.dataset.autofilled = 'true';
      }
      if (effort && local && effort.dataset.autofilled !== 'false') {
        // 本机实测：Ollama 上的 qwen3 不关思考会把输出预算全花在思考上、正文为空。
        // 所以本地预设默认关掉，用户想要思考可以自己改回来。
        effort.value = 'OFF';
        effort.dataset.autofilled = 'true';
      }
    }

    // 打开编辑页时先按已存的协议把界面摆对，而不是等用户动一下下拉。
    applyLocalPreset(select.value);

    select.addEventListener('change', function () {
      getJson(select.dataset.action + '?protocol=' + encodeURIComponent(select.value))
        .then(function (p) {
          // 兜底载荷（success:false）没有预填字段：跳过，别用空值抹掉 endpoint 提示
          if (p.success === false) return;
          if (url && p.defaultBaseUrl
              && (!url.value.trim() || url.dataset.autofilled === 'true')) {
            url.value = p.defaultBaseUrl;
            url.dataset.autofilled = 'true';
          }
          var hint = document.getElementById('endpoint-hint');
          if (hint) hint.textContent = p.chatPath || '';
          applyLocalPreset(p.protocol);
        })
        .catch(function () { /* 预填失败只是少了便利，表单仍可手填 */ });
    });
  }


  /* ─── 移动端导航抽屉 ────────────────────────────────────── */

  function bindNavToggle(btn) {
    var links = document.getElementById('nav-links');
    if (!links) return;

    btn.addEventListener('click', function (e) {
      e.stopPropagation();
      var open = links.classList.toggle('open');
      btn.innerHTML = open ? iconHtml('x-lg') : iconHtml('list');
    });
    // 点抽屉外部收起，否则会一直挡住内容
    document.addEventListener('click', function (e) {
      if (!links.classList.contains('open')) return;
      if (!links.contains(e.target) && !btn.contains(e.target)) {
        links.classList.remove('open');
        btn.innerHTML = iconHtml('list');
      }
    });
  }

  /* ─── 游标列候选提示 ──────────────────────────────────────
     项目详情页的游标列输入框：聚焦时拉取该表可用的游标列（时间 + 整数类型），
     填到 <datalist> 里给出原生下拉建议。加载过一次就缓存，避免反复请求。 */
  /* ─── 单表游标选择器 ──────────────────────────────────────
     列表里的输入框 + 保存按钮太宽，把策略/游标列挤到换行。现在每行只留一个
     铅笔图标，点击后按源表真实候选列列出选项；保存仍走原来的表单 POST。 */


  /* ─── 赞赏弹窗 ──────────────────────────────────────────── */

  /**
   * 赞赏弹窗：开关与 Esc 复用 setModalOpen / bindGenericModals，不再自己维护
   * 一份重复实现；这里只保留支付方式之间切换收款码的逻辑。
   * 图片文件名与 data-pay 同名（wechat/alipay/qq），提示文案由服务端渲染在
   * data-hint 上，因此这里不需要第二份 i18n 字典。
   */
  function bindDonate() {
    var modal = document.getElementById('donate-modal');
    if (!modal) return;

    var assets = modal.dataset.assets || '/assets/';
    var qr = document.getElementById('donate-qr');
    var tip = document.getElementById('donate-tip');

    // 二维码带 data-src 而不是 src：弹窗不可见时大多数浏览器仍会下载 lazy 图片，
    // 首屏不该付这 20KB。打开弹窗或切换支付方式时再赋值。
    function loadQr(pay) {
      if (!qr) return;
      var base = qr.dataset.src ? qr.dataset.src.replace(/[^/]*$/, '') : assets;
      var src = base + pay + '.webp';
      if (qr.getAttribute('src') !== src) qr.src = src;
    }

    // 触发属性是 data-role="open-donate/close-donate" 而不是通用的
    // data-open-modal/data-close-modal，所以事件绑定留在这里；
    // Esc 关闭已由 bindGenericModals 统一处理（#donate-modal 带 .modal 类）
    document.querySelectorAll('[data-role="open-donate"]').forEach(function (btn) {
      btn.addEventListener('click', function () {
        loadQr('wechat');
        setModalOpen(modal.id, true);
      });
    });
    document.querySelectorAll('[data-role="close-donate"]').forEach(function (el) {
      el.addEventListener('click', function () { setModalOpen(modal.id, false); });
    });

    var tabs = modal.querySelector('[data-role="pay-tabs"]');
    if (!tabs) return;

    tabs.addEventListener('click', function (e) {
      var btn = e.target.closest('.pay-tab');
      if (!btn) return;
      if (qr) {
        loadQr(btn.dataset.pay);
        qr.alt = btn.textContent.trim();
      }
      if (tip && btn.dataset.hint) tip.textContent = btn.dataset.hint;
      tabs.querySelectorAll('.pay-tab').forEach(function (b) {
        b.classList.toggle('active', b === btn);
      });
    });
  }

  /* ─── 导航项右上角的更新圆点（仅管理员，所有页面） ─────────────
     登录后第一次加载查一次，结果放进 sessionStorage；之后普通页面直接复用，但
     每 10 分钟（与服务端缓存 TTL 对齐）会在页面加载或标签页重新可见时静默刷新
     一次——否则一个长期开着的会话永远发现不了"发布方刚重发/刚发版"（用户实测）。
     系统信息页仍然每次强制查。服务端先查 GitHub、超时无结果再查 Gitee。 */

  var NAV_UPDATE_CACHE_KEY = 'jync.navUpdateCheck';
  var NAV_UPDATE_AT_KEY = 'jync.navUpdateCheckedAt';
  var NAV_UPDATE_INTERVAL_MS = 10 * 60 * 1000;


  /** 当前打开的「发现新版本」弹窗对应的版本；关闭/忽略后清空。 */
  var updatePromptVersion = null;


  function readNavUpdateCache() {
    try {
      return JSON.parse(window.sessionStorage.getItem(NAV_UPDATE_CACHE_KEY) || 'null');
    } catch (e) {
      return null;
    }
  }


  /** 合并写入缓存：忽略版本、已弹过提示等状态不能把上一次的检查结果抹掉。 */
  function patchNavUpdateCache(patch) {
    var current = readNavUpdateCache() || {};
    for (var key in patch) {
      if (Object.prototype.hasOwnProperty.call(patch, key)) { current[key] = patch[key]; }
    }
    try {
      window.sessionStorage.setItem(NAV_UPDATE_CACHE_KEY, JSON.stringify(current));
    } catch (e) {
      // 隐私模式禁用 storage：退化为每次页面加载都查，不影响功能
    }
    return current;
  }


  /**
   * 同时照顾两枚圆点：「系统管理」触发器角上（折叠可见）和「系统信息」项角上。
   * 文案与请求参数都来自带 data-url 的那一枚；只有「系统信息」链接会被改到版本卡锚点。
   */
  function applyNavUpdateBadges(payload) {
    var dots = document.querySelectorAll('.nav-update-dot');
    var source = document.querySelector('.nav-update-dot[data-url]');
    if (!dots.length || !source) { return; }
    var show = payload && payload.updateAvailable;
    for (var i = 0; i < dots.length; i++) {
      var dot = dots[i];
      if (!show) { dot.hidden = true; continue; }
      // 同一版本号、只有安装包被重新发布时，不能用「发现新版本」的措辞
      var text = (payload.artifactUpdated
        ? (source.dataset.labelArtifact || source.dataset.label)
        : source.dataset.label) || '';
      if (payload.latestVersion) {
        text += ' v' + payload.latestVersion;
      }
      dot.title = text;
      dot.setAttribute('aria-label', text);
      // 点「系统信息」时直接落到版本卡，而不是页面顶部
      var link = dot.closest('a');
      if (link && link.getAttribute('href')) {
        link.href = link.getAttribute('href').split('#')[0] + '#version-info';
      }
      dot.hidden = false;
    }
  }


  /**
   * The settings version card is server-rendered from the passive cache, while the nav check
   * is a fresh synchronous answer. If the fresh answer differs (a release was published after
   * that cache was filled), reload once so the card gets the buttons/date for the same release
   * as the badge. The session key prevents a reload loop if a mirror keeps giving inconsistent
   * bytes.
   */
  function maybeReloadStaleVersionCard(payload) {
    var card = document.getElementById('version-info');
    var source = document.querySelector('.nav-update-dot[data-url]');
    if (!card || !source || source.dataset.refresh !== 'true'
        || !payload || !payload.checked) { return; }
    var desiredState = payload.updateAvailable
      ? (payload.artifactUpdated ? 'ARTIFACT_UPDATED' : 'UPDATE_AVAILABLE')
      : 'UP_TO_DATE';
    var latest = payload.latestVersion || '';
    var serverState = card.getAttribute('data-version-state') || '';
    var serverLatest = card.getAttribute('data-latest-version') || '';
    if (serverState === desiredState && serverLatest === latest) { return; }
    var key = 'jync-version-card-refresh:' + latest + ':' + desiredState;
    try {
      if (window.sessionStorage.getItem(key)) { return; }
      window.sessionStorage.setItem(key, '1');
    } catch (e) {
      return; // storage unavailable: do not risk a reload loop
    }
    window.location.reload();
  }


  function bindNavUpdateBadge() {
    var source = document.querySelector('.nav-update-dot[data-url]');
    if (!source) { return; }
    var cached = readNavUpdateCache();
    if (cached) {
      applyNavUpdateBadges(cached);
      maybeShowUpdatePrompt(cached);
    }

    function due() {
      var last = 0;
      try { last = Number(window.sessionStorage.getItem(NAV_UPDATE_AT_KEY) || 0); } catch (e) { /* storage off */ }
      return Date.now() - last >= NAV_UPDATE_INTERVAL_MS;
    }

    function markChecked() {
      try { window.sessionStorage.setItem(NAV_UPDATE_AT_KEY, String(Date.now())); } catch (e) { /* ignore */ }
    }

    var inFlight = false;
    function refresh() {
      if (inFlight) { return; }
      inFlight = true;
      getJson(source.dataset.url).then(function (payload) {
        inFlight = false;
        // checked=false means offline/mirror failure (or no result): keep any cached
        // release badge instead of overwriting it with an empty "up to date" answer.
        if (!payload || payload.checked === false) { markChecked(); return; }
        markChecked();
        var entry = patchNavUpdateCache({
          updateAvailable: !!payload.updateAvailable,
          artifactUpdated: !!payload.artifactUpdated,
          latestVersion: payload.latestVersion || null,
          // 内网检查失败时 checked=false，字段为空；10 分钟后会自然重试
          ignored: !!payload.ignored
        });
        applyNavUpdateBadges(payload);
        maybeShowUpdatePrompt(entry);
        maybeReloadStaleVersionCard(payload);
      }).catch(function () {
        inFlight = false;
        // 离线或请求超时：有缓存就保留，没有就保持安静；等下一个 10 分钟窗口
        markChecked();
      });
    }

    // 普通页面有缓存且未到 10 分钟窗口就不再请求；系统信息页每次都刷新
    if (!cached || source.dataset.refresh === 'true' || due()) { refresh(); }

    // 长驻标签页：重新可见时若已过窗口，补一次静默刷新。监听器必须在上面
    // 的提前返回之外注册——否则 10 分钟内打开过的标签页永远不会再检查。
    document.addEventListener('visibilitychange', function () {
      if (!document.hidden && due()) { refresh(); }
    });
  }

  /* ─── 看板的「发现新版本」弹窗（仅管理员，layout 里只在看板渲染） ──
     同版本重发（artifactUpdated）用另一套措辞弹出：用户实测这种重发在角落里的小
     徽标上"完全无感知"，而弹窗才是他们会看到的入口；重发不提供"忽略此版本"
     （那个按钮按版本号记忆，会把该版本后续的重发一并静音）。 */

  function maybeShowUpdatePrompt(payload) {
    var modal = document.getElementById('update-available-modal');
    if (!modal || !payload || !payload.updateAvailable
        // Per-version "ignore" suppresses the normal prompt; a same-version re-publish is
        // a new package the operator has not seen yet, so it still surfaces.
        || (payload.ignored && !payload.artifactUpdated)
        || !payload.latestVersion) {
      return;
    }
    // 升级弹窗（下载中/已就绪）更紧要：它已经打开时不再叠一层「发现新版本」。
    // 两个请求谁先回来都可能，另一侧的 bindUpgrade 也会把这里的弹窗收掉。
    var upgradeModal = document.getElementById('upgrade-modal');
    if (upgradeModal && upgradeModal.classList.contains('open')) { return; }
    var cached = readNavUpdateCache() || {};
    // 本次会话已经为这个版本弹过一次：关闭（X/遮罩）算「稍后」，刷新看板不再打扰
    var promptKey = payload.latestVersion + (payload.artifactUpdated ? '#artifact' : '');
    if (cached.promptedVersion === promptKey) { return; }
    updatePromptVersion = payload.latestVersion;
    var chip = modal.querySelector('[data-role="update-prompt-version"]');
    if (chip) {
      chip.textContent = 'v' + payload.latestVersion
        + (payload.artifactUpdated && modal.dataset.artifactChip
            ? ' · ' + modal.dataset.artifactChip : '');
    }
    var title = modal.querySelector('[data-role="update-prompt-title"]');
    var desc = modal.querySelector('[data-role="update-prompt-desc"]');
    var ignore = modal.querySelector('[data-role="update-ignore"]');
    // 记住服务端渲染的默认文案，artifact 变体切换后可以切回来（同一会话里先弹
    // 重发变体、后来出了更高版本时复用同一个弹窗）。
    if (title && !title.dataset.defaultText) { title.dataset.defaultText = title.textContent; }
    if (desc && !desc.dataset.defaultText) { desc.dataset.defaultText = desc.textContent; }
    if (payload.artifactUpdated) {
      if (title && modal.dataset.artifactTitle) { title.textContent = modal.dataset.artifactTitle; }
      if (desc && modal.dataset.artifactDesc) { desc.textContent = modal.dataset.artifactDesc; }
      if (ignore) { ignore.hidden = true; }
    } else {
      if (title && title.dataset.defaultText) { title.textContent = title.dataset.defaultText; }
      if (desc && desc.dataset.defaultText) { desc.textContent = desc.dataset.defaultText; }
      if (ignore) { ignore.hidden = false; }
    }
    patchNavUpdateCache({ promptedVersion: promptKey });
    setModalOpen('update-available-modal', true);
  }


  function bindUpdatePrompt() {
    var modal = document.getElementById('update-available-modal');
    if (!modal) { return; }

    modal.querySelectorAll('[data-close-modal="update-available-modal"]').forEach(function (el) {
      el.addEventListener('click', function () { updatePromptVersion = null; });
    });

    var ignoreBtn = modal.querySelector('[data-role="update-ignore"]');
    if (ignoreBtn) {
      ignoreBtn.addEventListener('click', function () {
        if (!updatePromptVersion || !modal.dataset.ignoreUrl) {
          setModalOpen('update-available-modal', false);
          return;
        }
        ignoreBtn.disabled = true;
        postJson(modal.dataset.ignoreUrl + '?version=' + encodeURIComponent(updatePromptVersion))
          .then(function (payload) {
            ignoreBtn.disabled = false;
            if (payload && payload.success) {
              patchNavUpdateCache({ ignored: true });
              setModalOpen('update-available-modal', false);
              updatePromptVersion = null;
            }
          }).catch(function () {
            ignoreBtn.disabled = false;
          });
      });
    }

    // 「立即更新」复用设置页的一键升级弹窗：选 GitHub / Gitee 下载源，下载完再决定何时重启
    var nowBtn = modal.querySelector('[data-role="update-now"]');
    if (nowBtn) {
      nowBtn.addEventListener('click', function () {
        setModalOpen('update-available-modal', false);
        setModalOpen('upgrade-modal', true);
      });
    }
  }

  /* ─── 忽略「同一版本号的安装包已重新发布」提示（settings 页，仅管理员） ──
     自建 jar 或镜像还没同步时这条提示不会自己消失，永远亮着等于没有提示。
     服务端记住的是当前发布的那个安装包（sha256 或大小），发布方再传新文件就会重新提醒。
     记下之后整页刷新：卡片和导航圆点都由服务端渲染，只有重新要一次才能保持一致。 */

  function bindArtifactDismiss() {
    var btn = document.getElementById('artifact-dismiss-btn');
    if (!btn || !btn.dataset.url) { return; }
    btn.addEventListener('click', function () {
      btn.disabled = true;
      postJson(btn.dataset.url).then(function (payload) {
        // A mirror that reports neither digest nor size still yields a tag-scoped key
        // server-side, so dismissed:false is a real failure to record; reloading would just
        // show the same notice and let the user click into a reload loop.
        if (payload && payload.success && payload.dismissed !== false) {
          window.location.reload();
        } else {
          btn.disabled = false;
        }
      }).catch(function () {
        btn.disabled = false;
      });
    });
  }


  /* ─── 一键升级（settings 页，仅管理员渲染） ─────────────────── */

  /**
   * 升级弹窗：选下载源 → 下载新版 jync.jar 并替换当前文件 → 立即重启或稍后手动重启。
   *
   * 状态一律以轮询 GET /api/upgrade/status 为准：刷新页面、甚至重启到一半失败回滚后
   * 重新打开，都能从服务端（含 marker 文件恢复出的 READY）拿到真实阶段，页面自己
   * 不缓存任何判断。后端 message 是含动态内容（字节数、原因）的原文，直接展示，
   * 不走 t()；只有固定的 msg.upgrade.* 键经字典翻译。
   */
  function bindUpgrade() {
    var modal = document.getElementById('upgrade-modal');
    if (!modal) return; // 只读用户没有这个弹窗，也没有轮询权限（接口是 ADMIN 限定）

    var startUrl = modal.dataset.startUrl;
    var statusUrl = modal.dataset.statusUrl;
    var restartUrl = modal.dataset.restartUrl;
    var loginUrl = modal.dataset.loginUrl;

    var sourceGroup = modal.querySelector('[data-role="upgrade-source-group"]');
    var progressBox = modal.querySelector('[data-role="upgrade-progress"]');
    var progressBar = progressBox ? progressBox.querySelector('progress') : null;
    var progressText = modal.querySelector('[data-role="upgrade-progress-text"]');
    var messageBox = modal.querySelector('[data-role="upgrade-message"]');
    var messageText = modal.querySelector('[data-role="upgrade-message-text"]');
    var restartWarn = modal.querySelector('[data-role="upgrade-restart-warn"]');
    var actionsIdle = modal.querySelector('[data-role="upgrade-actions-idle"]');
    var actionsReady = modal.querySelector('[data-role="upgrade-actions-ready"]');
    var actionsRestarting = modal.querySelector('[data-role="upgrade-actions-restarting"]');
    var startBtn = modal.querySelector('[data-role="upgrade-start"]');
    var startLabel = startBtn ? startBtn.querySelector('span') : null;
    var startLabelIdle = startLabel ? startLabel.textContent : '';
    var restartBtn = modal.querySelector('[data-role="upgrade-restart"]');
    var readyBadge = document.getElementById('upgrade-ready-badge');

    var pollTimer = null;
    // The POST /start call performs a remote release lookup synchronously, so polling
    // starts immediately and this flag keeps the button/message in a visible busy state
    // until the request settles (including when the very first status is still IDLE).
    var startPending = false;
    // 最近一次服务端阶段：弹窗被关/标签页隐藏时停轮询，重新打开或回到前台时
    // 只有仍在 DOWNLOADING 才恢复。
    var lastPhase = null;

    // 容器内没有可替换的 jar：把同一套弹窗改成镜像更新说明，避免误点后失败。
    if (modal.getAttribute('data-container') === 'true') {
      var containerBox = modal.querySelector('[data-role="upgrade-container"]');
      var containerCmd = modal.querySelector('[data-role="upgrade-container-cmd"]');
      var copyBtn = modal.querySelector('[data-role="upgrade-copy"]');
      show(sourceGroup, false);
      show(progressBox, false);
      show(actionsIdle, false);
      show(actionsReady, false);
      show(actionsRestarting, false);
      show(restartWarn, false);
      show(messageBox, false);
      show(containerBox, true);
      if (copyBtn && containerCmd) {
        copyBtn.addEventListener('click', function () {
          var text = containerCmd.textContent.trim();
          function copied() { toast(t('settings.upgradeContainerCopied'), 'ok'); }
          function fallback() {
            var area = document.createElement('textarea');
            area.value = text;
            area.style.position = 'fixed';
            area.style.opacity = '0';
            document.body.appendChild(area);
            area.select();
            try { document.execCommand('copy'); copied(); } catch (e) { /* 用户可手工选中 */ }
            document.body.removeChild(area);
          }
          if (navigator.clipboard && navigator.clipboard.writeText) {
            navigator.clipboard.writeText(text).then(copied).catch(fallback);
          } else {
            fallback();
          }
        });
      }
      return;
    }

    function selectedSource() {
      var checked = modal.querySelector('input[name="upgrade-source"]:checked');
      return checked ? checked.value : 'SITE';
    }

    function mb(bytes) { return (bytes / 1048576).toFixed(1) + ' MB'; }

    function show(el, on) { if (el) el.hidden = !on; }

    function stopPolling() {
      if (pollTimer) { clearInterval(pollTimer); pollTimer = null; }
    }

    /** 纯渲染：把一个 status 快照映射到弹窗各区块的显隐，不发请求、不动轮询。 */
    function render(s) {
      var phase = s.phase;
      lastPhase = phase;
      var downloading = phase === 'DOWNLOADING';
      var checking = phase === 'CHECKING'
          || (startPending && (phase === 'IDLE' || phase === 'FAILED'));
      var busy = downloading || checking || startPending;
      show(progressBox, downloading);
      show(sourceGroup, !downloading && phase !== 'READY' && phase !== 'RESTARTING'
          && !checking);
      show(actionsIdle, phase === 'IDLE' || phase === 'FAILED');
      show(actionsReady, phase === 'READY');
      show(actionsRestarting, phase === 'RESTARTING');
      show(restartWarn, phase === 'READY');
      // 下载中进度条自己说话；其余阶段有 message 就展示（失败原因/就绪提示/重启中）
      var msg = s.message;
      if (!msg && checking) msg = t('msg.upgrade.checking');
      var showMsg = !!msg && !downloading;
      show(messageBox, showMsg);
      if (showMsg) messageText.textContent = msg;

      if (downloading) {
        var total = s.bytesTotal || 0;
        var read = s.bytesRead || 0;
        if (progressBar) {
          if (total > 0) {
            progressBar.value = Math.floor(read * 100 / total);
          } else {
            // 连响应头都没给长度：去掉 value 交给浏览器画滚动的不确定进度条，
            // 比一根永远停在 0 的死条更诚实（仍在下载，只是不知道还剩多少）。
            progressBar.removeAttribute('value');
          }
        }
        if (progressText) {
          progressText.textContent = total > 0
            ? mb(read) + ' / ' + mb(total) + ' · ' + Math.min(100, Math.floor(read * 100 / total)) + '%'
            : mb(read);
        }
      }
      if (startBtn) startBtn.disabled = busy;
      if (startLabel) {
        startLabel.textContent = downloading ? t('msg.upgrade.downloading')
            : (checking || startPending) ? t('msg.upgrade.checking') : startLabelIdle;
      }
      if (readyBadge) readyBadge.hidden = phase !== 'READY';
    }

    var pollInFlight = false;
    function pollOnce() {
      if (pollInFlight) { return; }
      pollInFlight = true;
      getJson(statusUrl, 8000).then(function (s) {
        if (!s || s.success === false) { stopPolling(); return; } // 会话过期等兜底载荷
        render(s);
        var keep = s.phase === 'DOWNLOADING' || s.phase === 'CHECKING'
            || (startPending && s.phase === 'IDLE');
        if (!keep) stopPolling();
      }).catch(function () {
        // A transient status failure must not leave the guard stuck forever.
      }).then(function () { pollInFlight = false; });
    }

    function startPolling() {
      stopPolling();
      pollOnce();
      pollTimer = setInterval(pollOnce, 1000);
    }

    // 关闭弹窗（X / 遮罩 / 「稍后」/ Esc）后不再每秒打状态接口；后台标签页同理。
    // 重新打开或回到前台且服务端仍在下载时恢复轮询（lastPhase 来自上一次快照）。
    modal.querySelectorAll('[data-close-modal]').forEach(function (el) {
      el.addEventListener('click', stopPolling);
    });
    document.querySelectorAll('[data-open-modal="' + modal.id + '"]').forEach(function (el) {
      el.addEventListener('click', function () {
        if (lastPhase === 'DOWNLOADING' || lastPhase === 'CHECKING') { startPolling(); }
      });
    });
    document.addEventListener('keydown', function (e) {
      if (e.key === 'Escape' && modal.classList.contains('open')) { stopPolling(); }
    });
    document.addEventListener('visibilitychange', function () {
      if (document.hidden) {
        stopPolling();
      } else if ((lastPhase === 'DOWNLOADING' || lastPhase === 'CHECKING')
          && modal.classList.contains('open')) {
        startPolling();
      }
    });

    function fail(text) {
      startPending = false;
      if (messageText) messageText.textContent = text;
      show(messageBox, true);
      show(actionsIdle, true);
      show(progressBox, false);
      if (startBtn) startBtn.disabled = false;
      if (startLabel) startLabel.textContent = startLabelIdle;
    }

    /**
     * 重启后自动刷新：服务端回应后约 3 秒退出，退出期间 /login 请求会失败。
     *
     * 必须真的观察到一次失败、再等到请求恢复成功才收尾 —— 否则会在服务端
     * 尚未退出时抢先判定。若轮询始终没撞上停机窗口（重启极快），
     * 60 秒后只要服务端仍在线也收尾。
     *
     * 每次只发一个请求（上一个结束后才排下一次），并且最多等 2 分钟：服务一直
     * 起不来就停手、改成提示手动刷新，绝不无限打接口。
     */
    var RESTART_WAIT_LIMIT_MS = 120000;
    /** 成功提示停留多久再刷新：让「更新成功」被看见，又不至于让人干等。 */
    var UPGRADE_SUCCESS_HOLD_MS = 1200;

    function watchForRestart() {
      if (!loginUrl) return;
      var startedAt = Date.now();
      var sawDown = false;

      function giveUp() {
        if (messageText) messageText.textContent = t('msg.upgrade.restartTimeout');
        show(messageBox, true);
      }

      /**
       * 服务确认恢复：先弹绿色笑脸「更新成功」，停约一秒再刷新。
       *
       * 文案优先从新版本登录页的内联字典里取 —— 当前页面是升级前的旧 jar 渲染的，
       * 旧版本可能还没有 msg.upgrade.success 这个键，直接用 t() 会露出原始 key。
       */
      function finishRestart(res) {
        var fallback = t('msg.upgrade.success');
        function showThenReload(text) {
          JyncDialog.auto(text || fallback, 'ok');
          setTimeout(function () { window.location.reload(); }, UPGRADE_SUCCESS_HOLD_MS);
        }
        res.text().then(function (html) {
          var text = fallback;
          var m = /'msg\.upgrade\.success':\s*("(?:[^"\\]|\\.)*")/.exec(html || '');
          if (m) {
            try { text = JSON.parse(m[1]) || fallback; } catch (e) { /* 保持兜底文案 */ }
          }
          showThenReload(text);
        }).catch(function () { showThenReload(fallback); });
      }

      function tick() {
        var elapsed = Date.now() - startedAt;
        if (elapsed > RESTART_WAIT_LIMIT_MS) { giveUp(); return; }
        var ctrl = typeof AbortController !== 'undefined' ? new AbortController() : null;
        var abortTimer = ctrl ? setTimeout(function () { ctrl.abort(); }, 4000) : null;
        fetch(loginUrl, {
          method: 'GET', cache: 'no-store', credentials: 'same-origin',
          signal: ctrl ? ctrl.signal : undefined
        }).then(function (res) {
          if (abortTimer) clearTimeout(abortTimer);
          if (!res.ok) { sawDown = true; setTimeout(tick, 1000); return; }
          var waitedLongEnough = Date.now() - startedAt > 3000;
          if ((sawDown && waitedLongEnough) || Date.now() - startedAt > 60000) {
            finishRestart(res);
            return;
          }
          setTimeout(tick, 1000);
        }).catch(function () {
          if (abortTimer) clearTimeout(abortTimer);
          sawDown = true;
          setTimeout(tick, 1000);
        });
      }

      setTimeout(tick, 1000);
    }

    if (startBtn) startBtn.addEventListener('click', function () {
      var source = selectedSource();
      startPending = true;
      startBtn.disabled = true;
      if (startLabel) startLabel.textContent = t('msg.upgrade.checking');
      show(messageBox, true);
      if (messageText) messageText.textContent = t('msg.upgrade.checking');
      // The server publishes CHECKING before its synchronous feed request; poll right
      // away so the wait is visible even before the POST response arrives.
      startPolling();
      postJson(startUrl + '?source=' + encodeURIComponent(source), undefined, false, 15000)
        .then(function (p) {
          if (p && p.success) {
            startPending = false;
            show(messageBox, false);
            startPolling();
          } else {
            // 409 拒绝（已有任务进行中/已是最新/非 jar 运行…）：message 是原文，t() 原样兜底
            stopPolling();
            fail(t(p && p.message ? p.message : 'error.unexpected'));
          }
        })
        .catch(function (err) {
          stopPolling();
          var timedOut = err && (err.name === 'AbortError' || err.name === 'TimeoutError');
          fail(timedOut ? t('msg.upgrade.requestTimeout') : describeError(err));
        });
    });

    if (restartBtn) restartBtn.addEventListener('click', function () {
      restartBtn.disabled = true;
      postJson(restartUrl)
        .then(function (p) {
          if (p && p.success) {
            render({ phase: 'RESTARTING', message: t('msg.upgrade.restarting') });
            watchForRestart();
          } else {
            restartBtn.disabled = false;
            fail(t(p && p.message ? p.message : 'error.unexpected'));
          }
        })
        .catch(function (err) { restartBtn.disabled = false; fail(describeError(err)); });
    });

    // 进页面先对一次表：READY（marker 恢复）或 DOWNLOADING（刷新前就在下）直接把弹窗
    // 拉到用户面前 —— 这两种状态都需要用户做一个决定，不该藏在按钮后面。
    getJson(statusUrl, 8000).then(function (s) {
      if (!s || s.success === false) return;
      render(s);
      if (s.phase === 'DOWNLOADING' || s.phase === 'CHECKING') startPolling();
      if (s.phase === 'RESTARTING') watchForRestart(); // 重启途中手动刷新了页面
      if (s.phase === 'READY' || s.phase === 'DOWNLOADING' || s.phase === 'CHECKING') {
        // 两个弹窗不叠：升级状态更急，收掉可能已经打开的「发现新版本」
        setModalOpen('update-available-modal', false);
        updatePromptVersion = null;
        setModalOpen(modal.id, true);
      }
    });
  }


  /* ─── 转换复审：AI 起草 + 目标库语法检查 ──────────────────── */

  /**
   * 起草完成后亮出「人工自测」提醒。
   *
   * AI 对着一段 PL/SQL 一定能吐出语法正确的 MySQL，能不能吐出行为一致的 MySQL
   * 是另一回事。模型自语的疑虑清单读起来像噪音，真正管用的提醒就这一句：
   * 保存为覆盖之前，先在目标库跑一遍。
   */
  function showDraftNotice() {
    var box = document.getElementById('draft-notice');
    if (box) box.style.display = '';
  }


  /**
   * 从流式原文里实时整理出 SQL，供起草过程中「边生成边看」。
   *
   * 系统提示词要求模型只回 SQL，因此原文通常即成品，原样增长即可。留一层容忍：
   * 模型偶尔仍会套 markdown fence 或 JSON 包装，这里剥掉 fence、或对 JSON 做增量
   * 提取（找到 "sql" 的值后逐字符反转义，值没写完就返回已到达的前缀，转义序列被
   * 截断时停在原地等下一段），不让包装壳闪现在编辑器里。
   */
  function extractSqlPrefix(raw) {
    var s = raw;
    var fence = s.indexOf('```');
    if (fence >= 0) {
      var nl = s.indexOf('\n', fence);
      s = nl >= 0 ? s.substring(nl + 1) : s.substring(fence + 3);
    }
    var marker = s.indexOf('"sql"');
    if (marker < 0) return s;
    var colon = s.indexOf(':', marker + 5);
    if (colon < 0) return '';
    var i = colon + 1;
    while (i < s.length && /\s/.test(s.charAt(i))) i++;
    if (s.charAt(i) !== '"') return '';
    i++;
    var out = '';
    while (i < s.length) {
      var c = s.charAt(i);
      if (c === '"') break;
      if (c === '\\') {
        var n = s.charAt(i + 1);
        if (n === '') break; // 转义序列被切断，等下一段 delta
        if (n === 'n') { out += '\n'; i += 2; continue; }
        if (n === 't') { out += '\t'; i += 2; continue; }
        if (n === 'r') { i += 2; continue; }
        if (n === 'u') {
          if (i + 6 > s.length) break; // \uXXXX 还没到齐
          out += String.fromCharCode(parseInt(s.substring(i + 2, i + 6), 16));
          i += 6; continue;
        }
        out += n; i += 2; continue;
      }
      out += c; i++;
    }
    return out;
  }


  /**
   * AI 起草：把候选写进编辑器，同时把模型的疑虑摊开。
   *
   * 走 SSE 流式（data-action + '/stream'）：模型每写一段，编辑器就长一段 SQL，
   * 首字延迟从「整个存储过程生成完」降到「第一个网络分片」。done 事件带来的
   * payload 与一次性接口完全同形，以它解析出的 SQL 为准整体替换编辑器内容。
   * 服务端没给流（postSse 返回 null）时退回原 /draft 接口，功能不降级。
   */
  function bindAiDraft(btn) {
    btn.addEventListener('click', function (e) {
      e.preventDefault();
      var editor = document.getElementById('override-sql');
      if (!editor) return;

      withBusy(btn, busyLabel(btn), function () {
        var originalValue = editor.value;
        var streamRaw = '';
        var syncTimer = null;

        // 流式期间内容每 80ms 整体重写一次。编辑器若仍可输入，用户敲入的内容会被定时器
        // 静默覆盖、光标也被拽到底部。起草期间临时只读（仍可滚动与选中复制），结束后
        // 恢复原状态 —— view 账号本来就是只读，不能无条件写成 false。
        var wasReadOnly = editor.readOnly;
        editor.readOnly = true;
        function unlockEditor() { editor.readOnly = wasReadOnly; }

        // 流式期间编辑器内容随时在变，高亮底衬靠 input 事件跟着刷；
        // 每个 delta 都全量重高亮太贵，80ms 合并一次。
        function flushSync() {
          if (syncTimer) { clearTimeout(syncTimer); syncTimer = null; }
          editor.dispatchEvent(new Event('input'));
        }
        function scheduleSync() {
          if (syncTimer) return;
          syncTimer = setTimeout(function () {
            syncTimer = null;
            editor.value = extractSqlPrefix(streamRaw);
            editor.scrollTop = editor.scrollHeight;
            editor.dispatchEvent(new Event('input'));
          }, 80);
        }
        function restoreEditor() {
          editor.value = originalValue;
          unlockEditor();
          flushSync();
        }
        function applyPayload(payload) {
          if (syncTimer) { clearTimeout(syncTimer); syncTimer = null; }
          if (!payload || !payload.success) {
            // 失败（含模型拒绝、流中断）：编辑器退回起草前的内容，半成品不留下。
            // 服务端的 message 是 i18n key 或网关原文，toast 里说清楚，
            // 用户才不会把「模型拒绝」当成网络错误反复重试。
            restoreEditor();
            toast((payload && t(payload.message)) || t('conversion.draftFailed'), 'danger');
            return;
          }
          editor.value = payload.sql || '';
          unlockEditor();
          flushSync();
          showDraftNotice();
          // 缓存命中会「秒回」，不标注的话用户会以为根本没调模型；被 Max Tokens
          // 截断的候选仍是候选，但要和「已生成」一起说，别连弹两条提示。
          var extra = payload.cached ? ' ' + t('conversion.draftCached') : '';
          if (payload.truncated) extra += ' ' + t('conversion.draftTruncated');
          toast(t('conversion.draftDone') + ' — ' + (payload.model || '') +
            ' (' + (payload.elapsedMs || 0) + 'ms)' + extra,
            payload.truncated ? 'warn' : 'ok');
        }

        return postSse(btn.dataset.action + '/stream', function (text) {
          streamRaw += text;
          scheduleSync();
        }).then(function (payload) {
          if (payload === null) {
            return postJson(btn.dataset.action);
          }
          return payload;
        }).then(applyPayload).catch(function (err) {
          restoreEditor();
          toast(describeError(err), 'danger');
        });
      });
    });
  }


  /**
   * 语法检查：把编辑器里的当前内容发到目标库上真建一次再删掉。
   *
   * 发的是编辑器内容而不是服务端重新推导的 SQL —— 用户手改过的地方才是最需要
   * 验的地方。会写目标库，所以必须先 confirm。
   */
  function bindValidateSql(btn) {
    btn.addEventListener('click', function (e) {
      e.preventDefault();
      var editor = document.getElementById('override-sql');
      var out = document.getElementById('validate-result');
      if (!editor) return;
      if (!editor.value.trim()) {
        toast(t('error.override.empty'), 'danger');
        return;
      }
      // JyncDialog.confirm 是异步回调，与 window.confirm 的同步返回不同：
      // 首次点击只负责弹窗，确认后的动作收进 doValidate 由回调触发。
      var doValidate = function () {
        if (out) out.innerHTML = '';

        withBusy(btn, busyLabel(btn), function () {
          return postJson(btn.dataset.action, JSON.stringify({
            kind: btn.dataset.kind,
            name: btn.dataset.name,
            sql: editor.value
          }), true).then(function (payload) {
            var kind = payload.success ? 'ok' : 'danger';
            toast(t(payload.success ? 'conversion.validateOk' : 'conversion.validateFailed'), kind);

            if (!out) return;
            var alert = document.createElement('div');
            alert.className = 'alert alert-' + kind;
            alert.appendChild(icon(payload.success ? 'check-circle-fill' : 'x-circle-fill'));

            var body = document.createElement('div');
            body.className = 'alert-body';
            var head = document.createElement('strong');
            head.textContent = t(payload.success
              ? 'conversion.validateOk' : 'conversion.validateFailed');
            body.appendChild(head);

            // 失败时目标库自己的报错最有用；message 也可能是 i18n key，t() 找不到时原样返回。
            // 服务端会拼 "key: 驱动原始报错"，先在第一个 ": " 处拆开：key 部分走翻译，
            // 驱动细节原样附上（t() 未命中时返回原文，拆开再拼回是无损的）。
            if (!payload.success && payload.message) {
              var detail = document.createElement('div');
              detail.className = 'small mono';
              var msg = String(payload.message);
              var cut = msg.indexOf(': ');
              detail.textContent = cut > -1
                ? t(msg.slice(0, cut)) + msg.slice(cut)
                : t(msg);
              body.appendChild(detail);
            }
            // 即使通过也要显示 caveats：「目标库接受了」和「行为一致」是两件事
            (payload.caveats || []).forEach(function (c) {
              var line = document.createElement('div');
              line.className = 'small muted';
              line.textContent = t(c);
              body.appendChild(line);
            });
            alert.appendChild(body);
            out.appendChild(alert);
          }).catch(function (err) {
            toast(describeError(err), 'danger');
          });
        });
      };
      if (btn.dataset.confirm) {
        JyncDialog.confirm(btn.dataset.confirm, doValidate);
        return;
      }
      doValidate();
    });
  }


  /* ─── 默认口令横幅 ──────────────────────────────────────── */

  /**
   * 关掉「仍在用默认口令」的横幅。
   *
   * 记在 sessionStorage 而不是 localStorage：关掉只对本次会话有效，浏览器一关
   * 状态就没了，下次打开继续提示。口令真的改了之后服务端不再渲染这条横幅，
   * 所以这里不需要、也不应该提供永久关闭。
   */
  function bindDefaultPwDismiss(btn) {
    btn.addEventListener('click', function () {
      var banner = btn.closest('.default-pw-banner');
      if (banner) banner.remove();
      try {
        sessionStorage.setItem('jync-pw-banner-dismissed', '1');
      } catch (e) { /* 隐私模式：写不进去，本次点击仍然生效 */ }
    });
  }


  /* ─── 变更日志的刷新 ────────────────────────────────────── */

  var LOG_AUTO_KEY = 'jync-log-auto-refresh';

  var LOG_AUTO_INTERVAL = 5000;
  try {
    // 一次性迁移：SyncTool 时代的自动刷新偏好，搬完即删
    var legacyAuto = localStorage.getItem('synctool-log-auto-refresh');
    if (legacyAuto !== null) {
      if (localStorage.getItem(LOG_AUTO_KEY) === null) {
        localStorage.setItem(LOG_AUTO_KEY, legacyAuto);
      }
      localStorage.removeItem('synctool-log-auto-refresh');
    }
  } catch (e) { /* 隐私模式：偏好回到默认值（开） */ }


  /**
   * 变更日志页的手动刷新 + 自动刷新。
   *
   * 这一页是服务端渲染的一次快照：同步在后台一直往日志里写，页面却停在你打开
   * 它的那一刻。所以要么自己刷，要么给它一个会刷的理由。
   *
   * 不用 location.reload()：整页重载会闪、会把滚动位置弹回顶部、正在读的错误
   * 详情会被打断。这里重新取一次「当前 URL」（projectId、page 都在里面），
   * 只把卡片和计数换掉。表格怎么画仍然只有 Thymeleaf 一份，这里一行渲染逻辑
   * 都不复制。
   */
  function bindLogRefresh(btn) {
    var card = document.getElementById('log-card');
    if (!card) return;

    var countEl = document.getElementById('log-count');
    var stampEl = document.getElementById('log-updated');
    var autoBtn = document.querySelector('[data-role="log-auto"]');
    var icon = btn.querySelector('.ico');
    var timer = null;
    var inFlight = false;

    function stamp() {
      if (!stampEl) return;
      var tpl = stampEl.dataset.tpl || '{0}';
      stampEl.textContent = tpl.replace('{0}', new Date().toLocaleTimeString());
      stampEl.hidden = false;
    }

    function refresh(isAuto) {
      // 上一轮还没回来就跳过这一轮：网络慢的时候不该把请求越堆越多
      if (inFlight) return;
      // 自动刷新每 5 秒整体替换卡片内容。用户正在跳页输入框里打字、或刚展开每页条数
      // 下拉时，替换 innerHTML 会抹掉输入到一半的数字、关掉下拉、抢走焦点 —— 分页条
      // 等于周期性「失灵」。交互期间跳过这一拍：翻页/改条数本来就会整页跳转，这里
      // 只需不打断尚未提交的操作。
      if (isAuto) {
        var active = document.activeElement;
        if (active && card.contains(active)) return;
      }
      inFlight = true;
      if (icon) icon.classList.add('spinning');

      // 只取卡片片段（服务端只渲染 #log-card），整页壳与内联字典不再每 5 秒重传。
      // 仍是服务端同一条 Thymeleaf 渲染路径，既没有 JSON 也没有第二份渲染逻辑。
      // pathname + search, not href: appending after an existing '#anchor' would put the
      // parameter in the fragment and quietly fall back to a full-page fetch.
      var refreshUrl = window.location.pathname + window.location.search;
      refreshUrl += (refreshUrl.indexOf('?') >= 0 ? '&' : '?') + 'fragment=log-card';
      fetch(refreshUrl, { cache: 'no-store' })
        .then(function (response) {
          // 服务端明确报错（5xx 等）时不解析、更不重载：自动刷新每 5 秒一轮，
          // 重载过去多半还是错误页，等于把整页变成重载循环。抛给下方 catch，
          // 与网络抖动同样处理——保留用户正在看的表格，下一轮再试。
          // （会话过期不走这里：重定向被 fetch 跟随，回来的是 200 的登录页，
          // 由下面「找不到 log-card 就重载」的分支处理。）
          if (!response.ok) throw new Error('HTTP ' + response.status);
          return response.text();
        })
        .then(function (html) {
          var fresh = new DOMParser().parseFromString(html, 'text/html');
          var freshCard = fresh.getElementById('log-card');
          // 取回来的不是日志页，说明会话过期、安全层把它换成了登录页。
          // 和 postJson 里一样重载当前 URL，让安全层自己决定跳到哪儿。
          if (!freshCard) {
            window.location.reload();
            return;
          }
          card.innerHTML = freshCard.innerHTML;
          // The pager lives inside this card, so replacing innerHTML discards its bound
          // listeners (size dropdown, jump input). Re-bind the freshly inserted bar or those
          // controls silently stop working after the first refresh.
          card.querySelectorAll('[data-role="pager"]').forEach(bindPager);
          // The badge lives in the page header, outside #log-card; the fragment carries a
          // hidden mirror so the count keeps updating after an auto refresh.
          var freshCount = fresh.getElementById('log-count')
            || fresh.getElementById('log-count-mirror');
          if (countEl && freshCount) countEl.textContent = freshCount.textContent;
          stamp();
        })
        .catch(function () {
          // 网络抖一下不值得清空用户正在看的表格，保留原样，下一轮再试
        })
        .then(function () {
          inFlight = false;
          if (icon) icon.classList.remove('spinning');
        });
    }

    function stop() {
      if (timer) {
        clearInterval(timer);
        timer = null;
      }
    }

    /** 默认开启：没存过就是开。存过 'off' 才关。 */
    function autoOn() {
      if (!autoBtn || autoBtn.disabled) return false;
      try {
        return localStorage.getItem(LOG_AUTO_KEY) !== 'off';
      } catch (e) {
        return true; // 隐私模式：记不住选择，那就按默认来
      }
    }

    function applyAuto() {
      var on = autoOn();
      if (autoBtn) autoBtn.classList.toggle('is-on', on);
      stop();
      // 页面在后台时刷新纯属浪费流量，切回来再补
      if (on && !document.hidden) {
        timer = setInterval(function () { refresh(true); }, LOG_AUTO_INTERVAL);
      }
    }

    btn.addEventListener('click', function () { refresh(); });

    if (autoBtn) {
      autoBtn.addEventListener('click', function () {
        var next = autoOn() ? 'off' : 'on';
        try {
          localStorage.setItem(LOG_AUTO_KEY, next);
        } catch (e) { /* 隐私模式：本次点击仍然生效，只是记不住 */ }
        applyAuto();
        if (next === 'on') refresh();
      });
    }

    document.addEventListener('visibilitychange', function () {
      var wasOn = timer !== null;
      applyAuto();
      // 回到前台时先补一次，不让用户对着一屏旧数据等满一个间隔
      if (!document.hidden && !wasOn && autoOn()) refresh();
    });

    applyAuto();
  }


  /**
   * 变更日志筛选的日期范围选择器：同一张日历上第一次点开始日、第二次点结束日。
   * 选中结果写进同字段里的隐藏 etlFrom/etlTo；显示框只负责展示（提交的是隐藏字段）。
   */
  function bindRangeDatePickers() {
    document.querySelectorAll('[data-role="range-date-field"]').forEach(function (field) {
      var input = field.querySelector('[data-role="range-date"]');
      var pop = field.querySelector('[data-role="date-pop"]');
      var holder = field.closest('.field');
      if (!input || !pop || !holder) return;
      // The hidden bound fields default to the change-log names; other pages (audits)
      // carry their own parameter names in data attributes.
      var fromName = field.getAttribute('data-from-name') || 'etlFrom';
      var toName = field.getAttribute('data-to-name') || 'etlTo';
      var fromInput = holder.querySelector('input[name="' + fromName + '"]');
      var toInput = holder.querySelector('input[name="' + toName + '"]');
      if (!fromInput || !toInput) return;

      var lang = document.documentElement.getAttribute('lang') || 'zh-CN';
      var today = new Date();
      var todayIso = isoOf(today);
      var view = new Date(today.getFullYear(), today.getMonth(), 1);
      var from = fromInput.value || '';
      var to = toInput.value || '';
      var pendingStart = null;
      document.body.appendChild(pop);
      input.setAttribute('aria-haspopup', 'dialog');
      pop.setAttribute('role', 'dialog');

      function isoOf(d) {
        var pad = function (n) { return (n < 10 ? '0' : '') + n; };
        return d.getFullYear() + '-' + pad(d.getMonth() + 1) + '-' + pad(d.getDate());
      }
      function parseIso(value) {
        var m = /^(\d{4})-(\d{2})-(\d{2})$/.exec(value || '');
        if (!m) return null;
        var d = new Date(+m[1], +m[2] - 1, +m[3]);
        return isNaN(d.getTime()) ? null : d;
      }
      function monthKey(d) { return d.getFullYear() * 12 + d.getMonth(); }
      function sync() {
        input.value = from && to ? (from + ' ~ ' + to)
          : (from ? '\u2265 ' + from : (to ? '\u2264 ' + to : ''));
        fromInput.value = from;
        toInput.value = to;
      }
      function labelledButton(label, cls) {
        var b = document.createElement('button');
        b.type = 'button';
        if (cls) b.className = cls;
        b.setAttribute('aria-label', label);
        b.textContent = label;
        return b;
      }

      function render() {
        pop.textContent = '';
        var head = document.createElement('div');
        head.className = 'date-pop-head';
        var prevYear = labelledButton(t('date.prevYear'), 'date-nav');
        prevYear.textContent = '\u00ab';
        var prev = labelledButton(t('date.prevMonth'), 'date-nav');
        prev.innerHTML = '<svg class="ico" aria-hidden="true"><use href="#chevron-left"/></svg>';
        var next = labelledButton(t('date.nextMonth'), 'date-nav');
        next.innerHTML = '<svg class="ico" aria-hidden="true"><use href="#chevron-right"/></svg>';
        var nextYear = labelledButton(t('date.nextYear'), 'date-nav');
        nextYear.textContent = '\u00bb';
        next.disabled = monthKey(view) >= monthKey(today);
        nextYear.disabled = view.getFullYear() >= today.getFullYear();
        var title = document.createElement('div');
        title.className = 'date-pop-title';
        title.textContent = new Intl.DateTimeFormat(lang, { year: 'numeric', month: 'long' })
            .format(view);
        head.appendChild(prevYear);
        head.appendChild(prev);
        head.appendChild(title);
        head.appendChild(next);
        head.appendChild(nextYear);
        pop.appendChild(head);

        var week = document.createElement('div');
        week.className = 'date-week';
        var weekFmt = new Intl.DateTimeFormat(lang, { weekday: 'narrow' });
        for (var w = 0; w < 7; w++) {
          var label = document.createElement('span');
          label.textContent = weekFmt.format(new Date(2023, 0, 1 + w));
          week.appendChild(label);
        }
        pop.appendChild(week);

        var grid = document.createElement('div');
        grid.className = 'date-grid';
        var lead = new Date(view.getFullYear(), view.getMonth(), 1).getDay();
        var days = new Date(view.getFullYear(), view.getMonth() + 1, 0).getDate();
        for (var i = 0; i < lead; i++) {
          grid.appendChild(document.createElement('span'));
        }
        for (var d = 1; d <= days; d++) {
          var day = new Date(view.getFullYear(), view.getMonth(), d);
          var value = isoOf(day);
          var btn = document.createElement('button');
          btn.type = 'button';
          btn.className = 'date-day';
          btn.textContent = String(d);
          btn.setAttribute('aria-label', value);
          if (value > todayIso) btn.disabled = true;
          if (value === todayIso) btn.classList.add('is-today');
          if (value === from || value === to || value === pendingStart) {
            btn.classList.add('is-selected');
          } else if (from && value > from
              && ((to && value < to) || (!to && pendingStart && value < pendingStart))) {
            btn.classList.add('is-in-range');
          }
          btn.addEventListener('click', (function (v) {
            return function () {
              if (!pendingStart) {
                // First click of a range: only the start, keep the calendar open.
                pendingStart = v;
                from = v;
                to = '';
                sync();
                render();
                place();
                return;
              }
              var a = pendingStart;
              var b = v;
              if (b < a) { var swap = a; a = b; b = swap; }
              from = a;
              to = b;
              pendingStart = null;
              sync();
              close();
              input.focus();
            };
          })(value));
          grid.appendChild(btn);
        }
        pop.appendChild(grid);

        var foot = document.createElement('div');
        foot.className = 'date-pop-foot';
        var clear = labelledButton(t('date.clear'), 'date-foot-btn');
        clear.addEventListener('click', function () {
          from = '';
          to = '';
          pendingStart = null;
          sync();
          close();
          input.focus();
        });
        foot.appendChild(clear);
        pop.appendChild(foot);

        prevYear.addEventListener('click', function () {
          view = new Date(view.getFullYear() - 1, view.getMonth(), 1);
          render();
          place();
        });
        prev.addEventListener('click', function () {
          view = new Date(view.getFullYear(), view.getMonth() - 1, 1);
          render();
          place();
        });
        next.addEventListener('click', function () {
          view = new Date(view.getFullYear(), view.getMonth() + 1, 1);
          render();
          place();
        });
        nextYear.addEventListener('click', function () {
          view = new Date(view.getFullYear() + 1, view.getMonth(), 1);
          render();
          place();
        });
      }

      function place() {
        var rect = input.getBoundingClientRect();
        var width = pop.offsetWidth || 300;
        var height = pop.offsetHeight || 330;
        var left = Math.max(8, Math.min(rect.left, window.innerWidth - width - 8));
        var top = rect.bottom + 8;
        if (top + height > window.innerHeight - 8) {
          top = Math.max(8, rect.top - height - 8);
        }
        pop.style.left = left + 'px';
        pop.style.top = top + 'px';
      }

      function open() {
        if (!pop.hidden) return;
        var anchor = parseIso(from) || today;
        view = new Date(anchor.getFullYear(), anchor.getMonth(), 1);
        pendingStart = null;
        pop.hidden = false;
        render();
        place();
      }
      function close() {
        if (pop.hidden) return;
        pop.hidden = true;
      }
      function toggle() {
        if (pop.hidden) open();
        else close();
      }

      input.addEventListener('click', function (e) {
        e.stopPropagation();
        toggle();
      });
      field.addEventListener('keydown', function (e) {
        if (e.key === 'Escape' && !pop.hidden) {
          e.stopPropagation();
          close();
          input.focus();
        } else if ((e.key === 'Enter' || e.key === ' ') && e.target === input) {
          e.preventDefault();
          open();
        }
      });
      pop.addEventListener('keydown', function (e) {
        if (e.key === 'Escape') {
          e.stopPropagation();
          close();
          input.focus();
        }
      });
      // Capture phase, same reason as the purge picker: the day/nav handlers re-render
      // the panel, detaching the clicked node before the bubble phase would check it.
      document.addEventListener('click', function (e) {
        if (pop.hidden) return;
        if (pop.contains(e.target) || field.contains(e.target)) return;
        close();
      }, true);
      window.addEventListener('scroll', close, true);
      window.addEventListener('resize', close);
      sync();
    });
  }


  function bindLogPurge() {
    var modal = document.getElementById('log-purge-modal');
    if (!modal) return;
    var url = modal.getAttribute('data-purge-url');
    var dateInput = modal.querySelector('[data-role="purge-date"]');
    var confirmBtn = modal.querySelector('[data-role="purge-confirm"]');
    if (!url || !dateInput || !confirmBtn) return;
    var datePicker = bindPurgeDatePicker(modal, dateInput);
    // 面板缺失时至少还能手动输入，不至于把只读框配成死路
    if (!datePicker) dateInput.removeAttribute('readonly');
    // 快捷筹码：7/30/90 天前，一键填日期（不超过服务端给的上限）。
    modal.querySelectorAll('[data-purge-days]').forEach(function (chip) {
      chip.addEventListener('click', function () {
        var days = parseInt(chip.getAttribute('data-purge-days'), 10);
        if (!days) return;
        var d = new Date();
        d.setDate(d.getDate() - days);
        var pad = function (n) { return (n < 10 ? '0' : '') + n; };
        var iso = d.getFullYear() + '-' + pad(d.getMonth() + 1) + '-' + pad(d.getDate());
        var max = dateInput.getAttribute('max');
        dateInput.value = (max && iso > max) ? max : iso;
        if (datePicker) datePicker.close();
      });
    });
    var busy = false;
    var confirmLabel = confirmBtn.textContent;
    function setBusy(on) {
      busy = on;
      confirmBtn.disabled = on;
      // 按日期删除可能要处理几十万行，接口不是瞬回的。禁用按钮而不改文案时，
      // 整个弹窗看起来和没点一样 —— 用户会以为按钮坏了，稍等无果就去刷新。
      confirmBtn.textContent = on ? t('log.purge.busy') : confirmLabel;
    }
    confirmBtn.addEventListener('click', function () {
      if (busy) return;
      var day = dateInput.value;
      if (!day) {
        // 之前这里是静默 return：没选日期时点「删除」没有任何反馈，用户只会
        // 认为这个删除功能不可用。明确指出缺什么，并直接把日历面板打开。
        toast(t('log.purge.date.required'), 'warn');
        if (datePicker) datePicker.open(); else dateInput.focus();
        return;
      }
      var body = new URLSearchParams();
      body.set('date', day);
      modal.querySelectorAll('input[data-purge-scope]').forEach(function (input) {
        if (input.value) body.set(input.name, input.value);
      });
      setBusy(true);
      postJson(url, body).then(function (res) {
        if (res && res.success) {
          setBusy(false);
          setModalOpen('log-purge-modal', false);
          toast(res.message, 'ok');
          // 列表与计数都变了；稍等让提示被看见再刷新。
          window.setTimeout(function () { window.location.reload(); }, 900);
        } else {
          setBusy(false);
          toast((res && res.message) || t('error.unexpected'), 'danger');
        }
      }).catch(function () {
        setBusy(false);
        toast(t('error.network'), 'danger');
      });
    });
  }


  function bindUserMenu() {
    var groups = document.querySelectorAll('.nav-group');

    function closeAll(except) {
      groups.forEach(function (g) {
        if (g === except) return;
        g.classList.remove('open');
        var t = g.querySelector('.nav-trigger');
        if (t) t.setAttribute('aria-expanded', 'false');
      });
    }

    groups.forEach(function (group) {
      var trigger = group.querySelector('.nav-trigger');
      if (!trigger) return;
      trigger.addEventListener('click', function (e) {
        e.stopPropagation();
        var willOpen = !group.classList.contains('open');
        closeAll(group);
        group.classList.toggle('open', willOpen);
        trigger.setAttribute('aria-expanded', String(willOpen));
      });
      // 桌面鼠标移出后清掉点击留下的展开态，避免再次悬停状态错乱
      group.addEventListener('mouseleave', function () {
        group.classList.remove('open');
        trigger.setAttribute('aria-expanded', 'false');
      });
      // 选中菜单项（打开弹窗 / 提交退出）后收起下拉
      group.querySelectorAll('.menu-item').forEach(function (item) {
        item.addEventListener('click', function () { closeAll(); });
      });
    });
    document.addEventListener('click', function (e) {
      if (!e.target.closest || !e.target.closest('.nav-group')) closeAll();
    });
    document.addEventListener('keydown', function (e) {
      if (e.key === 'Escape') closeAll();
    });

  }

  /* ─── 连接健康点（数据库连接页，仅管理员） ──────────────────
     页面渲染完后每个分组各问一次，不进轮询。服务端缓存 60 秒，所以来回翻页、
     多人同时打开都不会叠加探测；「检测全部」带 refresh=true 强制重测。
     探测失败只在单元格里显示，不影响页面上任何其他操作。 */

  function bindDatabaseHealth() {
    var cfg = document.getElementById('db-health');
    if (!cfg) return;
    var url = cfg.getAttribute('data-health-url');
    if (!url) return;
    var labels = {
      ok: cfg.getAttribute('data-ok') || 'OK',
      fail: cfg.getAttribute('data-fail') || 'Unreachable',
      checking: cfg.getAttribute('data-checking') || 'Checking',
      timeout: cfg.getAttribute('data-timeout') || 'Timed out',
      invalid: cfg.getAttribute('data-invalid') || 'Connection no longer valid',
      unknown: cfg.getAttribute('data-unknown') || 'Not checked'
    };

    // 一个分组 = 一张连接卡片；按钮属于哪张卡就只测哪张卡的可见行。
    var groups = [];
    document.querySelectorAll('[data-health-id]').forEach(function (cell) {
      var card = cell.closest('.card');
      if (!card) return;
      if (groups.indexOf(card) < 0) groups.push(card);
    });
    if (!groups.length) return;

    function paint(cell, state, text, latency) {
      var box = cell.querySelector('.health');
      if (!box) return;
      box.className = 'health is-' + state;
      var label = box.querySelector('.health-text');
      if (label) label.textContent = text;
      var extra = box.querySelector('.health-latency');
      if (latency) {
        if (!extra) {
          extra = document.createElement('span');
          extra.className = 'health-latency';
          box.appendChild(extra);
        }
        extra.textContent = latency;
      } else if (extra) {
        extra.parentNode.removeChild(extra);
      }
    }

    function load(card, force) {
      var cells = card.querySelectorAll('[data-health-id]');
      if (!cells.length) return;
      // 连点「检测全部」不排队：同一张卡同时只允许一次在途请求。
      if (card.getAttribute('data-health-busy') === '1') return;
      card.setAttribute('data-health-busy', '1');
      var ids = [];
      for (var i = 0; i < cells.length; i++) {
        var id = cells[i].getAttribute('data-health-id');
        if (ids.indexOf(id) < 0) ids.push(id);
      }
      cells.forEach(function (cell) {
        paint(cell, 'checking', labels.checking, null);
        cell.removeAttribute('title');
      });

      var query = url + '?ids=' + encodeURIComponent(ids.join(','));
      if (force) query += '&refresh=true';
      fetch(query, { headers: { 'Accept': 'application/json' } })
        .then(function (response) {
          if (response.status === 401 || response.redirected) {
            // Session expired: reload so the security layer sends the page to sign-in (or a
            // fresh token) instead of leaving every cell stuck at "not checked".
            window.location.reload();
            return null;
          }
          if (!response.ok) throw new Error('health ' + response.status);
          return response.json();
        })
        .then(function (list) {
          if (!list) return;
          var byId = {};
          (list || []).forEach(function (item) { byId[String(item.id)] = item; });
          cells.forEach(function (cell) {
            var item = byId[cell.getAttribute('data-health-id')];
            if (!item) return;
            if (item.ok) {
              paint(cell, 'ok', labels.ok, item.elapsedMs >= 0 ? item.elapsedMs + ' ms' : null);
            } else {
              paint(cell, 'fail', labels.fail, null);
              var reason = item.message === 'error.db.health.timeout' ? labels.timeout
                : item.message === 'error.db.health.invalid' ? labels.invalid
                : (item.message || '');
              if (reason) cell.setAttribute('title', reason);
            }
          });
          card.removeAttribute('data-health-busy');
        })
        .catch(function () {
          // 请求失败（会话过期/网络/5xx）：单元格恢复到「未检测」，避免永远停在「检测中」。
          cells.forEach(function (cell) {
            paint(cell, 'unknown', labels.unknown, null);
            cell.removeAttribute('title');
          });
          card.removeAttribute('data-health-busy');
        });
    }

    groups.forEach(function (card) {
      load(card, false);
      var button = card.querySelector('[data-health-refresh]');
      if (button) {
        button.addEventListener('click', function () { load(card, true); });
      }
    });
  }

  /* ─── 分页条 ──────────────────────────────────────────────
     页码和省略号都是服务端渲染好的链接，这里只接两个拼 URL 的控件：
     每页条数下拉（改条数回到第 1 页）和跳页输入（回车或失焦跳转，越界夹住）。 */

  // 片段刷新（ETL 列表后台替换 #etl-live）后，客户端需要重新绑定新插入的分页条。
  window.JyncBindPager = bindPager;


  function bindPager(bar) {
    var base = bar.dataset.base;
    var sep = bar.dataset.sep;
    var sizeSel = bar.querySelector('.pager-size');
    var jump = bar.querySelector('.pager-jump-input');

    function go(page, size) {
      window.location.href = base + sep + 'page=' + page + '&size=' + size;
    }
    function commitJump() {
      var max = parseInt(jump.max, 10);
      var n = parseInt(jump.value, 10);
      if (isNaN(n)) { jump.value = ''; return; }
      if (!isNaN(max)) { n = Math.min(n, max); }
      go(Math.max(1, n), sizeSel ? sizeSel.value : 20);
    }

    if (sizeSel) {
      sizeSel.addEventListener('change', function () { go(1, sizeSel.value); });
    }
    if (jump) {
      jump.addEventListener('keydown', function (e) {
        if (e.key === 'Enter' || e.keyCode === 13) { commitJump(); }
      });
      jump.addEventListener('change', commitJump);
    }
  }

  /* 日志型 CDC 策略值集合，与后端 CaptureStrategy.isLogCdc() 同口径：
     Binlog / LogMiner / PG 逻辑复制 / SQL Server CDC。B8 破坏性切换确认、
     轮询字段联动、运行控制联动三处共用这张表 —— 少写一个值，页面口径就和
     服务端分叉：PG/SQLServer CDC 项目加载后轮询死配置卡被翻回可见、
     立即同步帮助文案错位，切到这些策略也不弹二次确认。 */


  /* ─── 即时提示浮层 ──────────────────────────────────────── */

  /**
   * 表格行内小图标的悬停提示（模板里用 data-tip 标注文案）。
   *
   * 不用原生 <title>：它要等系统悬停延时（约 1 秒）才弹，样式也跟随系统。也不用
   * .tip-body 的绝对定位：图标在 .tbl-wrap（overflow-x: auto）和 .card
   * （overflow: hidden）里面，气泡会被裁掉。这里把气泡挂到 body 上、用 fixed 按图标
   * 的位置摆放：悬停或键盘聚焦立刻出现，配色沿用 .tip-body 的深底浅字，页面一滚动
   * 就收起（fixed 坐标不会跟着滚）。
   */
  function bindInstantTips() {
    var bubble = null;

    function bubbleEl() {
      if (!bubble) {
        bubble = document.createElement('div');
        bubble.className = 'tip-body tip-float';
        bubble.setAttribute('role', 'tooltip');
        document.body.appendChild(bubble);
      }
      return bubble;
    }

    function hide() {
      if (bubble) { bubble.classList.remove('is-on'); }
    }

    function show(host) {
      var text = host.getAttribute('data-tip');
      if (!text) { return; }
      var tip = bubbleEl();
      var plain = host.getAttribute('data-tip-style') === 'plain';
      tip.textContent = text;
      tip.classList.toggle('plain-tip', plain);
      tip.classList.remove('is-above', 'is-below');
      tip.classList.add('is-on');
      var rect = host.getBoundingClientRect();
      var gap = plain ? 10 : 8;
      var left;
      var top;
      if (plain) {
        // Project names open a real bubble below the name. The caret is measured from
        // the host's centre, then the bubble is clamped inside the viewport; if the
        // bottom edge would overflow, it flips above and the caret follows.
        left = rect.left + rect.width / 2 - tip.offsetWidth / 2;
        left = Math.max(gap, Math.min(left, window.innerWidth - tip.offsetWidth - gap));
        var above = false;
        top = rect.bottom + gap;
        if (top + tip.offsetHeight > window.innerHeight - gap) {
          top = rect.top - tip.offsetHeight - gap;
          above = true;
        }
        top = Math.max(gap, top);
        tip.classList.add(above ? 'is-above' : 'is-below');
        var arrowX = rect.left + rect.width / 2 - left;
        arrowX = Math.max(14, Math.min(tip.offsetWidth - 14, arrowX));
        tip.style.setProperty('--tip-arrow-x', arrowX + 'px');
      } else {
        left = rect.right + gap;
        if (left + tip.offsetWidth > window.innerWidth - gap) {
          left = Math.max(gap, rect.left - gap - tip.offsetWidth);
        }
        top = rect.top + (rect.height - tip.offsetHeight) / 2;
        top = Math.max(gap, Math.min(top, window.innerHeight - tip.offsetHeight - gap));
      }
      tip.style.left = left + 'px';
      tip.style.top = top + 'px';
    }

    // Delegated instead of bound per host at load: the 2-second progress refresh and the CDC
    // card replace innerHTML, so a host created (or re-created) after DOMContentLoaded would
    // otherwise have no tooltip at all. `closest` is avoided for the old in-house browsers.
    function tipHost(node) {
      while (node && node.getAttribute) {
        if (node.getAttribute('data-tip')) { return node; }
        node = node.parentNode;
      }
      return null;
    }

    document.addEventListener('mouseover', function (e) {
      var host = tipHost(e.target);
      if (host) { show(host); }
    });
    document.addEventListener('mouseout', function (e) {
      var host = tipHost(e.target);
      if (!host) { return; }
      var to = e.relatedTarget;
      if (to && host.contains && host.contains(to)) { return; }
      hide();
    });
    document.addEventListener('focusin', function (e) {
      var host = tipHost(e.target);
      if (host) { show(host); }
    });
    document.addEventListener('focusout', function (e) {
      if (tipHost(e.target)) { hide(); }
    });
    window.addEventListener('scroll', hide, true);
    window.addEventListener('resize', hide);
  }


  /**
   * 变更日志里的错误详情气泡：只给错误行，浅底红字、带向上/向下小三角的聊天框。
   * 默认在错误文字下方居中；下方空间不足时翻到上方。气泡可停留、可选中复制，
   * 鼠标移入气泡不会立刻消失；移出后短暂延迟再收起。
   */
  function bindErrorDetailTips() {
    var bubble = null;
    var textBox = null;
    var currentHost = null;
    var hideTimer = null;

    function bubbleEl() {
      if (!bubble) {
        bubble = document.createElement('div');
        bubble.className = 'tip-body tip-float error-tip';
        bubble.setAttribute('role', 'tooltip');
        textBox = document.createElement('div');
        textBox.className = 'error-tip-text';
        bubble.appendChild(textBox);
        document.body.appendChild(bubble);
        bubble.addEventListener('mouseenter', cancelHide);
        bubble.addEventListener('mouseleave', scheduleHide);
      }
      return bubble;
    }

    function cancelHide() {
      if (hideTimer) {
        clearTimeout(hideTimer);
        hideTimer = null;
      }
    }

    function hide() {
      cancelHide();
      currentHost = null;
      if (bubble) { bubble.classList.remove('is-on'); }
    }

    function scheduleHide() {
      cancelHide();
      hideTimer = setTimeout(hide, 220);
    }

    function show(host) {
      var text = host.getAttribute('data-error-tip');
      if (!text) { return; }
      cancelHide();
      currentHost = host;
      var tip = bubbleEl();
      textBox.textContent = text;
      tip.classList.remove('is-above', 'is-below');
      tip.classList.add('is-on');
      // Measure with the content in place and at its natural width/height.
      var rect = host.getBoundingClientRect();
      var gap = 12;
      var left = rect.left + rect.width / 2 - tip.offsetWidth / 2;
      left = Math.max(gap, Math.min(left, window.innerWidth - tip.offsetWidth - gap));
      var above = false;
      var top = rect.bottom + gap;
      if (top + tip.offsetHeight > window.innerHeight - gap) {
        top = rect.top - tip.offsetHeight - gap;
        above = true;
      }
      if (top < gap) {
        top = gap;
      }
      tip.classList.add(above ? 'is-above' : 'is-below');
      tip.style.left = left + 'px';
      tip.style.top = top + 'px';
    }

    function hostOf(node) {
      while (node && node.getAttribute) {
        if (node.getAttribute('data-error-tip')) { return node; }
        node = node.parentNode;
      }
      return null;
    }

    document.addEventListener('mouseover', function (e) {
      var host = hostOf(e.target);
      if (host) { show(host); }
    });
    document.addEventListener('mouseout', function (e) {
      var host = hostOf(e.target);
      if (!host) { return; }
      var to = e.relatedTarget;
      if (to && ((host.contains && host.contains(to))
              || (bubble && bubble.contains(to)))) {
        return;
      }
      scheduleHide();
    });
    document.addEventListener('focusin', function (e) {
      var host = hostOf(e.target);
      if (host) { show(host); }
    });
    document.addEventListener('focusout', function (e) {
      if (hostOf(e.target)) { scheduleHide(); }
    });
    // Keep the bubble usable: selecting text or scrolling inside it must not dismiss it.
    document.addEventListener('mousedown', function (e) {
      if (!bubble || !bubble.classList.contains('is-on')) { return; }
      if ((currentHost && currentHost.contains(e.target))
              || bubble.contains(e.target)) {
        return;
      }
      hide();
    });
    window.addEventListener('scroll', function (e) {
      if (bubble && bubble.contains(e.target)) { return; }
      hide();
    }, true);
    window.addEventListener('resize', hide);
  }

  /* ─── 注册到 window.Jync，供后续拆分文件与 app-init.js 引用 ─── */
  Jync.bindProtocolSelect = bindProtocolSelect;
  Jync.bindNavToggle = bindNavToggle;
  Jync.bindDonate = bindDonate;
  Jync.NAV_UPDATE_CACHE_KEY = NAV_UPDATE_CACHE_KEY;
  Jync.updatePromptVersion = updatePromptVersion;
  Jync.readNavUpdateCache = readNavUpdateCache;
  Jync.patchNavUpdateCache = patchNavUpdateCache;
  Jync.applyNavUpdateBadges = applyNavUpdateBadges;
  Jync.maybeReloadStaleVersionCard = maybeReloadStaleVersionCard;
  Jync.bindNavUpdateBadge = bindNavUpdateBadge;
  Jync.maybeShowUpdatePrompt = maybeShowUpdatePrompt;
  Jync.bindUpdatePrompt = bindUpdatePrompt;
  Jync.bindArtifactDismiss = bindArtifactDismiss;
  Jync.bindUpgrade = bindUpgrade;
  Jync.showDraftNotice = showDraftNotice;
  Jync.extractSqlPrefix = extractSqlPrefix;
  Jync.bindAiDraft = bindAiDraft;
  Jync.bindValidateSql = bindValidateSql;
  Jync.bindDefaultPwDismiss = bindDefaultPwDismiss;
  Jync.LOG_AUTO_KEY = LOG_AUTO_KEY;
  Jync.LOG_AUTO_INTERVAL = LOG_AUTO_INTERVAL;
  Jync.bindLogRefresh = bindLogRefresh;
  Jync.bindRangeDatePickers = bindRangeDatePickers;
  Jync.bindLogPurge = bindLogPurge;
  Jync.bindUserMenu = bindUserMenu;
  Jync.bindDatabaseHealth = bindDatabaseHealth;
  Jync.bindPager = bindPager;
  Jync.bindInstantTips = bindInstantTips;
  Jync.bindErrorDetailTips = bindErrorDetailTips;
})();
