/* ==========================================================================
   页面骨架与全局挂件：导航、更新提示、用户菜单、分页、即时提示。
   一键升级 / AI 起草 / 日志等按页脚本拆分在 app-chrome-upgrade.js、
   app-chrome-ai.js、app-chrome-logs.js。
   app.js 拆分文件之一：顶部从 window.Jync 取用前序文件的助手，
   文件末尾把自己的顶层名字注册回 Jync。代码本体为原样搬运。
   纯原生 JS(ES5)，不依赖任何框架，全部本地资源。
   ========================================================================== */
(function () {
  'use strict';

  var Jync = window.Jync;
  var getJson = Jync.getJson;
  var iconHtml = Jync.iconHtml;
  var postJson = Jync.postJson;
  var setModalOpen = Jync.setModalOpen;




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

  /** 供按页脚本（一键升级弹窗）在打开时收掉更新提示而不直接改本文件变量。 */
  function clearUpdatePromptVersion() {
    updatePromptVersion = null;
  }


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
  Jync.bindNavToggle = bindNavToggle;
  Jync.bindDonate = bindDonate;
  Jync.NAV_UPDATE_CACHE_KEY = NAV_UPDATE_CACHE_KEY;
  Jync.updatePromptVersion = updatePromptVersion;
  Jync.clearUpdatePromptVersion = clearUpdatePromptVersion;
  Jync.readNavUpdateCache = readNavUpdateCache;
  Jync.patchNavUpdateCache = patchNavUpdateCache;
  Jync.applyNavUpdateBadges = applyNavUpdateBadges;
  Jync.maybeReloadStaleVersionCard = maybeReloadStaleVersionCard;
  Jync.bindNavUpdateBadge = bindNavUpdateBadge;
  Jync.maybeShowUpdatePrompt = maybeShowUpdatePrompt;
  Jync.bindUpdatePrompt = bindUpdatePrompt;
  Jync.bindArtifactDismiss = bindArtifactDismiss;
  Jync.bindDefaultPwDismiss = bindDefaultPwDismiss;
  Jync.bindUserMenu = bindUserMenu;
  Jync.bindDatabaseHealth = bindDatabaseHealth;
  Jync.bindPager = bindPager;
  Jync.bindInstantTips = bindInstantTips;
  Jync.bindErrorDetailTips = bindErrorDetailTips;
})();
