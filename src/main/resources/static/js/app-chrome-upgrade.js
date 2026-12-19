/* ==========================================================================
   页面骨架与全局挂件：一键升级弹窗（仅 settings / dashboard 页面加载）。
   app-chrome.js 拆分出的按页脚本：顶部从 window.Jync 取用基础助手，
   文件末尾把公开入口注册回 Jync，供 app-init.js 挂接。
   纯原生 JS(ES5)，不依赖任何框架，全部本地资源。
   ========================================================================== */
(function () {
  'use strict';

  var Jync = window.Jync;
  var JyncDialog = Jync.JyncDialog;
  var clearUpdatePromptVersion = Jync.clearUpdatePromptVersion;
  var describeError = Jync.describeError;
  var el = Jync.el;
  var getJson = Jync.getJson;
  var postJson = Jync.postJson;
  var setModalOpen = Jync.setModalOpen;
  var t = Jync.t;
  var toast = Jync.toast;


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
        clearUpdatePromptVersion();
        setModalOpen(modal.id, true);
      }
    });
  }


  Jync.bindUpgrade = bindUpgrade;
})();
