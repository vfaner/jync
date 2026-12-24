/* ==========================================================================
   项目详情实时片段刷新：CDC 卡、进度、全量、fan-out、资源、Top 进程。
   app.js 拆分文件之一：顶部从 window.Jync 取用前序文件的助手，
   文件末尾把自己的顶层名字注册回 Jync。代码本体为原样搬运。
   纯原生 JS(ES5)，不依赖任何框架，全部本地资源。
   ========================================================================== */
(function () {
  'use strict';

  var Jync = window.Jync;
  var el = Jync.el;
  var t = Jync.t;


  /* ─── CDC 状态面板的片段刷新 ─────────────────────────────── */

  var CDC_REFRESH_INTERVAL = 5000;


  /**
   * 项目详情页 #cdc-card 的 5 秒自动刷新，照抄 bindLogRefresh 的片段替换模式，
   * 但取的不是整页而是轻量片段端点 /projects/<id>/cdc-card（URL 由服务端渲染在
   * 卡片的 data-refresh-url 上）：整页模型每取一次都会对**在线源库**重跑对象
   * 列举（慢源库一轮可达 ~15s），每个打开的标签页 5 秒一发撑不住。片段响应
   * 就是这张卡片本身（根节点仍带 id="cdc-card"），DOMParser 解析后按 id 取卡
   * 换 innerHTML 的机制不变——面板怎么画仍然只有 Thymeleaf 一份，这里不复制
   * 任何渲染逻辑；页面其余部分（表单、按钮、滚动位置）不受影响。
   *
   * 与 log 刷新的差异：没有手动开关（面板小、请求就是一次轻量 GET），页面隐藏时
   * 暂停（visibilitychange，同款），回到前台先补一次。上一轮未返回时跳过本轮，
   * 网络慢也不会把请求越堆越多。
   */
  function bindCdcRefresh() {
    bindCardRefresh('cdc-card', null);
    // 消息队列目标卡只换「消费者 / 已发送」两行：健康徽标的一次性探测绑定在加载时
    // 的单元格上，整卡替换会把它打回「未检测」。
    bindCardRefresh('mq-target-card', ['mq-target-consumer', 'mq-target-sent']);
  }


  /**
   * swapRowIds 为 null 时整卡替换（CDC 面板）；否则只按 id 替换列出的行，
   * 卡片里其余节点（按钮、健康徽标）保持原样。
   */
  function bindCardRefresh(cardId, swapRowIds) {
    var card = document.getElementById(cardId);
    if (!card) return;

    /** Stamp the client-side refresh clock without making the HTML differ every poll. */
    function stampRefreshTime(root) {
      var target = root && root.querySelector
          ? root.querySelector('[data-refresh-stamp] .wf-refresh-time') : null;
      if (!target) return;
      var now = new Date();
      function pad(n) { return n < 10 ? '0' + n : '' + n; }
      target.textContent = pad(now.getHours()) + ':' + pad(now.getMinutes())
          + ':' + pad(now.getSeconds());
    }
    stampRefreshTime(card);
    // The server renders its initial time; polling compares DOM without the clock.
    function alignRefreshStamp(freshCard) {
      var fresh = freshCard.querySelector('[data-refresh-stamp] .wf-refresh-time');
      var current = card.querySelector('[data-refresh-stamp] .wf-refresh-time');
      if (fresh && current) fresh.textContent = current.textContent;
    }

    var timer = null;
    var inFlight = false;
    var stopped = false;
    // 片段端点 URL 以服务端渲染的 data-refresh-url 为准（含 context path）；
    // 万一缺失就按详情页路径拼一个（详情页 URL 恒为 /projects/<id>）。
    var refreshUrl = card.getAttribute('data-refresh-url')
      || (window.location.pathname + '/' + (cardId === 'cdc-card' ? 'cdc-card' : 'mq-card'));

    function refresh() {
      if (inFlight) return;
      inFlight = true;
      // 取 HTML 片段（喂给 DOMParser）而不是 JSON，所以不套用 getJson
      fetch(refreshUrl, { cache: 'no-store' })
        .then(function (response) {
          // 服务端报错时不解析更不重载：保留用户正在看的数字，下一轮再试
          if (!response.ok) throw new Error('HTTP ' + response.status);
          return response.text();
        })
        .then(function (html) {
          var fresh = new DOMParser().parseFromString(html, 'text/html');
          var freshCard = fresh.getElementById(cardId);
          // 响应里没有这张卡：会话过期被换成登录页，目标类型已切走或项目已删
          // （这几种情况片段端点都回不出卡片）。和 log 刷新同款处理——重载
          // 当前 URL，让安全层/服务端决定新状态。
          if (!freshCard) {
            window.location.reload();
            return;
          }
          // The fragment carries the next refresh URL. A card without one means there is
          // nothing live left to poll (e.g. the workflow run it showed was deleted): stop
          // instead of hammering the endpoint every interval forever.
          var nextUrl = freshCard.getAttribute('data-refresh-url');
          if (nextUrl && nextUrl !== refreshUrl) {
            refreshUrl = nextUrl;
          }
          if (!swapRowIds) {
            // Compare without the refresh clock first: an unchanged 5-second poll should
            // not tear down and rebuild the card DOM (jank on low-end CPUs). Only swap
            // and restore scroll when the server actually rendered different content.
            alignRefreshStamp(freshCard);
            if (card.innerHTML !== freshCard.innerHTML) {
              // A whole-card swap drops the scroll offset of every scrollable descendant:
              // the workflow execution-flow DAG replaces this card every 5 seconds, so a
              // user reading a large graph was thrown back to the top-left every tick.
              // Containers marked data-keep-scroll carry their offset across the swap.
              var keptScroll = [];
              card.querySelectorAll('[data-keep-scroll]').forEach(function (el) {
                keptScroll.push({ key: el.getAttribute('data-keep-scroll'),
                                  top: el.scrollTop, left: el.scrollLeft });
              });
              card.innerHTML = freshCard.innerHTML;
              keptScroll.forEach(function (saved) {
                var next = card.querySelector(
                  '[data-keep-scroll="' + saved.key + '"]');
                if (next) {
                  next.scrollTop = saved.top;
                  next.scrollLeft = saved.left;
                }
              });
            }
            stampRefreshTime(card);
            if (!nextUrl) {
              stoppedByServer();
            }
            return;
          }
          for (var i = 0; i < swapRowIds.length; i++) {
            var current = document.getElementById(swapRowIds[i]);
            var freshRow = freshCard.querySelector('#' + swapRowIds[i]);
            if (!freshRow) {
              window.location.reload();
              return;
            }
            if (current && current.outerHTML !== freshRow.outerHTML) {
              current.outerHTML = freshRow.outerHTML;
            }
          }
          if (!nextUrl) {
            stoppedByServer();
          }
        })
        .catch(function () {
          // 网络抖一下不值得清空面板，保留原样，下一轮再试
        })
        .then(function () { inFlight = false; });
    }

    function stop() {
      stopped = true;
      if (timer) {
        clearInterval(timer);
        timer = null;
      }
    }

    // The server dropped data-refresh-url (run finished / CDC stopped): stop polling and
    // tell the page so it can refresh surrounding controls that are not part of the card.
    function stoppedByServer() {
      stop();
      try {
        card.dispatchEvent(new CustomEvent('jync:card-stopped', { bubbles: true }));
      } catch (e) {
        // CustomEvent unavailable: the polling still stops cleanly.
      }
    }

    function apply() {
      if (timer) {
        clearInterval(timer);
        timer = null;
      }
      // 页面在后台时刷新纯属浪费流量，切回来再补；已停止的卡不因切回前台复活。
      if (!stopped && !document.hidden) {
        timer = setInterval(refresh, CDC_REFRESH_INTERVAL);
      }
    }

    document.addEventListener('visibilitychange', function () {
      var wasOn = timer !== null;
      apply();
      if (!document.hidden && !wasOn && !stopped) refresh();
    });

    apply();
  }


  /**
   * 各表同步进度的客户端筛选：表名子串 + 增量状态。
   *
   * <p>状态从增量徽标的 data-inc-state 读取，而 2/5 秒轮询只替换徽标的 innerHTML，
   * 所以每次刷新后重新执行 apply()，筛选结果不会停在旧状态。列表本身由服务端一次渲染
   * 全部已选表，这里只切换行的 is-hidden，不请求服务端，也不改配置表单。
   *
   * @return 轮询刷新后需要重新应用的 apply 函数；没有筛选条时返回 null
   */
  function bindProgressFilter() {
    var card = document.getElementById('progress-card');
    if (!card) return null;
    var nameInput = card.querySelector('[data-role="progress-filter-name"]');
    var incSelect = card.querySelector('[data-role="progress-filter-inc"]');
    var count = card.querySelector('[data-role="progress-filter-count"]');
    var clear = card.querySelector('[data-role="progress-filter-clear"]');
    var empty = card.querySelector('[data-role="progress-filter-empty"]');
    if (!nameInput && !incSelect) return null;
    var rows = Array.prototype.slice.call(
        card.querySelectorAll('tbody tr[data-progress-table]'));
    var template = count ? (count.getAttribute('data-template') || '') : '';
    var filtered = false;

    function incrementalOf(row) {
      var badge = row.querySelector('[data-status-cell="incState"] [data-inc-state]');
      return badge ? badge.getAttribute('data-inc-state') : '';
    }

    function apply() {
      var q = nameInput ? nameInput.value.trim().toLowerCase() : '';
      var inc = incSelect ? incSelect.value : '';
      var active = !!q || !!inc;
      if (!active && !filtered) {
        // No filter is set and no row is hidden from an earlier filter: skip the
        // per-row DOM walk on every 2s status refresh (tens of thousands of tables).
        if (empty) empty.classList.add('is-hidden');
        if (clear) clear.classList.add('is-hidden');
        if (count) {
          var all = template.replace('{0}', String(rows.length))
              .replace('{1}', String(rows.length));
          if (count.textContent !== all) count.textContent = all;
        }
        return;
      }
      var visible = 0;
      rows.forEach(function (row) {
        var name = (row.getAttribute('data-progress-table') || '').toLowerCase();
        var show = (!q || name.indexOf(q) >= 0)
            && (!inc || incrementalOf(row) === inc);
        row.classList.toggle('is-hidden', !show);
        if (show) visible++;
      });
      filtered = active;
      if (empty) empty.classList.toggle('is-hidden', visible > 0);
      if (count) {
        count.textContent = template.replace('{0}', String(visible))
            .replace('{1}', String(rows.length));
      }
      if (clear) clear.classList.toggle('is-hidden', !active);
    }

    if (nameInput) nameInput.addEventListener('input', apply);
    if (incSelect) incSelect.addEventListener('change', apply);
    if (clear) clear.addEventListener('click', function () {
      if (nameInput) nameInput.value = '';
      if (incSelect) incSelect.value = '';
      apply();
      if (nameInput) nameInput.focus();
    });
    apply();
    return apply;
  }


  /**
   * 「全量进度」卡的活动期轻量刷新（2 秒）。卡片内容只在全量检查点存在时出现，而开始按钮
   * 触发全量可能与页面渲染存在先后竞态；没有轮询的话，页面会一直空着，直到用户
   * 手动刷新。外层 #full-load-card 始终在页面上，空片段就是「当前没有全量」。
   */
  var FULL_LOAD_REFRESH_INTERVAL = 2000;

  /** An enabled project keeps its status cells fresh even between full loads. */
  var STATUS_REFRESH_INTERVAL = 5000;


  function bindFullLoadRefresh(onStatusRefresh) {
    var card = document.getElementById('full-load-card');
    if (!card) return;
    var refreshUrl = card.getAttribute('data-refresh-url')
      || (window.location.pathname + '/full-load-card');
    var timer = null;
    var timerDelay = 0;
    var inFlight = false;
    var active = card.getAttribute('data-full-load-active') === 'true';
    var projectActive = card.getAttribute('data-project-active') === 'true';
    var statusInterval = parseInt(card.getAttribute('data-status-refresh-ms'), 10)
      || STATUS_REFRESH_INTERVAL;
    var watchUntil = 0;

    /**
     * Keep the 「全量进度」 column only while at least one row has something other than the
     * constant 100%. A finished load shows 100%, an unfinished one its live percentage;
     * toggling here (instead of re-rendering the table) keeps cursor inputs untouched.
     */
    function applyProgressColumn() {
      var rows = document.querySelectorAll('#progress-card tr[data-progress-table]');
      var allDone = rows.length > 0;
      rows.forEach(function (row) {
        var cell = row.querySelector('[data-status-cell="fullProgress"]');
        if (!cell || (cell.textContent || '').trim() !== '100%') {
          allDone = false;
        }
      });
      document.querySelectorAll('#progress-card [data-role="progress-full"]')
        .forEach(function (el) { el.classList.toggle('is-hidden', allDone); });
    }

    function stopTimer() {
      if (timer) {
        clearInterval(timer);
        timer = null;
      }
      timerDelay = 0;
    }

    function startTimer() {
      if (document.hidden
          || (!active && !projectActive && Date.now() >= watchUntil)) {
        return;
      }
      var delay = active ? FULL_LOAD_REFRESH_INTERVAL : statusInterval;
      if (timer && timerDelay === delay) return;
      stopTimer();
      timer = setInterval(refresh, delay);
      timerDelay = delay;
    }

    /**
     * Refresh only the five read-only cells (strategy/cursor + the four state cells) and the
     * two summary panels. Replacing the whole
     * row would wipe a cursor input the operator is typing into; replacing the whole card
     * would also drop the preview buttons' state.
     */
    function updateTableStatus(fresh) {
      var visible = document.querySelectorAll('#progress-card tr[data-progress-table]');
      var byName = {};
      visible.forEach(function (row) {
        byName[row.getAttribute('data-progress-table')] = row;
      });
      fresh.querySelectorAll('#table-status-data tr[data-table-status-row]').forEach(function (entry) {
        var row = byName[entry.getAttribute('data-table-status-name')];
        if (!row) return;
        entry.querySelectorAll('[data-status-cell]').forEach(function (cell) {
          var target = row.querySelector(
            '[data-status-cell="' + cell.getAttribute('data-status-cell') + '"]');
          // 没变的单元格不重写：轮询每 2 秒一次，几万张表时每次全量 innerHTML
          // 都会触发解析与重排，而多数行的状态本来就不变。Compare innerHTML, not
          // isEqualNode: the live and polled wrappers intentionally differ in tag/class
          // (strategy span vs td, hidden-column classes), which made isEqualNode false
          // on every poll.
          if (target && target.innerHTML !== cell.innerHTML) {
            target.innerHTML = cell.innerHTML;
          }
        });
      });
      var summary = document.getElementById('progress-summary');
      var freshSummary = fresh.getElementById('progress-summary-data');
      // Compare the rendered markup, not the nodes: the live wrap and the polled hidden
      // wrapper are different elements (ids/attributes differ), so isEqualNode() was
      // always false and every poll rewrote the summary even when nothing changed.
      if (summary && freshSummary && summary.innerHTML !== freshSummary.innerHTML) {
        summary.innerHTML = freshSummary.innerHTML;
      }
      // 增量状态可能随轮询变化，按新徽标重新判断哪些行仍然匹配筛选。
      if (onStatusRefresh) onStatusRefresh();
    }

    function refresh() {
      // Pause while the CPU top-process overlay is open or keyboard focus is inside the
      // gauge row: the response would be discarded anyway, so skip the request entirely.
      if (inFlight || row.contains(document.activeElement)
          || row.querySelector('.gauge.is-pinned')) return;
      inFlight = true;
      fetch(refreshUrl, { cache: 'no-store' })
        .then(function (response) {
          if (!response.ok) throw new Error('HTTP ' + response.status);
          return response.text();
        })
        .then(function (html) {
          var fresh = new DOMParser().parseFromString(html, 'text/html');
          var freshCard = fresh.getElementById('full-load-card');
          // 会话过期/项目删除时片段端点不会返回这个节点；重载让安全层决定去向。
          if (!freshCard) {
            stopTimer();
            window.location.reload();
            return;
          }
          updateTableStatus(fresh);
          // 不再回灌 freshCard.innerHTML：里面只有隐藏的数据载体，逐行状态已经由
          // updateTableStatus 写入可见表格；回灌等于每轮再解析/创建数千个节点。
          active = freshCard.getAttribute('data-full-load-active') === 'true';
          applyProgressColumn();
          projectActive = freshCard.getAttribute('data-project-active') === 'true';
          statusInterval = parseInt(freshCard.getAttribute('data-status-refresh-ms'), 10)
            || STATUS_REFRESH_INTERVAL;
          if (active) {
            watchUntil = 0;
          }
          if (active || projectActive || Date.now() < watchUntil) {
            // Full loads refresh at 2s; a merely running project at 5s so incremental
            // states, last-sync times and a just-started first chunk appear without a
            // manual page refresh. Completed/stopped projects stop polling.
            startTimer();
          } else {
            stopTimer();
          }
        })
        .catch(function () {
          // 网络抖动保留当前内容，下一轮再试；但停止/完成的项目和观察窗口结束后
          // 不能无限重试。
          if (active || projectActive || Date.now() < watchUntil) {
            startTimer();
          } else {
            stopTimer();
          }
        })
        .then(function () { inFlight = false; });
    }

    document.addEventListener('visibilitychange', function () {
      if (document.hidden) {
        stopTimer();
      } else if (active || projectActive || Date.now() < watchUntil) {
        refresh();
        startTimer();
      }
    });

    // 开始/立即同步/重建基线点击时先踢一脚，覆盖“页面先渲染、全量随后开始”的竞态。
    document.addEventListener('jync:full-load-poll', function () {
      if (document.hidden) return;
      watchUntil = Date.now() + 60000;
      startTimer();
      refresh();
    });

    applyProgressColumn();
    // The server-rendered card already carries the current state; a first fetch is only
    // needed when something is (or may be) moving. A stopped project used to trigger one
    // extra full fragment render per page open, for data that cannot have changed.
    if (!document.hidden && (active || projectActive)) {
      refresh();
    }
  }


  /** 一源多目标：每目标位点/积压每 5 秒刷新，页面隐藏时暂停。 */
  /** 一源多目标表：按目标名/类型/地址的搜索，刷新后重新应用。 */
  function bindFanoutTable(card) {
    var search = card.querySelector('[data-role="fanout-search"]');
    var rows = card.querySelector('[data-role="fanout-rows"]');
    if (!search || !rows) return;
    function apply() {
      var q = search.value.trim().toLowerCase();
      var visible = 0;
      Array.prototype.slice.call(rows.querySelectorAll('tr[data-search]'))
        .forEach(function (row) {
          var hay = (row.getAttribute('data-search') || '').toLowerCase();
          var show = !q || hay.indexOf(q) >= 0;
          row.classList.toggle('is-hidden', !show);
          if (show) { visible++; }
        });
      var none = rows.querySelector('[data-role="fanout-no-match"]');
      if (none) { none.hidden = visible > 0; }
    }
    search.addEventListener('input', apply);
    apply();
  }


  function bindFanoutStatusRefresh() {
    var box = document.querySelector('.fanout-card');
    if (!box) return;
    var url = box.getAttribute('data-refresh-url');
    if (!url) return;
    var timer = null;
    var inFlight = false;
    function refresh() {
      if (inFlight) return;
      inFlight = true;
      fetch(url, { cache: 'no-store' })
        .then(function (response) {
          if (!response.ok) throw new Error('HTTP ' + response.status);
          return response.text();
        })
        .then(function (html) {
          var fresh = new DOMParser().parseFromString(html, 'text/html');
          var rows = fresh.querySelector('[data-role="fanout-rows"]');
          var current = box.querySelector('[data-role="fanout-rows"]');
          if (!rows) {
            // Login redirect or deleted project: polling a fragment that no longer exists
            // would show stale positions forever.
            if (timer) { clearInterval(timer); timer = null; }
            window.location.reload();
            return;
          }
          if (rows && current && current.innerHTML !== rows.innerHTML) {
            current.innerHTML = rows.innerHTML;
            var search = box.querySelector('[data-role="fanout-search"]');
            if (search) { search.dispatchEvent(new Event('input')); }
          }
        })
        .catch(function () { /* keep the last numbers; retry next tick */ })
        .then(function () { inFlight = false; });
    }
    function apply() {
      if (timer) { clearInterval(timer); timer = null; }
      if (!document.hidden) timer = setInterval(refresh, 5000);
    }
    document.addEventListener('visibilitychange', function () {
      var wasOn = timer !== null;
      apply();
      if (!document.hidden && !wasOn) refresh();
    });
    apply();
  }


  var RESOURCE_REFRESH_INTERVAL = 5000;


  /**
   * 看板 #resource-gauges（资源使用四联环）的 5 秒自动刷新，照抄 bindCdcRefresh 的片段替换
   * 模式：端点 /dashboard/resource-gauges 只渲染这一行（每次采样几项系统计数，macOS 上多读
   * 一次 vm_stat），不查库、不跑统计，所以每个打开的标签页 5 秒一发也只是几毫秒的工作量。
   * 页面隐藏时暂停（visibilitychange，同款），回到前台先补一次；上一轮未返回时跳过本轮。
   * 环怎么画仍然只有 Thymeleaf 一份，这里不复制任何渲染逻辑。
   */
  function bindResourceRefresh() {
    var row = document.getElementById('resource-gauges');
    if (!row) return;

    var timer = null;
    var inFlight = false;
    // URL 以服务端渲染的 data-refresh-url 为准（含 context path）
    var refreshUrl = row.getAttribute('data-refresh-url') || '/dashboard/resource-gauges';

    function refresh() {
      if (inFlight) return;
      inFlight = true;
      fetch(refreshUrl, { cache: 'no-store' })
        .then(function (response) {
          // 服务端报错时不解析更不清空：保留正在看的数字，下一轮再试
          if (!response.ok) throw new Error('HTTP ' + response.status);
          return response.text();
        })
        .then(function (html) {
          var fresh = new DOMParser().parseFromString(html, 'text/html');
          var freshRow = fresh.getElementById('resource-gauges');
          // 片段里没有这一行 = 会话过期被换成登录页，整页重载交给安全层处理
          if (!freshRow) {
            window.location.reload();
            return;
          }
          // 键盘焦点正在某个环上、或 CPU 浮层被点开（top5 进程榜）时就别换 DOM：
          // 换掉会丢焦点、收起浮层。内容没变也不必重画。
          if (row.contains(document.activeElement) || row.querySelector('.gauge.is-pinned')
              || row.innerHTML === freshRow.innerHTML) {
            return;
          }
          row.innerHTML = freshRow.innerHTML;
        })
        .catch(function () {
          // 网络抖一下不值得清空面板，保留原样，下一轮再试
        })
        .then(function () { inFlight = false; });
    }

    function apply() {
      if (timer) {
        clearInterval(timer);
        timer = null;
      }
      if (!document.hidden) {
        timer = setInterval(refresh, RESOURCE_REFRESH_INTERVAL);
      }
    }

    document.addEventListener('visibilitychange', function () {
      var wasOn = timer !== null;
      apply();
      if (!document.hidden && !wasOn) refresh();
    });

    apply();
  }


  /**
   * CPU 资源环的「占用率 top5」：点击展开并固定浮层，再点一次 / 点外面 / Esc 收起。
   * 进程列表只在点击时取一次（服务端再缓存 10 秒），看板 5 秒刷新不会轮询进程表；
   * 展开期间刷新暂停，浮层与列表不会被重画掉。列表里只有进程名，不含命令行参数。
   */
  function bindGaugeTopProcesses() {
    var row = document.getElementById('resource-gauges');
    if (!row) return;
    var pinned = null;
    var requestSeq = 0;

    function closePinned() {
      requestSeq++;
      if (!pinned) return;
      pinned.classList.remove('is-pinned');
      var btn = pinned.querySelector('[data-role="top-cpu-toggle"]');
      var list = pinned.querySelector('[data-role="top-cpu-list"]');
      if (btn) btn.setAttribute('aria-expanded', 'false');
      if (list) {
        list.hidden = true;
        list.textContent = '';
      }
      pinned = null;
    }

    function message(text) {
      var div = document.createElement('div');
      div.className = 'tip-proc-msg';
      div.textContent = text;
      return div;
    }

    function render(list, data) {
      list.textContent = '';
      if (!data || data.supported === false) {
        list.appendChild(message(t('dashboard.tip.cpu.top.unsupported')));
        return;
      }
      var items = data.processes || [];
      if (!items.length) {
        list.appendChild(message(t('dashboard.tip.cpu.top.empty')));
        return;
      }
      var ol = document.createElement('ol');
      ol.className = 'tip-proc-list';
      items.forEach(function (p) {
        var li = document.createElement('li');
        var name = document.createElement('span');
        name.className = 'tip-proc-name';
        name.textContent = p.name || ('pid ' + p.pid);
        name.title = name.textContent;
        var cpu = document.createElement('b');
        cpu.textContent = (Math.round((p.cpu || 0) * 10) / 10) + '%';
        li.appendChild(name);
        li.appendChild(cpu);
        ol.appendChild(li);
      });
      list.appendChild(ol);
    }

    row.addEventListener('click', function (e) {
      var btn = e.target.closest ? e.target.closest('[data-role="top-cpu-toggle"]') : null;
      if (!btn || !row.contains(btn)) return;
      e.preventDefault();
      e.stopPropagation();
      var gauge = btn.closest('.gauge');
      var list = gauge.querySelector('[data-role="top-cpu-list"]');
      if (pinned === gauge) {
        closePinned();
        return;
      }
      closePinned();
      pinned = gauge;
      gauge.classList.add('is-pinned');
      btn.setAttribute('aria-expanded', 'true');
      list.hidden = false;
      if (list.childElementCount) return; // 已经取过，固定态直接复用
      var seq = ++requestSeq;
      list.appendChild(message(t('dashboard.tip.cpu.top.loading')));
      fetch(btn.getAttribute('data-url'), { cache: 'no-store' })
        .then(function (response) {
          if (!response.ok) throw new Error('HTTP ' + response.status);
          return response.json();
        })
        .then(function (data) {
          // A response for a gauge the user already closed/switched away from must not
          // render into the old detached list or overwrite the newly pinned gauge.
          if (seq !== requestSeq || pinned !== gauge) return;
          render(list, data);
        })
        .catch(function () {
          if (seq !== requestSeq || pinned !== gauge) return;
          list.textContent = '';
          list.appendChild(message(t('dashboard.tip.cpu.top.failed')));
        });
    });

    document.addEventListener('click', function (e) {
      if (!pinned) return;
      if (pinned.contains(e.target)) return;
      closePinned();
    });
    document.addEventListener('keydown', function (e) {
      if (e.key === 'Escape' && pinned) {
        closePinned();
      }
    });
  }

  /* ─── 注册到 window.Jync，供后续拆分文件与 app-init.js 引用 ─── */
  Jync.CDC_REFRESH_INTERVAL = CDC_REFRESH_INTERVAL;
  Jync.bindCdcRefresh = bindCdcRefresh;
  Jync.bindCardRefresh = bindCardRefresh;
  Jync.bindProgressFilter = bindProgressFilter;
  Jync.FULL_LOAD_REFRESH_INTERVAL = FULL_LOAD_REFRESH_INTERVAL;
  Jync.STATUS_REFRESH_INTERVAL = STATUS_REFRESH_INTERVAL;
  Jync.bindFullLoadRefresh = bindFullLoadRefresh;
  Jync.bindFanoutTable = bindFanoutTable;
  Jync.bindFanoutStatusRefresh = bindFanoutStatusRefresh;
  Jync.RESOURCE_REFRESH_INTERVAL = RESOURCE_REFRESH_INTERVAL;
  Jync.bindResourceRefresh = bindResourceRefresh;
  Jync.bindGaugeTopProcesses = bindGaugeTopProcesses;
})();
