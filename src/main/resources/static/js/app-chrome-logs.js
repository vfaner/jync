/* ==========================================================================
   页面骨架与全局挂件：变更日志刷新、日期范围选择与按日期清理
   （仅 change-logs / audits / system-logs 页面加载）。
   app-chrome.js 拆分出的按页脚本：顶部从 window.Jync 取用基础助手，
   文件末尾把公开入口注册回 Jync，供 app-init.js 挂接。
   纯原生 JS(ES5)，不依赖任何框架，全部本地资源。
   ========================================================================== */
(function () {
  'use strict';

  var Jync = window.Jync;
  var bindPurgeDatePicker = Jync.bindPurgeDatePicker;
  var bindPager = Jync.bindPager;
  var iconHref = Jync.iconHref;
  var postJson = Jync.postJson;
  var setModalOpen = Jync.setModalOpen;
  var t = Jync.t;
  var toast = Jync.toast;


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
        prev.innerHTML = '<svg class="ico" aria-hidden="true"><use href="'
            + iconHref('chevron-left') + '"/></svg>';
        var next = labelledButton(t('date.nextMonth'), 'date-nav');
        next.innerHTML = '<svg class="ico" aria-hidden="true"><use href="'
            + iconHref('chevron-right') + '"/></svg>';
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

  Jync.LOG_AUTO_KEY = LOG_AUTO_KEY;
  Jync.LOG_AUTO_INTERVAL = LOG_AUTO_INTERVAL;
  Jync.bindLogRefresh = bindLogRefresh;
  Jync.bindRangeDatePickers = bindRangeDatePickers;
  Jync.bindLogPurge = bindLogPurge;
})();
