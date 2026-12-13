/* ==========================================================================
   看板：实时统计、计数动画、活动图与动态流。
   app.js 拆分文件之一：顶部从 window.Jync 取用前序文件的助手，
   文件末尾把自己的顶层名字注册回 Jync。代码本体为原样搬运。
   纯原生 JS(ES5)，不依赖任何框架，全部本地资源。
   ========================================================================== */
(function () {
  'use strict';

  var Jync = window.Jync;
  var cssVar = Jync.cssVar;
  var el = Jync.el;
  var group3 = Jync.group3;
  var niceTop = Jync.niceTop;
  var prefersReducedMotion = Jync.prefersReducedMotion;
  var smoothPath = Jync.smoothPath;
  var t = Jync.t;


  var LIVE_REFRESH_INTERVAL = 10000;

  var SERIES_REFRESH_INTERVAL = 15000;

  var FEED_ROTATE_INTERVAL = 4000;


  var COUNTUP_DURATION = 600;


  /**
   * 让 el 里的数字从 from 滚到 to：读数的格子一帧一跳，看着像仪表在走。
   *
   * 用 requestAnimationFrame 而不是定时器——掉帧、标签页隐藏时浏览器自己降频，最后
   * 一帧正好落在目标值上；开了「减少动态效果」的系统直接落定，不做中间态。
   */
  function countUp(el, from, to) {
    if (from === to || prefersReducedMotion() || !window.requestAnimationFrame) {
      el.textContent = String(to);
      return;
    }
    var startedAt = null;
    el.textContent = String(from);
    function frame(now) {
      if (startedAt === null) startedAt = now;
      var progress = Math.min(1, (now - startedAt) / COUNTUP_DURATION);
      // ease-out：开头快、末尾稳稳停在目标值，读的时候不用等
      var eased = 1 - Math.pow(1 - progress, 3);
      el.textContent = String(Math.round(from + (to - from) * eased));
      if (progress < 1) requestAnimationFrame(frame);
    }
    requestAnimationFrame(frame);
  }


  /** 读数格子当前的数字；不是纯数字（还没渲染出来）返回 null。 */
  function counterNumber(el) {
    var digits = (el.textContent || '').replace(/[^0-9]/g, '');
    return digits === '' ? null : parseInt(digits, 10);
  }


  /** 按文档顺序记下容器里每个 data-count 格子当前的数字，作为下一次滚动的起点。 */
  function counterValues(root) {
    var nodes = root.querySelectorAll('[data-count]');
    var values = [];
    for (var i = 0; i < nodes.length; i++) values.push(counterNumber(nodes[i]));
    return values;
  }


  /** 让容器里的计数格滚到服务端刚渲染的值；previousValues 为空时从 0 起步。 */
  function animateCounters(root, previousValues) {
    var nodes = root.querySelectorAll('[data-count]');
    for (var i = 0; i < nodes.length; i++) {
      var to = counterNumber(nodes[i]);
      if (to === null) continue;
      var from = previousValues && previousValues[i] !== null
          && previousValues[i] !== undefined ? previousValues[i] : 0;
      countUp(nodes[i], from, to);
    }
  }


  /**
   * 看板「实时状态」徽标的时间戳：每次统计刷新成功后写上当前时间，让「这是活的」
   * 不靠一句静态的「每 10 秒刷新」自证。模板在 data-tpl 里（服务端本地化），{0} 换时间。
   */
  function stampLiveUpdated() {
    var hint = document.querySelector('[data-role="live-updated"]');
    if (!hint) return;
    var tpl = hint.getAttribute('data-tpl') || '{0}';
    var d = new Date();
    var pad = function (n) { return (n < 10 ? '0' : '') + n; };
    hint.textContent = tpl.replace('{0}',
        pad(d.getHours()) + ':' + pad(d.getMinutes()) + ':' + pad(d.getSeconds()));
  }


  /**
   * 看板统计卡的 10 秒刷新：只换四块卡的内容，不重跑整页。数字变了的格子跳一下，
   * 让「这是活的」看得出来；容器里没有 stat-grid 时（登录页、改密弹窗）直接不启动。
   *
   * 同一个响应里还带着任务概览表：概览没有自己的刷新地址，原本只能靠顶部的刷新按钮
   * 整页重画，按钮删掉后就跟着这里一起换。两块来自同一次 collect()，不多打一次库。
   */
  function bindLiveStats() {
    var grid = document.getElementById('stat-grid');
    if (!grid) return;
    var overview = document.getElementById('project-overview');
    var url = grid.getAttribute('data-refresh-url') || '/dashboard/live-stats';
    var timer = null;
    var inFlight = false;

    // 首屏：服务端已经把真实值写进 HTML，这里再把它们从 0 滚上去
    animateCounters(grid, null);
    stampLiveUpdated();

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
          var freshGrid = fresh.getElementById('stat-grid');
          // 片段里没有统计块有两种可能：真被换成了登录页（没有应用外壳 #nav），
          // 或者安全门把首页渲染成空壳（有 #nav、无统计块）。前者才重载交给安全层；
          // 后者重载一万次也拿不到统计块，只会变成刷新循环。
          if (!freshGrid) {
            // The app shell always renders header.nav (even as an empty gated home);
            // the login page never does.
            if (!fresh.querySelector('header.nav')) {
              window.location.reload();
            }
            return;
          }
          // 屏幕上的数字要在换掉 innerHTML 之前读：换完就只能拿到新值，滚动起点就丢了
          var previousValues = counterValues(grid);
          var before = grid.querySelectorAll('.stat-n');
          var after = freshGrid.querySelectorAll('.stat-n');
          for (var i = 0; i < after.length; i++) {
            if (before[i] && before[i].textContent !== after[i].textContent) {
              after[i].className += ' is-bump';
            }
          }
          // 与概览表同一规则：内容没变就不动 DOM。每 10 秒无条件换一次 innerHTML 会
          // 丢焦点/选区，也让大页面白白重排。
          if (grid.innerHTML !== freshGrid.innerHTML) {
            grid.innerHTML = freshGrid.innerHTML;
            animateCounters(grid, previousValues);
          }

          var freshOverview = fresh.getElementById('project-overview');
          // 内容没变就不动 DOM：换 innerHTML 会丢焦点、丢正在拖动的选区，
          // 概览表里还有可点的任务链接，没必要的重画就是可感知的卡顿。
          if (overview && freshOverview && overview.innerHTML !== freshOverview.innerHTML
              && !overview.contains(document.activeElement)) {
            // 变动的数字格跳一下，和统计卡同一套「这是活的」语言。
            var beforeNums = overview.querySelectorAll('td.num');
            var previousNums = [];
            for (var n = 0; n < beforeNums.length; n++) {
              previousNums.push(beforeNums[n].textContent);
            }
            overview.innerHTML = freshOverview.innerHTML;
            var afterNums = overview.querySelectorAll('td.num');
            for (var m = 0; m < afterNums.length; m++) {
              if (previousNums[m] !== undefined
                  && previousNums[m] !== afterNums[m].textContent) {
                afterNums[m].className += ' is-bump';
              }
            }
          }
          stampLiveUpdated();
        })
        .catch(function () {
          // 网络抖一下保留旧数字，下一轮再试
        })
        .then(function () { inFlight = false; });
    }

    function apply() {
      if (timer) {
        clearInterval(timer);
        timer = null;
      }
      if (!document.hidden) {
        timer = setInterval(refresh, LIVE_REFRESH_INTERVAL);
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
   * 看板趋势图：取 /dashboard/activity-series 的 24 个钟点，一张图里同时画实时同步与 ETL
   * 两条曲线，颜色取 CSS 变量（--brand / --accent），与卡片头部的图例一一对应。
   *
   * <p>切换的是口径而不是系列：「变更数」看两条线各自的条数，「行数」看两条线各自动到的
   * 行数。两种口径下都是两条线，读者可以直接比出实时同步与 ETL 的量级是否接近。
   *
   * <p>不引图表库（内网离线、老内核），配色取 CSS 变量，深浅主题自动跟随；换口径只重画
   * 已取到的数据，不再打一次接口。窗口宽度变了或主题切换时重画，保证坐标始终按真实像素算，
   * 文字不会被等比缩放拉变形。
   */
  function bindActivityChart() {
    var card = document.getElementById('activity-chart');
    if (!card) return;
    var slot = card.querySelector('.chart-slot');
    if (!slot) return;
    var totalEl = card.querySelector('.chart-total');
    var emptyEl = card.querySelector('.chart-empty');
    var url = card.getAttribute('data-series-url') || '/dashboard/activity-series';
    var labels = {
      sync: card.getAttribute('data-sync-label') || 'Sync',
      etl: card.getAttribute('data-etl-label') || 'ETL'
    };
    // 口径：'changes'（次数）或 'rows'（行数）。两条线始终同时画。
    var metric = 'changes';
    var data = null;
    var tip = null;

    function clearChart() {
      var svg = slot.querySelector('svg');
      if (svg) slot.removeChild(svg);
      // 重画会换掉挂鼠标事件的那层 svg，气泡却还留在 slot 里：不清掉就是悬停时窗口
      // 一变或定时刷新一到，旧气泡永远停在最后的位置，再悬停又多出一个。
      if (tip && tip.parentNode) tip.parentNode.removeChild(tip);
      tip = null;
    }

    /** 当前口径下某条线（sync / etl）在一个钟点上的值。 */
    function valueAt(point, series) {
      var suffix = metric === 'rows' ? 'Rows' : 'Changes';
      return Number(point[series + suffix]) || 0;
    }

    function draw() {
      if (!data) return;
      var points = data.points || [];

      // 两条线共用一根纵轴，轴顶取两条线里的最大值：短的那条不会被压成贴底的直线，
      // 读者还是看得出形状。
      var series = [
        { key: 'sync', color: cssVar('--brand', '#4f46e5') },
        { key: 'etl', color: cssVar('--accent', '#ec4899') }
      ];
      var values = {};
      var max = 0;
      for (var s = 0; s < series.length; s++) {
        var list = [];
        for (var i = 0; i < points.length; i++) {
          var v = valueAt(points[i], series[s].key);
          list.push(v);
          if (v > max) max = v;
        }
        values[series[s].key] = list;
      }

      // 顶上那个数是两条线之和，与该口径一致：读图时把两根线加起来就对得上。
      var suffix = metric === 'rows' ? 'Rows' : 'Changes';
      var total = (Number(data['totalSync' + suffix]) || 0)
          + (Number(data['totalEtl' + suffix]) || 0);
      if (totalEl) totalEl.textContent = group3(total);

      clearChart();
      if (!points.length || max <= 0) {
        if (emptyEl) emptyEl.hidden = false;
        return;
      }
      if (emptyEl) emptyEl.hidden = true;

      var width = slot.clientWidth || 720;
      var height = slot.clientHeight || 232;
      var top = niceTop(max);
      var tickStep = top / 4;
      // 左边距跟着最宽的那条刻度走：同步行数到十万级时，"100,000" 比默认的 46px 还宽，
      // 写死就会把开头的数字切掉。
      var padL = Math.max(46, 14 + group3(top).length * 6.6);
      var padR = 12;
      var padT = 12;
      var padB = 26;
      var plotW = Math.max(1, width - padL - padR);
      var plotH = Math.max(1, height - padT - padB);
      var baseY = padT + plotH;
      var scale = plotH / top;

      var svg = el('svg', { width: width, height: height, viewBox: '0 0 ' + width + ' ' + height });

      // 横向网格与纵轴刻度
      for (var g = 0; g <= 4; g++) {
        var gy = padT + (plotH / 4) * g;
        svg.appendChild(el('line', {
          x1: padL, y1: gy, x2: padL + plotW, y2: gy,
          stroke: cssVar('--line', '#e2e8f0'), 'stroke-width': 1, 'stroke-dasharray': g === 4 ? '' : '3 5'
        }));
        var label = el('text', {
          x: padL - 8, y: gy + 4, 'text-anchor': 'end',
          'font-size': '11', fill: cssVar('--ink-mute', '#94a3b8')
        });
        label.textContent = group3(top - tickStep * g);
        svg.appendChild(label);
      }

      var step = points.length > 1 ? plotW / (points.length - 1) : plotW;
      var coords = {};
      for (var s2 = 0; s2 < series.length; s2++) {
        var key = series[s2].key;
        var list2 = values[key];
        var out = [];
        for (var p = 0; p < list2.length; p++) {
          out.push({ x: padL + step * p, y: baseY - list2[p] * scale });
        }
        coords[key] = out;
      }

      // 只描线不填色：两条曲线叠在一起时，面积会互相盖住。先画 ETL 再画同步，
      // 同步是主力，压在上一层。
      for (var s3 = series.length - 1; s3 >= 0; s3--) {
        var line = series[s3];
        svg.appendChild(el('path', {
          d: smoothPath(coords[line.key]), fill: 'none', stroke: line.color,
          'stroke-width': 2.2, 'stroke-linecap': 'round', 'stroke-linejoin': 'round'
        }));
      }

      // 横轴时间：每 4 个小时一个刻度 + 最后一个
      for (var x = 0; x < points.length; x += 4) {
        addLabel(points[x].label, coords.sync[x].x, 'middle');
      }
      if ((points.length - 1) % 4 !== 0) {
        addLabel(points[points.length - 1].label,
          coords.sync[coords.sync.length - 1].x, 'end');
      }
      function addLabel(text, cx, anchor) {
        var t = el('text', {
          x: cx, y: padT + plotH + 17, 'text-anchor': anchor,
          'font-size': '11', fill: cssVar('--ink-mute', '#94a3b8')
        });
        t.textContent = text;
        svg.appendChild(t);
      }

      // 悬停：一条竖向指示线 + 每条线一个圆点 + 同时列出两种数值的气泡
      var guide = el('line', {
        x1: 0, y1: padT, x2: 0, y2: baseY,
        stroke: cssVar('--ink-mute', '#94a3b8'), 'stroke-width': 1,
        'stroke-dasharray': '3 4', opacity: 0
      });
      svg.appendChild(guide);
      var dots = {};
      for (var s4 = 0; s4 < series.length; s4++) {
        var dot = el('circle', {
          r: 4, fill: series[s4].color, stroke: cssVar('--bg', '#fff'),
          'stroke-width': 2, opacity: 0
        });
        dots[series[s4].key] = dot;
        svg.appendChild(dot);
      }

      var overlay = el('rect', {
        x: padL, y: padT, width: plotW, height: plotH,
        fill: 'transparent', style: 'cursor: crosshair'
      });
      svg.appendChild(overlay);
      slot.appendChild(svg);

      function hideTip() {
        guide.setAttribute('opacity', 0);
        for (var k in dots) {
          if (Object.prototype.hasOwnProperty.call(dots, k)) dots[k].setAttribute('opacity', 0);
        }
        if (tip) tip.className = 'chart-tip';
      }

      overlay.addEventListener('mousemove', function (event) {
        if (!tip) {
          tip = document.createElement('div');
          tip.className = 'chart-tip';
          slot.appendChild(tip);
        }
        var box = slot.getBoundingClientRect();
        var at = event.clientX - box.left - padL;
        var index = Math.round(at / step);
        if (index < 0) index = 0;
        if (index > points.length - 1) index = points.length - 1;

        var atX = coords.sync[index].x;
        var highest = baseY;
        guide.setAttribute('x1', atX);
        guide.setAttribute('x2', atX);
        guide.setAttribute('opacity', 1);
        for (var d2 = 0; d2 < series.length; d2++) {
          var key2 = series[d2].key;
          var cy = coords[key2][index].y;
          if (cy < highest) highest = cy;
          dots[key2].setAttribute('cx', atX);
          dots[key2].setAttribute('cy', cy);
          dots[key2].setAttribute('opacity', 1);
        }

        // 气泡两行：两条线各自的颜色、名字与数值，外加时间。
        tip.textContent = '';
        var time = document.createElement('div');
        time.className = 'chart-tip-time';
        time.textContent = points[index].label;
        tip.appendChild(time);
        for (var r = 0; r < series.length; r++) {
          var row = document.createElement('div');
          row.className = 'chart-tip-row';
          var swatch = document.createElement('i');
          swatch.className = 'chart-tip-dot';
          swatch.style.background = series[r].color;
          var name = document.createElement('span');
          name.textContent = labels[series[r].key] || series[r].key;
          var num = document.createElement('b');
          num.textContent = group3(values[series[r].key][index]);
          row.appendChild(swatch);
          row.appendChild(name);
          row.appendChild(num);
          tip.appendChild(row);
        }
        tip.style.left = atX + 'px';
        tip.style.top = Math.max(padT, highest) - 10 + 'px';
        tip.className = 'chart-tip is-on';
      });
      overlay.addEventListener('mouseleave', hideTip);
    }

    var segButtons = card.querySelectorAll('[data-metric]');
    // 初始口径与页面上标了 is-active 的那颗按钮一致，首屏按钮和曲线不会对不上。
    for (var sb = 0; sb < segButtons.length; sb++) {
      if (segButtons[sb].classList.contains('is-active')) {
        metric = segButtons[sb].getAttribute('data-metric') || metric;
        break;
      }
    }
    function activate(button) {
      for (var i = 0; i < segButtons.length; i++) {
        segButtons[i].classList.toggle('is-active', segButtons[i] === button);
      }
    }
    for (var b = 0; b < segButtons.length; b++) {
      (function (button) {
        button.addEventListener('click', function () {
          var next = button.getAttribute('data-metric');
          if (!next) return;
          activate(button);
          if (next === metric) return;
          metric = next;
          draw();
        });
      })(segButtons[b]);
    }

    var inFlight = false;
    function load() {
      if (inFlight) return;
      inFlight = true;
      fetch(url, { cache: 'no-store', headers: { Accept: 'application/json' } })
        .then(function (response) {
          if (!response.ok) throw new Error('HTTP ' + response.status);
          return response.json();
        })
        .then(function (json) {
          data = json;
          draw();
        })
        .catch(function () {
          // 图表留上一帧：一次网络抖动不该把看板清空
        })
        .then(function () { inFlight = false; });
    }

    var resizeTimer = null;
    window.addEventListener('resize', function () {
      if (resizeTimer) clearTimeout(resizeTimer);
      resizeTimer = setTimeout(draw, 150);
    });
    if (window.MutationObserver) {
      new MutationObserver(draw).observe(document.documentElement, {
        attributes: true, attributeFilter: ['data-theme']
      });
    }

    var timer = null;
    function apply() {
      if (timer) {
        clearInterval(timer);
        timer = null;
      }
      if (!document.hidden) {
        timer = setInterval(load, SERIES_REFRESH_INTERVAL);
      }
    }
    document.addEventListener('visibilitychange', function () {
      var wasOn = timer !== null;
      apply();
      if (!document.hidden && !wasOn) load();
    });

    apply();
    load();
  }


  /**
   * 看板实时活动流：10 秒换一次条目，新出现的条目滑入；条目超出视口时每 4 秒自己往上走
   * 一行，悬停/聚焦即停，滚到底回到顶部。尊重系统「减少动态效果」偏好。
   */
  function bindActivityFeed() {
    var card = document.getElementById('activity-feed');
    if (!card) return;
    var body = card.querySelector('.feed-body');
    if (!body) return;
    var url = card.getAttribute('data-refresh-url') || '/dashboard/activity-feed';
    var inFlight = false;
    var paused = false;
    // 轮播一次约半秒；与 10 秒的片段刷新互斥，避免刷新在行移到一半时把整段换掉
    var rotating = false;
    var ROTATE_MS = 520;

    function visibleIds() {
      var ids = {};
      var nodes = body.querySelectorAll('.feed-live li[data-log-id]');
      for (var i = 0; i < nodes.length; i++) {
        ids[nodes[i].getAttribute('data-log-id')] = 1;
      }
      return ids;
    }

    /** 片段里的条目与当前列表完全一致（没有新条目、也没有旧条目掉出前 N 条）。 */
    function nothingNew(known, freshIds) {
      var seen = 0;
      for (var i = 0; i < freshIds.length; i++) {
        if (!known[freshIds[i]]) return false;
        seen++;
      }
      var have = 0;
      for (var key in known) {
        if (Object.prototype.hasOwnProperty.call(known, key)) have++;
      }
      return have === seen;
    }

    function refresh() {
      if (inFlight || rotating) return;
      inFlight = true;
      var known = visibleIds();
      fetch(url, { cache: 'no-store' })
        .then(function (response) {
          if (!response.ok) throw new Error('HTTP ' + response.status);
          return response.text();
        })
        .then(function (html) {
          // 请求在途时轮播才开始：整段 innerHTML 会把带 transform 的 ul 一起换掉，
          // 行会当场跳回顶部。这一轮的结果直接丢，10 秒后再取。
          if (rotating) return;
          var fresh = new DOMParser().parseFromString(html, 'text/html');
          var freshBody = fresh.getElementById('activity-feed-list');
          // 片段里没有列表 = 会话过期换成登录页
          if (!freshBody) {
            window.location.reload();
            return;
          }
          var nodes = freshBody.querySelectorAll('.feed-live li[data-log-id]');
          var freshIds = [];
          for (var i = 0; i < nodes.length; i++) {
            freshIds.push(nodes[i].getAttribute('data-log-id'));
          }
          // 内容没变就不换：轮播已经把顺序转开了，整段 innerHTML 会把它打回服务端顺序，
          // 每 10 秒跳一次。只有真来了新条目（或有条目掉出前 N 条）才值得换。
          if (nothingNew(known, freshIds)) return;
          for (i = 0; i < nodes.length; i++) {
            if (!known[nodes[i].getAttribute('data-log-id')]) {
              nodes[i].className += ' is-new';
            }
          }
          body.innerHTML = freshBody.innerHTML;
        })
        .catch(function () {
          // 保留当前列表，下一轮再试
        })
        .then(function () { inFlight = false; });
    }

    /**
     * 跑马灯：首行淡出、整列上移一行，过渡结束后把首行挪到列表末尾并瞬时归位。
     *
     * <p>不用 scrollTop 累加再滚回顶部：那一下会让整列倒退一屏，读起来像刷新失败。
     * 也不用 CSS 无限动画：列表每 10 秒会被整段替换，动画会跟着重来一次。
     */
    function tick() {
      if (paused || document.hidden || prefersReducedMotion() || rotating) return;
      var list = body.querySelector('.feed-live');
      // 一条活动谈不上轮播；两条起就一直转，条目全都装得下时也只是换个顺序
      if (!list || list.children.length < 2) return;
      var first = list.children[0];
      var step = first.offsetHeight;
      if (!step) return;

      rotating = true;
      // 底部垫一份首行的副本：露在窗口外的部分不足一行时，整列上移会在最后一行
      // 下面空出白底，副本正好补上；移完连副本一起撤，列表行数不变。
      var tail = first.cloneNode(true);
      tail.setAttribute('aria-hidden', 'true');
      tail.removeAttribute('data-log-id');
      list.appendChild(tail);
      list.style.transition = 'transform ' + ROTATE_MS + 'ms cubic-bezier(.4, 0, .2, 1)';
      list.style.transform = 'translateY(-' + step + 'px)';
      first.classList.add('is-leaving');

      var settled = false;
      function settle() {
        if (settled) return;
        settled = true;
        list.removeEventListener('transitionend', onEnd);
        rotating = false;
        // 片段刷新已经把列表换掉了：这一行连同旧列表一起作废，别再往游离节点上挪
        if (!list.isConnected) return;
        list.style.transition = 'none';
        list.style.transform = 'none';
        if (tail.parentNode === list) list.removeChild(tail);
        // 挪到末尾后取消淡出：借着 li 上的过渡淡回一行的位置，循环接着走
        list.appendChild(first);
        first.classList.remove('is-leaving');
      }
      function onEnd(event) {
        if (event.target === list && event.propertyName === 'transform') settle();
      }
      list.addEventListener('transitionend', onEnd);
      // 兜底：标签页切到后台时过渡结束事件可能不到，rotating 不能就这么卡住
      setTimeout(settle, ROTATE_MS + 150);
    }

    card.addEventListener('mouseenter', function () { paused = true; });
    card.addEventListener('mouseleave', function () { paused = false; });
    card.addEventListener('focusin', function () { paused = true; });
    card.addEventListener('focusout', function () { paused = false; });

    var feedTimer = null;
    function apply() {
      if (feedTimer) {
        clearInterval(feedTimer);
        feedTimer = null;
      }
      if (!document.hidden) {
        feedTimer = setInterval(refresh, LIVE_REFRESH_INTERVAL);
      }
    }
    // 轮播定时器同样随标签页暂停：tick 里的 hidden 检查省的是 DOM 工作，定时器
    // 本身仍每 4 秒唤醒一次；页面被 bfcache 恢复或脚本重复执行时还会再叠一个。
    var rotateTimer = null;
    function applyRotation() {
      if (rotateTimer) {
        clearInterval(rotateTimer);
        rotateTimer = null;
      }
      if (!document.hidden) {
        rotateTimer = setInterval(tick, FEED_ROTATE_INTERVAL);
      }
    }
    window.addEventListener('pagehide', function () {
      if (rotateTimer) {
        clearInterval(rotateTimer);
        rotateTimer = null;
      }
    });
    document.addEventListener('visibilitychange', function () {
      var wasOn = feedTimer !== null;
      apply();
      applyRotation();
      if (!document.hidden && !wasOn) refresh();
    });

    apply();
    applyRotation();
  }

  /* ─── 注册到 window.Jync，供后续拆分文件与 app-init.js 引用 ─── */
  Jync.LIVE_REFRESH_INTERVAL = LIVE_REFRESH_INTERVAL;
  Jync.SERIES_REFRESH_INTERVAL = SERIES_REFRESH_INTERVAL;
  Jync.FEED_ROTATE_INTERVAL = FEED_ROTATE_INTERVAL;
  Jync.COUNTUP_DURATION = COUNTUP_DURATION;
  Jync.countUp = countUp;
  Jync.counterNumber = counterNumber;
  Jync.counterValues = counterValues;
  Jync.animateCounters = animateCounters;
  Jync.stampLiveUpdated = stampLiveUpdated;
  Jync.bindLiveStats = bindLiveStats;
  Jync.bindActivityChart = bindActivityChart;
  Jync.bindActivityFeed = bindActivityFeed;
})();
