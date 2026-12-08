/* ==========================================================================
   通用交互：居中弹窗(JyncDialog)、API 调用、对象选择、连接测试、移动端导航
   纯原生 JS(ES5)，不依赖任何框架，全部本地资源。
   ========================================================================== */
(function () {
  'use strict';

  /* 服务端返回的是 i18n key，布局里把解析好的文案挂在这里 */
  var messages = window.JyncMessages || {};

  /* 图表公共工具（charts.js）：配色、刻度、平滑曲线两处共用，各自只保留数据绑定。 */
  var charts = window.JyncCharts || {};
  var cssVar = charts.cssVar;
  var group3 = charts.group3;
  var el = charts.el;
  var niceTop = charts.niceTop;
  var smoothPath = charts.smoothPath;

  function t(key) {
    if (!key) return '';
    return messages[key] || key;
  }

  /**
   * 把 fetch 的 rejection 转成可展示文案。
   *
   * 网络中断/服务器不可达时，浏览器抛 TypeError，文案随浏览器语言版本各不相同且本应用无法
   * 本地化（Chrome "Failed to fetch"、Firefox "NetworkError when attempting to fetch
   * resource"、Safari "Load failed"、Edge "Network request failed"）。这里统一映射到
   * error.network；其它异常（驱动报错等真实信息）仍按 i18n key 解析、原文兜底。
   */
  function describeError(err) {
    var raw = String((err && err.message) || err);
    if (err instanceof TypeError) {
      var lower = raw.toLowerCase();
      if (lower.indexOf('failed to fetch') >= 0
          || lower.indexOf('networkerror') >= 0
          || lower.indexOf('network request failed') >= 0
          || lower === 'load failed') {
        return t('error.network');
      }
    }
    return t(raw);
  }

  /* ─── 表情图标（layer 风格圆脸） ─────────────────────────── */

  /**
   * layui layer 式的圆脸图标：整圆底色 + 白色五官，底色走 currentColor
   * 由 .jd-<kind> 映射到 --ok/--warn/--danger/--info，亮暗主题自动适配。
   * ok 笑脸 / danger 哭脸 / warn 惊讶 / info 信息脸。
   */
  var FACES = {
    ok: '<circle cx="18" cy="18" r="16"/>'
      + '<circle cx="12.5" cy="14" r="2.3" class="jd-fg"/><circle cx="23.5" cy="14" r="2.3" class="jd-fg"/>'
      + '<path d="M11 21.5c2 3.6 4.5 5.3 7 5.3s5-1.7 7-5.3" class="jd-fs"/>',
    danger: '<circle cx="18" cy="18" r="16"/>'
      + '<circle cx="12.5" cy="14" r="2.3" class="jd-fg"/><circle cx="23.5" cy="14" r="2.3" class="jd-fg"/>'
      + '<path d="M11 26.5c2-3.6 4.5-5.3 7-5.3s5 1.7 7 5.3" class="jd-fs"/>',
    warn: '<circle cx="18" cy="18" r="16"/>'
      + '<circle cx="12.5" cy="14" r="2.3" class="jd-fg"/><circle cx="23.5" cy="14" r="2.3" class="jd-fg"/>'
      + '<circle cx="18" cy="24" r="2.8" class="jd-fg"/>',
    info: '<circle cx="18" cy="18" r="16"/>'
      + '<circle cx="18" cy="10.5" r="2.4" class="jd-fg"/>'
      + '<rect x="15.6" y="15.5" width="4.8" height="12" rx="2.4" class="jd-fg"/>'
  };

  function faceHtml(kind) {
    return '<svg class="jd-face" viewBox="0 0 36 36" aria-hidden="true">'
      + (FACES[kind] || FACES.info) + '</svg>';
  }

  /**
   * 构造一个引用内联 SVG 精灵表的图标元素。
   * 精灵表已随页面内联，因此 <use href="#id"> 不产生额外请求。
   */
  function icon(name, cls) {
    var svg = document.createElementNS('http://www.w3.org/2000/svg', 'svg');
    svg.setAttribute('class', 'ico' + (cls ? ' ' + cls : ''));
    var use = document.createElementNS('http://www.w3.org/2000/svg', 'use');
    // href 需要用 setAttribute：SVG 元素没有可写的 href 属性
    use.setAttribute('href', '#' + name);
    svg.appendChild(use);
    return svg;
  }

  /** 图标的 HTML 字符串形式，供需要拼 innerHTML 的地方使用 */
  function iconHtml(name, cls) {
    return '<svg class="ico' + (cls ? ' ' + cls : '') + '"><use href="#' + name + '"/></svg>';
  }

  /* ─── 统一居中弹窗 JyncDialog ─────────────────────────────────────────
   * 取代旧的右上角 toast 与原生 window.confirm：所有通知/确认都走水平+垂直
   * 居中的弹窗。三种形态：
   *   confirm / choose —— 按钮选择，阻塞到用户明确选择（ESC、点背景 = 取消）；
   *   alert            —— 单按钮，必须点击才关闭（danger 级错误，保证被看到）；
   *   auto             —— 居中轻卡片，约 2.6s 自动消失（ok/warn/info 通知），
   *                       点击卡片或 ESC 可提前消，不强迫点击。
   * 多个弹窗按先后排队而不是叠放；关闭后把焦点还给触发元素。
   * msg 形态为 layui layer 式：圆脸表情（绿笑/红哭/橙惊讶/蓝信息）+ 文案一行，
   * 无标题栏；纯 ES5、DOM 由 JS 自注入（模板零改动）、颜色走 CSS 变量适配亮暗。
   */
  var JyncDialog = (function () {
    var AUTO_MS = 2600;
    var queue = [];
    var current = null;      // { el: overlay 元素 }
    var lastFocus = null;
    var autoTimer = null;

    function onKeydown(e) {
      var key = e.key !== undefined ? e.key : e.keyCode;
      if (key === 'Escape' || key === 'Esc' || key === 27) { close(); }
    }

    function close() {
      if (!current) { return; }
      var el = current.el;
      var onClose = current.onClose;
      current = null;
      if (autoTimer) { clearTimeout(autoTimer); autoTimer = null; }
      document.removeEventListener('keydown', onKeydown);
      el.className += ' jd-out';
      // 等退场动画结束再移除，否则会瞬间消失
      setTimeout(function () {
        if (el.parentNode) { el.parentNode.removeChild(el); }
      }, 180);
      if (lastFocus && lastFocus.focus) { lastFocus.focus(); }
      lastFocus = null;
      if (queue.length) { show(queue.shift()); }
      // 关闭后动作（如「页面已过期，刷新一次」）：任何关闭路径都算数 ——
      // 点确定、点背景、ESC 都是用户已经看到了这条信息。
      if (onClose) { onClose(); }
    }

    function show(opts) {
      if (current) { queue.push(opts); return; }
      var kind = opts.kind || 'info';
      // layer.msg 形态：自动消失的轻提示完全复刻 layui layer.msg —— 黑色半透明
      // 小条、白字、无遮罩不挡页面操作；阻塞形态（带按钮或标题）保持白卡，
      // layer.confirm / layer.alert 本身也是白盒。
      var isMsg = !!opts.auto;

      var ov = document.createElement('div');
      ov.className = 'jd-overlay' + (isMsg ? ' jd-overlay-msg' : '');
      // msg 形态非阻塞（overlay pointer-events:none，页面照常可操作），语义是
      // 状态播报而不是模态：role=status 让读屏把它当 live region 念出来，
      // 也不再谎报 aria-modal（那会宣称页面其余部分已失效）。阻塞形态不变。
      if (isMsg) {
        ov.setAttribute('role', 'status');
      } else {
        ov.setAttribute('role', opts.buttons ? 'alertdialog' : 'dialog');
        ov.setAttribute('aria-modal', 'true');
      }

      var card = document.createElement('div');
      card.className = 'jd-card jd-' + kind + (isMsg ? ' jd-msg' : '');

      var bar = document.createElement('div');
      bar.className = 'jd-bar';

      // layer 风格：msg 形态（无 title）= 圆脸 + 文案一行居中；
      // 带 title 的形态（三选一拦截）= 圆脸 + 标题行 + 正文。
      var faceWrap = document.createElement('div');
      faceWrap.className = 'jd-face-wrap';
      faceWrap.innerHTML = faceHtml(kind);

      var body = document.createElement('div');
      body.className = 'jd-body';
      body.textContent = opts.message || '';  // textContent：避免把服务端消息当 HTML 执行

      // 顶部渐变条固定在卡片最前（append 顺序 = 视觉顺序）；layer.msg 形态无顶部条
      if (!isMsg) { card.appendChild(bar); }
      if (opts.title) {
        var head = document.createElement('div');
        head.className = 'jd-head';
        head.appendChild(faceWrap);
        var title = document.createElement('div');
        title.className = 'jd-title';
        title.textContent = opts.title;
        head.appendChild(title);
        card.appendChild(head);
        card.appendChild(body);
      } else {
        var row = document.createElement('div');
        row.className = 'jd-row';
        row.appendChild(faceWrap);
        row.appendChild(body);
        card.appendChild(row);
      }

      var actions = document.createElement('div');
      actions.className = 'jd-actions';
      var buttons = opts.buttons;
      if (!buttons) {
        // alert 形态：单个「确定」；auto 形态：无按钮，到点自消
        buttons = opts.auto ? [] : [
          { label: t('common.ok'), cls: 'btn btn-primary btn-sm', primary: true }
        ];
      }
      var primary = null;
      buttons.forEach(function (spec) {
        var b = document.createElement('button');
        b.type = 'button';
        b.className = spec.cls;
        b.textContent = spec.label;
        b.addEventListener('click', function () {
          close();
          if (spec.onClick) { spec.onClick(); }
        });
        if (spec.primary) { primary = b; }
        actions.appendChild(b);
      });

      if (buttons.length) { card.appendChild(actions); }
      ov.appendChild(card);

      // 点背景关闭；对所有形态都等价于「取消/知道了」，不会误触发确认回调
      ov.addEventListener('click', function (e) {
        if (e.target === ov) { close(); }
      });
      if (opts.auto) { card.addEventListener('click', close); }

      lastFocus = document.activeElement;
      document.addEventListener('keydown', onKeydown);
      document.body.appendChild(ov);
      current = { el: ov, onClose: opts.onClose };
      if (opts.auto) { autoTimer = setTimeout(close, opts.autoMs || AUTO_MS); }
      if (primary) { primary.focus(); }
    }

    return {
      /** 阻塞式确认，取代 window.confirm：onOk / onCancel 均可选。 */
      confirm: function (message, onOk, onCancel) {
        show({
          kind: 'warn',
          message: message,
          buttons: [
            { label: t('common.cancel'), cls: 'btn btn-ghost btn-sm', onClick: onCancel },
            { label: t('common.ok'), cls: 'btn btn-primary btn-sm', onClick: onOk, primary: true }
          ]
        });
      },
      /** 多选弹窗（未保存配置拦截的三选一）：buttons = [{label, cls, onClick, primary}]。 */
      choose: function (kind, title, message, buttons) {
        show({ kind: kind, title: title, message: message, buttons: buttons });
      },
      /** 阻塞式告知：必须点击「确定」才关闭，用于不该被错过的错误。
       *  onClose 在关闭后执行（点确定/点背景/ESC 都算），用于「看完再刷新」。 */
      alert: function (message, kind, onClose) {
        show({ kind: kind || 'danger', message: message, onClose: onClose });
      },
      /** 居中轻告知：约 2.6s 自动消失，点击或 ESC 可提前关闭。 */
      auto: function (message, kind) {
        show({ kind: kind || 'info', message: message, auto: true });
      },
      /** 分级入口（承接旧 toast 语义）：danger 阻塞必读，其余自动消失。 */
      notify: function (message, kind) {
        if (kind === 'danger') { show({ kind: 'danger', message: message }); }
        else { show({ kind: kind || 'info', message: message, auto: true }); }
      },
      close: close
    };
  })();

  /**
   * 兼容壳：既有 17 处 toast(msg, kind) 调用点原样保留，
   * 统一路由到 JyncDialog —— danger 阻塞式，ok/warn/info 居中自动消失。
   */
  function toast(message, kind) {
    JyncDialog.notify(message, kind);
  }

  /* ─── API 调用 ──────────────────────────────────────────── */

  /**
   * POST，返回解析好的 JSON。
   *
   * json=true 时补上 Content-Type，否则 Spring 的 @RequestBody 会以 415 拒收 ——
   * 表单式调用不带 body，不能无条件加这个头。
   */
  function postJson(url, body, json) {
    var headers = { 'Accept': 'application/json' };
    if (json) headers['Content-Type'] = 'application/json';
    // CSRF：表单由 Thymeleaf 自动注入隐藏域，fetch 得自己带头。
    // 令牌在 layout.html 的 <meta> 里，所以整个 JS 层只有这一处要管。
    var token = document.querySelector('meta[name="_csrf"]');
    var header = document.querySelector('meta[name="_csrf_header"]');
    if (token && header && token.content && header.content) {
      headers[header.content] = token.content;
    }
    return fetch(url, {
      method: 'POST',
      headers: headers,
      body: body
    }).then(function (response) {
      // 会话过期会被安全层拦成 401 JSON。此时页面上的一切操作都已无效，
      // 停在原地只会让用户对着「未授权」反复重试。这里重载而不是跳转到
      // 拼出来的 /login：重载走的是当前 URL，由安全层自己重定向，
      // 于是 context-path 和多层路径（如 /projects/1/conversions/...）都不会拼错。
      if (response.status === 401) {
        window.location.reload();
        return { success: false, message: 'error.sessionExpired' };
      }
      return response.json().catch(function () {
        // 非 JSON 响应说明是意外的服务端错误，把状态码带出来
        return { success: false, message: 'HTTP ' + response.status };
      });
    });
  }

  /**
   * GET，返回解析好的 JSON，约定与 postJson 完全一致：
   * 401 视为会话过期，重载当前 URL（为什么重载而不是拼 /login，见 postJson 里的注释）；
   * 非 JSON 响应兜底成 { success:false, message:'HTTP 状态码' }，调用方永远不会拿到 rejection。
   * GET 不改状态，CSRF 防护不拦它，所以不像 postJson 那样带令牌。
   */
  function getJson(url) {
    return fetch(url, {
      method: 'GET',
      headers: { 'Accept': 'application/json' }
    }).then(function (response) {
      if (response.status === 401) {
        window.location.reload();
        return { success: false, message: 'error.sessionExpired' };
      }
      return response.json().catch(function () {
        return { success: false, message: 'HTTP ' + response.status };
      });
    });
  }

  /**
   * POST 并以 SSE 逐段读取，返回 Promise<payload|null>。
   *
   * 与 postJson 的约定一致：401 重载页面并返回会话过期对象；CSRF 令牌同样取自
   * layout.html 的 <meta>。额外的约定是「null 表示服务端没给流」——旧版后端、
   * 或被网关缓冲成普通响应的情况，调用方应退回 postJson，功能不降级只是不实时。
   */
  function postSse(url, onDelta) {
    var headers = { 'Accept': 'text/event-stream' };
    var token = document.querySelector('meta[name="_csrf"]');
    var header = document.querySelector('meta[name="_csrf_header"]');
    if (token && header && token.content && header.content) {
      headers[header.content] = token.content;
    }
    return fetch(url, { method: 'POST', headers: headers }).then(function (response) {
      if (response.status === 401) {
        window.location.reload();
        return { success: false, message: 'error.sessionExpired' };
      }
      var ctype = response.headers.get('Content-Type') || '';
      if (ctype.indexOf('text/event-stream') >= 0
          && response.body && response.body.getReader) {
        return readSse(response, onDelta);
      }
      // The stream was buffered into a plain response (proxy/gateway) or the browser lacks a
      // streaming body. That response already carries the finished payload — returning null
      // here would make the caller POST /draft a second time and the server would run the AI
      // generation twice. Parse it; null (fall back to a fresh POST) only when it is not JSON.
      return response.json().catch(function () { return null; });
    });
  }

  /**
   * 把 SSE 字节流解析成事件：event: 行定种类，data: 行带 JSON。
   * delta → onDelta(text)；done → resolve(payload) 并取消读取。
   * 流结束都没等到 done 视为中断，reject 交给调用方善后。
   */
  function readSse(response, onDelta) {
    return new Promise(function (resolve, reject) {
      var reader = response.body.getReader();
      var decoder = new TextDecoder('utf-8');
      var buffer = '';
      var pendingEvent = null;
      var settled = false;

      function processLine(line) {
        if (line === '') { pendingEvent = null; return; }
        if (line.indexOf('event:') === 0) {
          pendingEvent = line.substring(6).trim();
          return;
        }
        if (line.indexOf('data:') !== 0) return;
        var data = line.substring(5).trim();
        if (!data) return;
        var parsed;
        try { parsed = JSON.parse(data); } catch (e) { return; }
        if (pendingEvent === 'delta') {
          if (parsed && parsed.text) onDelta(parsed.text);
        } else if (pendingEvent === 'done') {
          settled = true;
          resolve(parsed);
          reader.cancel().catch(function () { /* 服务端可能已经关了，无所谓 */ });
        }
      }

      function pump() {
        reader.read().then(function (result) {
          if (settled) return;
          if (result.done) {
            if (buffer) processLine(buffer);
            if (!settled) reject(new Error('stream ended before done'));
            return;
          }
          buffer += decoder.decode(result.value, { stream: true });
          var idx;
          while ((idx = buffer.indexOf('\n')) >= 0) {
            var line = buffer.substring(0, idx);
            if (line.charAt(line.length - 1) === '\r') {
              line = line.substring(0, line.length - 1);
            }
            buffer = buffer.substring(idx + 1);
            processLine(line);
            if (settled) return;
          }
          pump();
        }, function (err) {
          if (!settled) reject(err);
        });
      }
      pump();
    });
  }

  /**
   * 按钮加载态：记下原内容 → 禁用 → 换成转圈 → 任务落定后恢复原样。
   *
   * 恢复用 then 的双参形式而不是 finally：效果相同，但不依赖较新的 Promise 特性，
   * 与本文件的兼容基线一致。业务错误应由 task 自己 catch（并 toast），
   * 这里的兜底只负责一件事——按钮无论如何都会恢复，不会永远卡在加载态。
   */
  function withBusy(btn, busyHtml, task) {
    var original = btn.innerHTML;
    btn.disabled = true;
    btn.innerHTML = busyHtml;
    function restore() {
      btn.disabled = false;
      btn.innerHTML = original;
    }
    // Restore the button but PROPAGATE the failure: returning restore() in the rejection
    // handler turned every failed save into a resolved promise, so the caller's
    // promise.catch (the error dialog) never ran — the button just blinked and did nothing.
    return task().then(function (value) {
      restore();
      return value;
    }, function (error) {
      restore();
      throw error;
    });
  }

  /** 加载态按钮 HTML：spinner + data-busy-text（无文案时不留尾随空格） */
  function busyLabel(btn) {
    var text = btn.dataset.busyText;
    return '<span class="spin"></span>' + (text ? ' ' + text : '');
  }

  /**
   * 这两条拒绝只针对「已保存的配置」。详情页的开关与对象勾选直接渲染自同一份
   * 配置，全新渲染的页面不可能「看着全开」却被服务端判为空 —— 收到它只说明这一页
   * 已经过期（另一个标签页或另一位管理员保存过、浏览器前进后退缓存）。留在旧页面
   * 上只会反复撞同一堵墙，确认后刷新，让用户看到真正需要打开什么。
   */
  var STALE_CONFIG_REFUSAL = {
    'error.project.no.options': true,
    'error.project.no.objects': true
  };

  /** 带加载态的动作按钮，完成后可选刷新页面 */
  function bindActionButton(btn) {
    btn.addEventListener('click', function (e) {
      e.preventDefault();
      if (/\/(start|sync-now|cdc-rebaseline)(\?|$)/.test(btn.dataset.action || '')) {
        document.dispatchEvent(new Event('jync:full-load-poll'));
      }

      // 这里不用 withBusy：下方 reload 分支刻意「不恢复」按钮 ——
      // 保持加载态直到页面刷新，避免重载前按钮文案闪回原样
      var run = function () {
        var original = btn.innerHTML;
        btn.disabled = true;
        btn.innerHTML = busyLabel(btn);

        postJson(btn.dataset.action).then(function (payload) {
          var text = payload.summary
            ? t(payload.message) + ' — ' + payload.summary
            : t(payload.message);
          // 出错时摘要已经点名了条数/原因/表名，这里只补一句"明细在哪"。
          // 曾经把前三条错误原文各弹一个窗（每条都带完整 DDL），用户要按四次「确定」，
          // 还得自己从三段几乎相同的文本里认出原因；原文仍在变更日志里，不必搬进弹窗。
          if (payload.errors && payload.errors.length) {
            text += ' ' + t('msg.sync.errors.hint');
          }
          // 过期页面的「配置为空」拒绝：确认框一关就刷新（按钮保持加载态直到刷新）。
          // 表单里有未保存的修改时不刷新 —— 那会静默丢掉用户的编辑；此时走普通
          // 错误弹窗，文案里已经写明要先保存。
          if (!payload.success && STALE_CONFIG_REFUSAL[payload.message] && !configDirty) {
            JyncDialog.alert(text, 'danger', function () { window.location.reload(); });
            return;
          }
          // 服务端可用 toastKind 指定级别（如「已排队补跑」用 warn），缺省按成败二色
          toast(text, payload.toastKind || (payload.success ? 'ok' : 'danger'));

          // 跳过的表不是错误，但必须点名：否则「表一直不动」和「本轮无事发生」无法区分
          if (payload.skippedTables && payload.skippedTables.length) {
            payload.skippedTables.slice(0, 3).forEach(function (s) {
              toast(t('msg.sync.skipped') + ' ' + s.table + ': ' + s.reason, 'warn');
            });
          }

          // noReload：请求被接受但没有真正执行完（如补跑排队），页面不该刷新
          if (payload.success && payload.noReload !== true && btn.dataset.reload === 'true') {
            setTimeout(function () { window.location.reload(); }, 850);
            return;
          }
          btn.disabled = false;
          btn.innerHTML = original;
        }).catch(function (err) {
          toast(describeError(err), 'danger');
          btn.disabled = false;
          btn.innerHTML = original;
        });
      };

      // B9：配置有未保存修改时，先拦住「按配置执行」的动作（启动/立即同步/
      // 重建基线）弹三选一；data-confirm 的二次确认（重建基线两者都有）在
      // 用户选完配置来源之后才出现，顺序 = 未保存拦截 → 危险确认 → 执行。
      var proceed = function () {
        if (btn.dataset.confirm) { JyncDialog.confirm(btn.dataset.confirm, run); return; }
        run();
      };
      if (configActionBlocked(btn)) { showDirtyChoice(proceed); } else { proceed(); }
    });
  }

  /**
   * 「全量重灌」：后台任务 + 轮询 + 取消。按钮第一次点击启动任务，任务运行时同一个
   * 按钮变成「取消重灌」；轮询结束前不刷新页面，页面上的全量进度卡片会自己更新。
   */
  function bindTableReload(btn) {
    var original = btn.innerHTML;
    var jobId = null;
    var timer = null;
    var starting = false;

    function spinner(text) {
      return '<span class="spin"></span> ' + text;
    }

    function stopPolling() {
      if (timer) {
        clearInterval(timer);
        timer = null;
      }
    }

    function restore() {
      stopPolling();
      jobId = null;
      starting = false;
      btn.disabled = false;
      btn.innerHTML = original;
    }

    function showCancel() {
      btn.disabled = false;
      btn.innerHTML = '<svg class="ico"><use href="#x-lg"/></svg><span>'
          + t('tableReload.cancel') + '</span>';
    }

    function poll() {
      if (!jobId) { return; }
      getJson(btn.dataset.action + '/' + encodeURIComponent(jobId)).then(function (payload) {
        if (!jobId) { return; }
        if (!payload.success) {
          toast(t(payload.message || 'error.table.reload.job.unknown'), 'danger');
          restore();
          return;
        }
        var job = payload.job || {};
        if (job.status === 'RUNNING') {
          showCancel();
          return;
        }
        if (job.status === 'CANCELLING') {
          btn.disabled = true;
          btn.innerHTML = spinner(btn.dataset.cancellingText || t('tableReload.cancelling'));
          return;
        }
        stopPolling();
        jobId = null;
        if (job.status === 'DONE') {
          var summary = job.summary ? ' — ' + job.summary : '';
          toast(t('msg.table.reload.done') + summary, 'ok');
          setTimeout(function () { window.location.reload(); }, 850);
          return;
        }
        if (job.status === 'CANCELLED') {
          toast(t('msg.table.reload.cancelled'), 'warn');
          restore();
          return;
        }
        toast(t(job.message || 'error.table.reload.failed'), 'danger');
        restore();
      }).catch(function () {
        if (!jobId) { return; }
        toast(t('error.unexpected'), 'danger');
        restore();
      });
    }

    function start() {
      starting = true;
      btn.disabled = true;
      btn.innerHTML = spinner(btn.dataset.runningText || t('tableReload.running'));
      var url = btn.dataset.action + '?table=' + encodeURIComponent(btn.dataset.table || '');
      postJson(url, null, false).then(function (payload) {
        if (!payload.success) {
          toast(t(payload.message || 'error.table.reload.failed'), 'danger');
          restore();
          return;
        }
        jobId = payload.jobId;
        starting = false;
        toast(t('msg.table.reload.started'), 'ok');
        showCancel();
        timer = setInterval(poll, 1000);
        poll();
      }).catch(function () {
        toast(t('error.unexpected'), 'danger');
        restore();
      });
    }

    function cancel() {
      if (!jobId) { return; }
      stopPolling();
      btn.disabled = true;
      btn.innerHTML = spinner(btn.dataset.cancellingText || t('tableReload.cancelling'));
      postJson(btn.dataset.action + '/' + encodeURIComponent(jobId) + '/cancel', null, false)
          .then(function (payload) {
            if (!payload.success) {
              toast(t(payload.message || 'error.table.reload.cancelFailed'), 'danger');
              restore();
              return;
            }
            toast(t('msg.table.reload.cancelling'), 'warn');
            timer = setInterval(poll, 1000);
            poll();
          }).catch(function () {
            toast(t('error.unexpected'), 'danger');
            restore();
          });
    }

    btn.addEventListener('click', function () {
      if (starting) { return; }
      if (jobId) {
        JyncDialog.confirm(btn.dataset.confirmCancel, cancel);
        return;
      }
      var proceed = function () { JyncDialog.confirm(btn.dataset.confirm, start); };
      if (configActionBlocked(btn)) {
        showDirtyChoice(proceed);
      } else {
        proceed();
      }
    });
  }

  /**
   * Redis 缓存重建按钮。
   *
   * 与 api-btn 的唯一差别是 sweep 参数：是否先清空本项目前缀下的键，由页面上的
   * 开关在「点击时」决定，而 api-btn 的 data-action 是渲染时写死的。其余行为沿用
   * 同一套约定 —— 危险操作先二次确认、请求中保持加载态、成功 toast 后刷新页面
   * （按钮保持加载态直到刷新，避免文案闪回原样）。
   */
  function bindRedisRebuild(btn) {
    btn.addEventListener('click', function (e) {
      e.preventDefault();
      if (btn.disabled) { return; }
      var sweep = document.getElementById('redis-rebuild-sweep');
      var sweeping = !!(sweep && sweep.checked);
      var url = btn.dataset.action + (sweeping ? '?sweep=true' : '');
      var confirmText = sweeping ? btn.dataset.confirmSweep : btn.dataset.confirm;

      var run = function () {
        var original = btn.innerHTML;
        btn.disabled = true;
        btn.innerHTML = busyLabel(btn);
        postJson(url).then(function (payload) {
          if (payload.success) {
            var summary = '';
            if (payload.tables !== undefined && payload.tables !== null) {
              summary = t('msg.redis.rebuild.summary')
                .replace('{0}', String(payload.tables))
                .replace('{1}', String(payload.rows))
                .replace('{2}', String(payload.sweptKeys));
            }
            var text = t(payload.message) + (summary ? ' — ' + summary : '');
            toast(text, 'ok');
            if (btn.dataset.reload === 'true') {
              setTimeout(function () { window.location.reload(); }, 850);
              return;
            }
            btn.disabled = false;
            btn.innerHTML = original;
            return;
          }
          toast(t(payload.message), 'danger');
          btn.disabled = false;
          btn.innerHTML = original;
        }).catch(function (err) {
          toast(describeError(err), 'danger');
          btn.disabled = false;
          btn.innerHTML = original;
        });
      };

      if (confirmText) { JyncDialog.confirm(confirmText, run); } else { run(); }
    });
  }

  /* ─── B9：项目配置的未保存修改 ────────────────────────────────────────
   * 运行控制按钮（启动 / 立即同步 / 重建基线）执行的都是服务端「已保存」的
   * 配置。用户改了表单没点保存就直接点按钮时，旧行为是静默按旧配置跑，用户
   * 以为改生效了。现在：①表单变脏即在按钮区亮出「配置未保存」徽标；②点这些
   * 动作时弹居中三选一 —— 保存并执行 / 按已保存配置执行 / 取消。
   * 只在存在 #config-form 的项目详情页生效，其余页面零影响。 */
  var configForm = null;
  var configDirty = false;

  /**
   * 脏标记唯一入口。原生 input/change 之外，「程序化改勾选态」的路径（策略卡片
   * 点选、对象选择全选/清空）也必须走这里：click 冒泡阶段由 JS 置 checked=true
   * 会压掉随后的原生激活行为 —— 勾选态没有「发生变化」，change 不再派发，挂在
   * 表单上的监听收不到，脏标记必须显式补记，否则三选一拦截与徽标全部失效。
   */
  function markConfigDirty() {
    // 没有 #config-form 的页面（新建/编辑项目）不存在运行控制拦截，记脏无意义
    if (!configForm || configDirty) { return; }
    configDirty = true;
    setDirtyBadge(true);
  }

  function initConfigDirtyTracking() {
    configForm = document.getElementById('config-form');
    if (!configForm) { return; }
    // Filtering the object list is not a configuration edit; otherwise typing a filter
    // forces the "unsaved configuration" dialog on Start/Sync now.
    function markUnlessFilter(event) {
      if (event.target && event.target.closest && event.target.closest('[data-filter]')) {
        return;
      }
      markConfigDirty();
    }
    configForm.addEventListener('input', markUnlessFilter);
    configForm.addEventListener('change', markUnlessFilter);
    // 首屏的推荐勾选不是用户改的，但它确实还没保存：data-original-strategy 是已保存
    // 策略，两者不一致就按「配置未保存」处理。否则点「开启自动同步」会不经确认按
    // 已保存的轮询策略启动，界面却还勾着日志 CDC，随后推荐条件失效、轮询按钮浮出来。
    var picked = configForm.querySelector('input[name=captureStrategy]:checked');
    var stored = configForm.getAttribute('data-original-strategy');
    if (picked && stored && picked.value !== stored) {
      markConfigDirty();
    }
  }

  function setDirtyBadge(dirty) {
    document.querySelectorAll('[data-role="dirty-badge"]').forEach(function (el) {
      el.classList.toggle('is-hidden', !dirty);
    });
  }

  /** 受未保存配置影响的动作：URL 命中 start / sync-now / cdc-rebaseline 才拦。 */
  var CONFIG_RUN_ACTION = /\/(start|sync-now|cdc-rebaseline|table-reload(?:-job)?)(\?|$)/;

  function configActionBlocked(btn) {
    return !!(configForm && configDirty
        && CONFIG_RUN_ACTION.test(btn.getAttribute('data-action') || ''));
  }

  /**
   * 「保存并执行」：把表单序列化 POST 到配置端点再执行原动作。走表单编码而不是
   * 原生 submit，页面不刷新，动作才能接着跑；CSRF 双保险 —— Thymeleaf 注入的
   * 隐藏域随 FormData 带上，meta 令牌也补进请求头（与 postJson 同款）。
   *
   * <p>服务端对带 {@code X-Jync-Ajax} 的提交返回 JSON 而不是 PRG 重定向，所以这里
   * 不再跟随重定向解析整页 HTML（那等于为一次保存重新渲染包含上万张表的详情页）。
   */
  function saveConfigThen(done) {
    postConfigForm().then(function (p) {
      if (!p) { return; }                       // 会话过期，页面正在重载
      if (!p.ok) { throw new Error(p.message || 'HTTP ' + p.status); }
      applySavedConfig(p);
      // 策略切换的服务端 reload 提示在这里被有意忽略：动作本身带 data-reload，
      // 跑完会整页刷新；先刷新一次再执行动作反而会让「保存并执行」什么都没执行。
      done();
    }).catch(function (err) {
      JyncDialog.alert(t('dirty.saveFailed') + ' ' + describeError(err), 'danger');
    });
  }

  /** 配置表单以 AJAX 方式提交，解析服务端 JSON；会话/非 JSON 响应直接整页重载。 */
  function postConfigForm() {
    var headers = {
      'Content-Type': 'application/x-www-form-urlencoded',
      'Accept': 'application/json',
      // 命中共用路径上带该头的映射，拿到 JSON 而不是 302。
      'X-Jync-Ajax': '1'
    };
    var token = document.querySelector('meta[name="_csrf"]');
    var header = document.querySelector('meta[name="_csrf_header"]');
    if (token && header && token.content && header.content) {
      headers[header.content] = token.content;
    }
    return fetch(configForm.getAttribute('action'), {
      method: 'POST',
      headers: headers,
      body: new URLSearchParams(new FormData(configForm)).toString()
    }).then(function (response) {
      var type = response.headers.get('Content-Type') || '';
      // 会话过期会被安全层重定向到登录页（fetch 跟随后是 200 HTML）；其余非 JSON
      // 响应也说明页面已经不可信。重载当前 URL，由安全层/详情页展示真实状态。
      if (response.status === 401 || type.indexOf('application/json') < 0) {
        window.location.reload();
        return null;
      }
      return response.json().then(function (p) {
        p.status = response.status;
        return p;
      });
    });
  }

  /**
   * 保存成功后同步页面状态：清掉「未保存」徽标、把刚保存的策略记为基线、按服务端
   * 结论刷新启动/立即同步的可用性，并把对象选择面板排版成服务端会渲染的样子。
   * 只移动/清空已有节点，不重建列表。
   */
  function applySavedConfig(p) {
    configDirty = false;
    setDirtyBadge(false);
    var picked = configForm.querySelector('input[name=captureStrategy]:checked');
    if (picked) { configForm.setAttribute('data-original-strategy', picked.value); }
    applyNoSyncWork(p.noSyncWork);
    reorderPickers();
  }

  /**
   * 按「已勾选在前」重排每个对象选择列表，与详情页服务端渲染的顺序
   * （ProjectService.selectedFirst）同口径：先勾选组、再其余，组内保持原顺序。
   *
   * <p>AJAX 保存不重渲染页面，而服务端排版用的正是刚保存的选择；不在这里补一遍，
   * 用户点完保存看到的还是改动前的顺序，只能手动刷新才「生效」。只对保存成功调用：
   * 点勾选时重排会让行在光标下跳动。
   *
   * <p>appendChild 移动的是现有节点，事件监听、输入框内容与勾选状态都原样保留；
   * 列表头（.map-head）不在 .pick 里，位置不动。
   */
  function reorderPickers() {
    document.querySelectorAll('[data-role="picker"]').forEach(function (panel) {
      var list = panel.querySelector('.picker-list');
      if (!list) { return; }
      var rows = Array.prototype.slice.call(list.children).filter(function (el) {
        return el.classList.contains('pick');
      });
      var chosen = rows.filter(isPicked);
      var rest = rows.filter(function (row) { return !isPicked(row); });
      var sorted = chosen.concat(rest);
      var moved = sorted.some(function (row, i) { return row !== rows[i]; });
      sorted.forEach(function (row) { list.appendChild(row); });
      // 列表是 260px 的内部滚动区：顺序变了而滚动位置不动，用户看到的是完全
      // 不同的几行。滚动到顶部展示勾选组；顺序没变（只改了别的配置）就别动，
      // 免得在浏览深处时被无故拉回。
      if (moved) { list.scrollTop = 0; }
      normalizeSavedMappings(panel);
    });
  }

  function isPicked(row) {
    var box = row.querySelector('input[type="checkbox"]');
    return !!(box && box.checked);
  }

  /**
   * 目标表名回落到服务端真正保存的值：未勾选的行不提交映射，同名映射也按「保持
   * 源表名」丢弃（ProjectService.normalizeTableNameMapping），这两类在刷新后的页面上
   * 都显示为空输入框 + 源表名占位符。保存后不刷新，这里补上同样的显示。
   */
  function normalizeSavedMappings(panel) {
    panel.querySelectorAll('.map-row').forEach(function (row) {
      var target = row.querySelector('.map-target');
      if (!target) { return; }
      var source = target.getAttribute('data-source') || '';
      if (!isPicked(row) || target.value === source) { target.value = ''; }
    });
  }

  /** 显式全不选或轮询选项全关时，启动/立即同步只会空跑：禁用并挂上服务端给的原因。 */
  function applyNoSyncWork(reason) {
    document.querySelectorAll('[data-role="api-btn"]').forEach(function (btn) {
      var action = btn.getAttribute('data-action') || '';
      if (!CONFIG_DISABLE_ON_NO_WORK.test(action)) { return; }
      if (!btn.hasAttribute('data-default-title')) {
        btn.setAttribute('data-default-title', btn.getAttribute('title') || '');
      }
      btn.disabled = !!reason;
      btn.setAttribute('title', reason || btn.getAttribute('data-default-title'));
    });
  }

  /** 保存按钮：后台保存，成功后只更新徽标/按钮状态，页面不刷新。 */
  function saveConfigAjax() {
    var saveBtn = document.querySelector('button[form="config-form"]');
    var task = function () {
      return postConfigForm().then(function (p) {
        if (!p) { return null; }
        if (!p.ok) { throw new Error(p.message || 'HTTP ' + p.status); }
        applySavedConfig(p);
        if (p.reload) {
          // 捕获策略真的切换了：CDC 面板与全量比对横幅要跟着服务端状态出现/消失，
          // 这块只有整页渲染能给。只在这一种情况下刷新。
          window.location.reload();
          return null;
        }
        JyncDialog.auto(p.message || t('msg.config.saved'), 'ok');
        return null;
      });
    };
    var promise = saveBtn ? withBusy(saveBtn, busyLabel(saveBtn), task) : task();
    promise.catch(function (err) {
      JyncDialog.alert(t('dirty.saveFailed') + ' ' + describeError(err), 'danger');
    });
  }

  /**
   * 证书字段的「上传」按钮：先暂存文件，再把服务端返回的绝对路径写回旁边的输入框。
   *
   * 输入框本身始终可以手填服务器上的路径 —— 上传只是把「选本地文件」变成「拿到一个
   * 可复制的路径」，所以保存仍然走表单提交的路径接口，两种来源共用同一条校验。
   * 与输入框联动派发 input 事件，让 dirty 跟踪知道这个字段变了。
   */
  function bindTlsUpload(btn) {
    var target = document.getElementById(btn.dataset.tlsUpload);
    var group = btn.closest('.input-group');
    var file = group ? group.querySelector('input[type="file"]') : null;
    if (!target || !file || !btn.dataset.uploadUrl) { return; }

    btn.addEventListener('click', function (e) {
      e.preventDefault();
      file.click();
    });

    file.addEventListener('change', function () {
      if (!file.files || !file.files.length) { return; }
      var data = new FormData();
      data.append('file', file.files[0]);
      withBusy(btn, busyLabel(btn), function () {
        return postJson(btn.dataset.uploadUrl, data).then(function (payload) {
          // 清空选择，同一个文件再次上传也会触发 change。
          file.value = '';
          if (payload.success && payload.path) {
            target.value = payload.path;
            target.dispatchEvent(new Event('input', { bubbles: true }));
          } else {
            // 401 由 postJson 转成 message（页面随即重载），其余失败回 error key。
            toast(t(payload.error || payload.message || 'error.tls.saveFailed'), 'danger');
          }
        }, function (err) {
          file.value = '';
          toast(describeError(err), 'danger');
        });
      });
    });
  }

  /**
   * 配置表单的唯一提交入口。B8 的「切换到日志 CDC」确认框也收在这里：文案
   * （cdc.switch.confirm）明示两个后果——①目标库全量重建、②源库 DELETE 从此会同步
   * 删除目标数据（轮询看不到 DELETE）。data-original-strategy 是「已保存」策略：就绪
   * 探测推荐的勾选尚未落库，首次保存它同样属于一次真实的策略切换，必须看到确认。
   * 只有「值变了且新值是任一日志 CDC（isLogCdcStrategy，与后端 isLogCdc() 同口径）」
   * 才拦截。确认后走同一条 AJAX 保存路径，不再用 form.submit()（程序化提交绕过本
   * 监听器，会退回整页刷新）。
   */
  function bindConfigSave() {
    if (!configForm) { return; }
    configForm.addEventListener('submit', function (e) {
      // A submitter with its own formAction (the Kafka source Precheck button) is a
      // deliberate POST to another endpoint; leave the native submission alone.
      if (e.submitter && e.submitter.formAction) {
        return;
      }
      e.preventDefault();
      var picked = configForm.querySelector('input[name=captureStrategy]:checked');
      var original = configForm.getAttribute('data-original-strategy');
      if (picked && original && picked.value !== original
          && isLogCdcStrategy(picked.value)) {
        JyncDialog.confirm(t('cdc.switch.confirm'), saveConfigAjax);
        return;
      }
      saveConfigAjax();
    });
  }

  /** 运行控制里受「为空的配置」影响的动作（重建基线属于 CDC，不在此列）。 */
  var CONFIG_DISABLE_ON_NO_WORK = /\/(start|sync-now)(\?|$)/;

  function showDirtyChoice(next) {
    // 项目运行中保存按钮被服务端禁用（配置锁定），此时不提供「保存并执行」，
    // 只留「按已保存配置执行 / 取消」，并把原因写进弹窗文案。
    var saveBtn = document.querySelector('button[form="config-form"]');
    var canSave = !!(saveBtn && !saveBtn.disabled);
    var buttons = [
      { label: t('common.cancel'), cls: 'btn btn-ghost btn-sm' },
      { label: t('dirty.runSaved'), cls: 'btn btn-ghost btn-sm', onClick: next }
    ];
    if (canSave) {
      buttons.push({
        label: t('dirty.saveAndRun'),
        cls: 'btn btn-primary btn-sm',
        primary: true,
        onClick: function () { saveConfigThen(next); }
      });
    }
    JyncDialog.choose('warn', t('dirty.title'),
        t(canSave ? 'dirty.message' : 'dirty.messageRunning'), buttons);
  }

  /* ─── 连接测试 ──────────────────────────────────────────── */

  /** 直接用表单当前值测试，不需要先保存 —— 自定义驱动最容易填错，先验证再存 */
  function bindConnectionTest(btn) {
    btn.addEventListener('click', function (e) {
      e.preventDefault();
      var form = document.getElementById(btn.dataset.form);
      if (!form) return;

      var out = document.getElementById('test-result');

      withBusy(btn, busyLabel(btn), function () {
        return postJson(btn.dataset.action, new FormData(form)).then(function (p) {
          if (!out) {
            toast(t(p.success ? (btn.dataset.okKey || 'db.testSuccess')
                              : (btn.dataset.failKey || 'db.testFailed'))
              // p.message 可能是 i18n key，t() 找不到时原样返回（驱动的英文报错不受影响）
              + (p.message ? ': ' + t(p.message) : ''), p.success ? 'ok' : 'danger');
            return;
          }
          out.className = 'alert ' + (p.success ? 'alert-ok' : 'alert-danger');
          out.innerHTML = '';

          var iconEl = icon(p.success ? 'check-circle-fill' : 'x-circle-fill');
          var body = document.createElement('div');
          body.className = 'alert-body';

          var head = document.createElement('strong');
          head.textContent = t(btn.dataset.okKey || 'db.testSuccess');
          if (!p.success) head.textContent = t(btn.dataset.failKey || 'db.testFailed');
          body.appendChild(head);

          /* 数据库测试给 productInfo/jdbcUrl，AI 测试给 model/endpoint —— 同一套渲染，
             各自用自己的字段名，不必为了复用而假装是另一种东西 */
          [p.productInfo || p.model, p.driverInfo, p.success ? null : t(p.message),
            p.jdbcUrl || p.endpoint]
            .forEach(function (line, idx) {
              if (!line) return;
              var div = document.createElement('div');
              div.className = idx === 0 ? 'small' : 'small muted';
              if (idx >= 2) div.classList.add('mono');
              div.textContent = line;
              body.appendChild(div);
            });

          // Omit the timing line when the payload carries no elapsedMs — otherwise it renders
          // the literal "undefined ms".
          if (typeof p.elapsedMs === 'number') {
            var ms = document.createElement('div');
            ms.className = 'small muted';
            ms.textContent = p.elapsedMs + ' ms';
            body.appendChild(ms);
          }

          // CDC 就绪探测逐项结果:四种支持日志 CDC 的源库 payload 都可能携带 cdcChecks,
          // 是附加信息,不影响上面的成败判定;detail 是驱动/探测给的原文,textContent 防注入。
          // 标题按表单当前类型选,否则 Oracle/PG/SQLServer 都顶着「MySQL CDC」;
          // 目标连接带的是「能不能建表」这一项,顶着 LogMiner 就绪检查会驴唇不对马嘴。
          var checks = p.cdcChecks;
          if (checks && checks.length) {
            var title = document.createElement('div');
            title.className = 'test-line cdc-title';
            var typeSel = document.getElementById('type');
            var roleEl = document.querySelector('input[name="role"]:checked');
            var titleKey = (roleEl && roleEl.value === 'TARGET')
                    ? 'cdc.probe.title.target'
                    : {
                        MYSQL: 'cdc.probe.title',
                        ORACLE: 'cdc.probe.title.oracle',
                        // v1.9.0: 达梦/崖山走 Oracle 方言家族的 LogMiner 探测,标题跟着
                        // 家族走,否则会顶着「MySQL CDC 就绪检查」
                        DM: 'cdc.probe.title.oracle',
                        YASHANDB: 'cdc.probe.title.oracle',
                        POSTGRESQL: 'cdc.probe.title.postgres',
                        SQLSERVER: 'cdc.probe.title.sqlserver'
                      }[(typeSel && typeSel.value) || 'MYSQL'] || 'cdc.probe.title';
            title.textContent = t(titleKey);
            body.appendChild(title);
            for (var i = 0; i < checks.length; i++) {
              var line = document.createElement('div');
              line.className = 'test-line ' + (checks[i].passed ? 'cdc-ok' : 'cdc-fail');
              line.textContent = (checks[i].passed ? '✓ ' : '✗ ')
                      + t('cdc.check.' + checks[i].name) + ' — ' + checks[i].detail;
              body.appendChild(line);
            }
          }

          out.appendChild(iconEl);
          out.appendChild(body);
          out.hidden = false;
        }).catch(function (err) {
          toast(describeError(err), 'danger');
        });
      });
    });
  }

  /* ─── 对象选择列表 ──────────────────────────────────────── */

  function bindPicker(panel) {
    var boxes = panel.querySelectorAll('input[type="checkbox"]');
    var counter = panel.querySelector('[data-count]');

    function refresh() {
      // 映射行的视觉状态跟着勾选走；全选/清空是程序化改动，不会触发 change，
      // 所以统一在这里刷新，而不是各自监听。
      panel.querySelectorAll('.map-row').forEach(function (row) {
        var cb = row.querySelector('input[type="checkbox"]');
        var on = !!(cb && cb.checked);
        row.classList.toggle('is-unchecked', !on);
        // 未勾选的行不提交映射。服务端已按已保存的选择渲染 disabled，这里负责
        // 单点/全选/清空之后同步；几千张表时每一行都提交两个字段会越过容器的
        // 请求参数上限，排在后面的勾选被静默丢弃。
        row.querySelectorAll('input[name="mappingSource"], .map-target').forEach(function (el) {
          el.disabled = !on;
        });
      });
      if (!counter) return;
      var n = 0;
      boxes.forEach(function (cb) { if (cb.checked) n++; });
      counter.textContent = (counter.dataset.template || '{0}/{1}')
        .replace('{0}', n).replace('{1}', boxes.length);
    }

    panel.querySelectorAll('[data-all]').forEach(function (b) {
      b.addEventListener('click', function (e) {
        e.preventDefault();
        // 只勾选当前可见的项，这样「搜索 + 全选」可以组合使用。
        // 程序化勾选不触发 change，配置表单的脏标记在这里显式补记。
        var changed = false;
        boxes.forEach(function (cb) {
          if (cb.closest('.pick').style.display !== 'none' && !cb.checked) {
            cb.checked = true;
            changed = true;
          }
        });
        refresh();
        if (changed) { markConfigDirty(); }
      });
    });
    panel.querySelectorAll('[data-none]').forEach(function (b) {
      b.addEventListener('click', function (e) {
        e.preventDefault();
        var changed = false;
        boxes.forEach(function (cb) {
          if (cb.closest('.pick').style.display !== 'none' && cb.checked) {
            cb.checked = false;
            changed = true;
          }
        });
        refresh();
        if (changed) { markConfigDirty(); }
      });
    });
    panel.querySelectorAll('[data-filter]').forEach(function (input) {
      input.addEventListener('input', function () {
        var term = input.value.trim().toLowerCase();
        panel.querySelectorAll('.pick').forEach(function (row) {
          var label = row.querySelector('span');
          var text = label ? label.textContent.toLowerCase() : '';
          row.style.display = (!term || text.indexOf(term) !== -1) ? '' : 'none';
        });
      });
    });

    // 目标表名输入框实时去掉空格——目标表名是数据库标识符，空格不可能是它的一部分。
    // 勾选状态与箭头/输入框的明暗由 refresh() 统一刷新（全选/清空也要跟随）。
    panel.querySelectorAll('.map-target').forEach(function (target) {
      target.addEventListener('input', function (e) {
        // 中文等输入法组合期间不打断用户输入，组合结束后再清理。
        if (e.isComposing) return;
        var value = target.value;
        var cleaned = value.replace(/\s+/g, '');
        if (cleaned === value) return;
        // 保持光标位置：减去它前面被删掉的空格数。
        var pos = target.selectionStart;
        var caret = pos === null ? cleaned.length
          : value.slice(0, pos).replace(/\s+/g, '').length;
        target.value = cleaned;
        try { target.setSelectionRange(caret, caret); } catch (err) { /* 非文本输入框 */ }
      });
    });

    boxes.forEach(function (cb) { cb.addEventListener('change', refresh); });
    refresh();
  }

  /* ─── 驱动类检测 ────────────────────────────────────────── */

  function bindDriverDiscovery(btn) {
    btn.addEventListener('click', function (e) {
      e.preventDefault();
      var jar = document.getElementById('customJarPath');
      if (!jar || !jar.value.trim()) {
        toast(t('db.customJarPathHelp'), 'warn');
        return;
      }
      withBusy(btn, '<span class="spin"></span>', function () {
        return getJson(btn.dataset.action + '?jarPath=' + encodeURIComponent(jar.value.trim()))
          .then(function (p) {
            // 驱动类输入框就在 jar 卡片里:卡片隐藏时按钮和输入框都已 disabled,点不到,
            // 所以检测结果可以直接回填(用户已手填的非空值不覆盖)。
            var list = document.getElementById('driver-options');
            if (list) {
              list.innerHTML = '';
              (p.drivers || []).forEach(function (d) {
                var o = document.createElement('option');
                o.value = d;
                list.appendChild(o);
              });
            }
            if (p.drivers && p.drivers.length) {
              var input = document.getElementById('customDriver');
              if (input && !input.value.trim()) input.value = p.drivers[0];
              toast(p.drivers.join(', '), 'ok');
            } else {
              // getJson 的兜底载荷（HTTP xxx / error.sessionExpired）没有 drivers 字段，
              // 也落到这一支：p.message 经 t() 解析后原样 toast 出具体原因，不会静默失败
              toast(t(p.message || 'msg.no.drivers.declared'), 'warn');
            }
          })
          .catch(function (err) { toast(describeError(err), 'danger'); });
      });
    });
  }

  /* ─── 数据库类型切换：预填端口、显隐自定义区 ────────────── */

  // 挖掘账号区显隐 = 源端用途 AND Oracle 类型。类型下拉和用途单选任一切换都要重算,
  // 因此独立成函数:选了 Oracle 目标库时这两个输入框必须消失且禁用(残留值不提交)。
  function syncMinerSection(form) {
    var minerSection = document.getElementById('miner-section');
    if (!minerSection) return;
    var typeSel = form && form.querySelector('#type');
    var roleInput = form && form.querySelector('input[name="role"]:checked');
    var isOracle = typeSel && typeSel.value === 'ORACLE';
    var isSource = !roleInput || roleInput.value === 'SOURCE';
    var showMiner = isOracle && isSource;
    minerSection.hidden = !showMiner;
    minerSection.querySelectorAll('input').forEach(function (el) { el.disabled = !showMiner; });
  }

  /* 驱动卡片:只为商业信创预设与 CUSTOM 出现;标准产品整卡隐藏。
     required(CUSTOM / 驱动未内置)时字段直接展开、没有开关;其余预设由头部开关控制,
     打开才展开字段。收起或隐藏时必须禁用控件 —— hidden 不等于不提交,残留值会覆盖
     预设 URL 或劫持内置驱动。 */
  // 原生 MongoDB 复用同一个 customUrl 控件,只是改叫 URI:标签、占位符和帮助文案
  // 随类型切换。两侧文案都由模板写进 data-*,避免再维护一套 JS 文案表。
  function syncMongoUriCopy(nativeMongo) {
    var label = document.getElementById('customUrl-label');
    if (label) label.textContent = nativeMongo ? label.dataset.native : label.dataset.default;
    var urlInput = document.getElementById('customUrl');
    if (urlInput) {
      urlInput.placeholder = nativeMongo
          ? urlInput.dataset.nativePlaceholder : urlInput.dataset.defaultPlaceholder;
    }
    var help = document.getElementById('customUrl-help');
    if (help) help.textContent = nativeMongo ? help.dataset.native : help.dataset.default;
  }

  function setDriverCardState(card, available, required, nativeMongo) {
    if (!card) return;
    var toggle = card.querySelector('[data-role="vendor-driver-toggle"]');
    // 原生 MongoDB 没有可选的 jar:URI 直接可填,开关隐藏,jar/驱动类控件禁用。
    var unlocked = available && (required || nativeMongo || !!(toggle && toggle.checked));
    if (toggle) {
      toggle.checked = unlocked;
      toggle.disabled = !available || required || nativeMongo;
      var sw = toggle.closest('.switch');
      if (sw) sw.hidden = !available || required || nativeMongo;
    }
    card.hidden = !available;
    card.dataset.nativeMongo = nativeMongo ? 'true' : 'false';
    card.querySelectorAll('#customUrl')
      .forEach(function (el) { el.disabled = !unlocked; });
    card.querySelectorAll('#customJarPath,#customDriver,button[data-role="find-drivers"]')
      .forEach(function (el) { el.disabled = !unlocked || nativeMongo; });
    var body = document.getElementById('driver-card-body');
    if (body) body.hidden = !unlocked;
    var jarField = document.getElementById('jar-path-field');
    if (jarField) jarField.hidden = nativeMongo;
    var driverField = document.getElementById('driver-class-field');
    if (driverField) driverField.hidden = nativeMongo;
    var vendorHelp = document.getElementById('vendor-driver-help');
    if (vendorHelp) vendorHelp.hidden = nativeMongo;
  }

  function bindVendorDriverToggle(card) {
    var toggle = card.querySelector('[data-role="vendor-driver-toggle"]');
    if (!toggle) return;
    toggle.addEventListener('change', function () {
      setDriverCardState(card, true, card.dataset.required === 'true',
          card.dataset.nativeMongo === 'true');
    });
  }

  /**
   * 把类型下拉升级成可搜索的分组选择器。原生 <select> 仍是表单控件（hidden 只影响显示，
   * 值照常提交），分类和选项文本都从它读，服务端只渲染 <optgroup>，JS 不再维护第二份
   * 类型清单。选中后写回 select.value 并派发 change，端口预填、驱动卡片等既有逻辑不变。
   */
  function enhanceTypePicker(select) {
    var groupEls = select.querySelectorAll('optgroup');
    if (!groupEls.length) return;

    var groups = [];
    var entries = [];
    var wrap = document.createElement('div');
    wrap.className = 'type-picker';

    var trigger = document.createElement('button');
    trigger.type = 'button';
    trigger.className = 'input type-picker-trigger';
    trigger.setAttribute('aria-haspopup', 'listbox');
    trigger.setAttribute('aria-expanded', 'false');
    var value = document.createElement('span');
    value.className = 'type-picker-value';
    var caret = document.createElement('span');
    caret.className = 'type-picker-caret';
    caret.setAttribute('aria-hidden', 'true');
    caret.textContent = '▾';
    trigger.appendChild(value);
    trigger.appendChild(caret);

    var panel = document.createElement('div');
    panel.className = 'type-picker-panel';
    panel.hidden = true;

    var search = document.createElement('input');
    search.type = 'search';
    search.className = 'input type-picker-search';
    search.placeholder = select.dataset.searchPlaceholder || '';
    search.setAttribute('aria-label', select.dataset.searchPlaceholder || '');
    panel.appendChild(search);

    var list = document.createElement('div');
    list.className = 'type-picker-list';
    list.setAttribute('role', 'listbox');
    panel.appendChild(list);

    var empty = document.createElement('div');
    empty.className = 'type-picker-empty small muted';
    empty.textContent = select.dataset.searchEmpty || '';
    empty.hidden = true;
    panel.appendChild(empty);

    groupEls.forEach(function (optgroup) {
      var root = document.createElement('div');
      root.className = 'type-picker-group';
      var head = document.createElement('button');
      head.type = 'button';
      head.className = 'type-picker-group-head';
      head.setAttribute('aria-expanded', 'false');
      head.textContent = optgroup.label;
      var items = document.createElement('div');
      items.className = 'type-picker-items';
      items.hidden = true;
      var group = { root: root, head: head, items: items, open: false, entries: [] };

      optgroup.querySelectorAll('option').forEach(function (option) {
        var button = document.createElement('button');
        button.type = 'button';
        button.className = 'type-picker-option';
        button.setAttribute('role', 'option');
        button.textContent = option.text;
        var entry = { button: button, option: option, text: option.text, group: group };
        button.addEventListener('click', function () { choose(entry); });
        items.appendChild(button);
        group.entries.push(entry);
        entries.push(entry);
      });

      head.addEventListener('click', function () {
        group.open = !group.open;
        items.hidden = !group.open;
        head.setAttribute('aria-expanded', group.open ? 'true' : 'false');
      });

      root.appendChild(head);
      root.appendChild(items);
      list.appendChild(root);
      groups.push(group);
    });

    function currentEntry() {
      for (var i = 0; i < entries.length; i++) {
        if (entries[i].option.value === select.value) return entries[i];
      }
      return null;
    }

    // 勾选标记与分组展开状态：始终把当前类型所在分组展开，别让用户先找自己选了什么。
    function paint() {
      var current = currentEntry();
      value.textContent = current ? current.text : '';
      entries.forEach(function (entry) {
        entry.button.setAttribute('aria-selected', entry === current ? 'true' : 'false');
      });
      groups.forEach(function (group) {
        group.open = !!current && group === current.group;
        group.items.hidden = !group.open;
        group.head.setAttribute('aria-expanded', group.open ? 'true' : 'false');
      });
    }

    function filter() {
      var q = search.value.trim().toLowerCase();
      var visible = 0;
      groups.forEach(function (group) {
        var matched = 0;
        group.entries.forEach(function (entry) {
          var hit = !q || entry.text.toLowerCase().indexOf(q) >= 0
              || entry.option.value.toLowerCase().indexOf(q) >= 0;
          entry.button.hidden = !hit;
          if (hit) matched++;
        });
        group.root.hidden = matched === 0;
        group.items.hidden = q ? matched === 0 : !group.open;
        group.head.setAttribute('aria-expanded',
            (q ? matched > 0 : group.open) ? 'true' : 'false');
        visible += matched;
      });
      empty.hidden = visible > 0;
    }

    function setOpen(open) {
      panel.hidden = !open;
      trigger.setAttribute('aria-expanded', open ? 'true' : 'false');
      if (open) {
        search.value = '';
        filter();
        search.focus();
      }
    }

    function choose(entry) {
      select.value = entry.option.value;
      select.dispatchEvent(new Event('change', { bubbles: true }));
      paint();
      setOpen(false);
      trigger.focus();
    }

    trigger.addEventListener('click', function () { setOpen(panel.hidden); });
    search.addEventListener('input', filter);
    panel.addEventListener('keydown', function (ev) {
      if (ev.key === 'Escape') {
        setOpen(false);
        trigger.focus();
      }
    });
    document.addEventListener('click', function (ev) {
      if (!panel.hidden && !wrap.contains(ev.target)) setOpen(false);
    });

    // 先包一层再隐藏原生 select：hidden 只影响显示，值仍随表单提交。
    wrap.appendChild(trigger);
    wrap.appendChild(panel);
    select.parentNode.insertBefore(wrap, select);
    wrap.appendChild(select);
    select.hidden = true;
    select.setAttribute('aria-hidden', 'true');

    paint();
  }

  function bindTypeSelect(select) {
    enhanceTypePicker(select);
    // 用途单选变化不触发类型默认值接口,只重算挖掘账号区。
    var form = select.closest('form');
    if (form) {
      form.querySelectorAll('input[name="role"]').forEach(function (radio) {
        radio.addEventListener('change', function () { syncMinerSection(form); });
      });
    }

    function apply() {
      var requestedType = select.value;
      getJson(select.dataset.action + '?type=' + encodeURIComponent(requestedType))
        .then(function (p) {
          // The user switched again while this response was in flight: applying it would
          // put type A's default port/URL under type B's label.
          if (select.value !== requestedType) return;
          // getJson 的兜底载荷（success:false）不含任何预填字段：直接返回，
          // 和旧版「静默失败」一致，不能拿 undefined 去改端口和卡片显隐
          if (p.success === false) return;
          var port = document.getElementById('port');
          // 只在端口为空或还是上一个类型的默认值时才覆盖，避免抹掉用户手填的值
          if (port && p.portOptional) {
            // SQL Server 的命名实例没有固定端口（由 SQL Browser 解析），普通实例留空也
            // 默认 1433：切到该类型时清掉上一类型自动填的端口，别让 1433 混进 URL。
            if (!port.value.trim() || port.dataset.autofilled === 'true') {
              port.value = '';
              port.dataset.autofilled = 'true';
            }
          } else if (port && p.defaultPort) {
            if (!port.value.trim() || port.dataset.autofilled === 'true') {
              port.value = p.defaultPort;
              port.dataset.autofilled = 'true';
            }
          }
          var sqlServerPortHelp = document.getElementById('sqlserver-port-help');
          if (sqlServerPortHelp) {
            sqlServerPortHelp.hidden = p.portOptional !== true;
          }
          var custom = document.getElementById('custom-section');
          if (custom) {
            custom.hidden = !p.custom;
            // hidden alone still submits the controls: a stale CUSTOM URL/dialect family would
            // ride along under another type. Disable them, the same way the jar-card inputs are
            // handled. The family is a <select>, so the selector must cover selects too.
            custom.querySelectorAll('input, select').forEach(function (el) { el.disabled = !p.custom; });
          }
          // 驱动卡片始终渲染:未内置的预设(GBase/神通/GaussDB/CUSTOM)必填,内置驱动的
          // 预设(GoldenDB/TiDB/MySQL 等)由厂商驱动开关按需展开。bundled 由服务端查 classpath 得出。
          var jarCard = document.getElementById('jar-card');
          if (jarCard) {
            var nativeMongo = p.nativeMongo === true;
            // 未内置驱动的预设必须填 jar;自定义连接整卡必填;其余信创预设可选手动开。
            // 原生 MongoDB 的驱动已内置,卡片只留 URI:不需要 jar,也不显示开关。
            var required = !nativeMongo && (p.custom || p.bundled === false);
            var available = nativeMongo || required || p.vendorDriver === true;
            // 切换类型时清空三个覆盖值:上一个类型填的 URL 会覆盖新类型的 URL 模板,
            // 残留的 jar 路径/驱动类会劫持新类型的内置驱动。清空后回退到预设。
            ['customUrl', 'customJarPath', 'customDriver'].forEach(function (id) {
              var el = document.getElementById(id);
              if (el) el.value = '';
            });
            setDriverCardState(jarCard, available, required, nativeMongo);
            syncMongoUriCopy(nativeMongo);
            var cardHint = document.getElementById('driver-card-hint');
            if (cardHint) {
              cardHint.textContent = nativeMongo ? cardHint.dataset.native
                  : (required ? cardHint.dataset.default : cardHint.dataset.optional);
            }
          }
          var hint = document.getElementById('url-hint');
          if (hint) hint.textContent = p.urlTemplate || '';
          // 服务名说明只对 Oracle 有意义，其余类型隐藏
          var oracleHelp = document.getElementById('oracle-name-help');
          if (oracleHelp) oracleHelp.hidden = select.value !== 'ORACLE';
          // P0-2: 挖掘账号同理——hidden 不够，控件必须一起禁用，否则残留值随他类型提交。
          // 用途与类型共同决定显隐:只有「源端 + Oracle」才显示,目标库不挖日志。
          syncMinerSection(select.closest('form'));
          var driverHint = document.getElementById('driver-hint');
          if (driverHint) driverHint.textContent = p.driverClass || '';
          // 占位符用预设的真实驱动类,而不是不存在的示例类;CUSTOM 没有预设,保留示例。
          var driverInput = document.getElementById('customDriver');
          if (driverInput) {
            driverInput.placeholder = p.driverClass || 'com.example.jdbc.Driver';
          }
          // 推荐 jar 随类型切换:占位符给出厂商实际包名(带 -dist 之类词缀),常驻提示行
          // 在用户已填路径时仍能看到应该用哪个包。内置驱动的预设两者都回退/隐藏。
          var jarInput = document.getElementById('customJarPath');
          if (jarInput) {
            jarInput.placeholder = p.jarHint ? '/opt/drivers/' + p.jarHint
                : '/opt/drivers/driver.jar';
          }
          var jarHintRow = document.getElementById('jar-hint-row');
          if (jarHintRow) jarHintRow.hidden = !p.jarHint;
          var jarHint = document.getElementById('jar-hint');
          if (jarHint) jarHint.textContent = p.jarHint || '';
        })
        .catch(function () { /* 预填失败只是少了便利，表单仍可手填 */ });
    }
    select.addEventListener('change', apply);

    var port = document.getElementById('port');
    if (port) {
      port.addEventListener('input', function () { port.dataset.autofilled = 'false'; });
    }
  }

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
  function bindCursorPicker(btn) {
    btn.addEventListener('click', function () {
      var modal = document.getElementById('cursor-picker-modal');
      var options = document.getElementById('cursor-picker-options');
      var subject = document.getElementById('cursor-picker-subject');
      var save = modal && modal.querySelector('[data-role="cursor-picker-save"]');
      if (!modal || !options || !subject || !save || !btn.dataset.action) { return; }
      var table = btn.dataset.table || '';
      var current = btn.dataset.current || '';
      modal.dataset.table = table;
      subject.textContent = table;
      options.innerHTML = '';
      options.appendChild(textBlock(t('cursor.picker.loading'), 'small muted'));
      save.disabled = true;
      setModalOpen('cursor-picker-modal', true);

      function addOption(value, label, checked) {
        var row = document.createElement('label');
        row.className = 'cursor-option' + (checked ? ' is-current' : '');
        var radio = document.createElement('input');
        radio.type = 'radio';
        radio.name = 'cursorColumn';
        radio.value = value;
        radio.checked = checked;
        var text = document.createElement('span');
        text.className = value ? 'mono' : '';
        text.textContent = label;
        row.appendChild(radio);
        row.appendChild(text);
        options.appendChild(row);
      }

      getJson(btn.dataset.action + '?table=' + encodeURIComponent(table))
        .then(function (data) {
          // The modal was reopened on another table while this request was in flight.
          if (modal.dataset.table !== table) { return; }
          options.innerHTML = '';
          var columns = data && data.success && Array.isArray(data.columns)
            ? data.columns : [];
          addOption('', t('cursor.picker.auto'), !current);
          var present = false;
          columns.forEach(function (col) {
            if (col === current) { present = true; }
            addOption(col, col, col === current);
          });
          if (current && !present) {
            addOption(current, current + ' · ' + t('cursor.picker.current'), true);
          }
          if (!columns.length && !current) {
            options.appendChild(textBlock(t('cursor.picker.empty'), 'small muted'));
          }
          if (data && !data.success) {
            options.appendChild(textBlock(t('cursor.picker.failed'), 'alert alert-danger'));
          }
          save.disabled = false;
        })
        .catch(function () {
          if (modal.dataset.table !== table) { return; }
          options.innerHTML = '';
          addOption('', t('cursor.picker.auto'), !current);
          if (current) {
            addOption(current, current + ' · ' + t('cursor.picker.current'), true);
          }
          options.appendChild(textBlock(t('cursor.picker.failed'), 'alert alert-danger'));
          save.disabled = false;
        });
    });
  }

  function bindCursorPickerSave() {
    var save = document.querySelector('[data-role="cursor-picker-save"]');
    var modal = document.getElementById('cursor-picker-modal');
    var form = document.getElementById('cursor-save-form');
    if (!save || !modal || !form || save.dataset.bound) { return; }
    save.dataset.bound = '1';
    save.addEventListener('click', function () {
      var selected = modal.querySelector('input[name=cursorColumn]:checked');
      if (!selected) { return; }
      document.getElementById('cursor-save-table').value = modal.dataset.table || '';
      document.getElementById('cursor-save-column').value = selected.value;
      form.submit();
    });
  }

  /** Known CDC error signatures get a Chinese/English explanation; raw text stays in title. */
  function bindTaskResultTranslation() {
    document.querySelectorAll('[data-role="task-result"]').forEach(function (el) {
      var raw = el.textContent || '';
      if (/SERVER_ID_CONFLICT|same server_uuid\/server_id/i.test(raw)) {
        el.title = raw;
        el.textContent = t('cdc.error.serverIdConflict');
      }
    });
  }

  /* ─── 列清洗规则表单 ──────────────────────────────────────
     两件事都为了少让人手填、少让人猜：
     1) 列候选跟着「表」走 —— 表一变就清空旧候选并重新拉取；
     2) 参数/替换为只在对应用得上的规则下出现 —— 去空白、大小写、空串转 NULL
        本来就没有参数，常驻的空输入框只会让人以为每条都要填。 */
  function bindColumnRuleForm(form) {
    var tableInput = form.querySelector('input[name=tableName]');
    var columnInput = form.querySelector('input[name=columnName]');
    var typeSelect = form.querySelector('select[name=ruleType]');
    var argInput = form.querySelector('input[name=ruleArg]');
    var replacementInput = form.querySelector('input[name=ruleReplacement]');
    var datalist = document.getElementById('column-rule-columns');
    if (!tableInput || !columnInput || !typeSelect) return;

    var cache = {};          // 表名（小写）→ 列名数组
    var loadedTable = null;  // 当前 datalist 里装的是哪张表的候选

    function currentTable() {
      return (tableInput.value || '').trim();
    }

    function fillColumns(columns) {
      loadedTable = currentTable().toLowerCase();
      if (!datalist) return;
      while (datalist.firstChild) { datalist.removeChild(datalist.firstChild); }
      columns.forEach(function (col) {
        var opt = document.createElement('option');
        opt.value = col;
        datalist.appendChild(opt);
      });
    }

    function loadColumns() {
      var table = currentTable();
      if (!table || !columnInput.dataset.action) return;
      var key = table.toLowerCase();
      if (loadedTable === key) return;
      if (cache[key]) { fillColumns(cache[key]); return; }
      getJson(columnInput.dataset.action + '?table=' + encodeURIComponent(table))
        .then(function (data) {
          if (!data || !data.success || !Array.isArray(data.columns)) return;
          cache[key] = data.columns;
          // 请求期间表又被改了：这份结果已经不是当前表的候选，丢弃。
          if (currentTable().toLowerCase() === key) fillColumns(data.columns);
        })
        .catch(function () { /* 拉取失败仍可手填 */ });
    }

    columnInput.addEventListener('focus', loadColumns);
    columnInput.addEventListener('click', loadColumns);
    tableInput.addEventListener('change', loadColumns);

    function toggleField(input, show, label) {
      if (!input) return;
      var field = input.closest('.field');
      if (field) { field.classList.toggle('is-hidden', !show); }
      if (label && field) {
        var labelEl = field.querySelector('label');
        if (labelEl) { labelEl.textContent = label; }
      }
      input.required = show;
      // 隐藏的字段不能带着上一次规则留下的值提交
      if (!show) { input.value = ''; }
    }

    function syncArgFields() {
      var opt = typeSelect.options[typeSelect.selectedIndex];
      // data-arg="optional"（SHA-256 盐值）显示输入框但不强制填写。
      var argMode = opt && opt.getAttribute('data-arg');
      var needsArg = argMode === 'true';
      var showsArg = needsArg || argMode === 'optional';
      var needsReplacement = !!opt && opt.getAttribute('data-replacement') === 'true';
      toggleField(argInput, showsArg, opt && opt.getAttribute('data-arg-label'));
      if (argInput) { argInput.required = needsArg; }
      toggleField(replacementInput, needsReplacement,
                  opt && opt.getAttribute('data-replacement-label'));
    }

    typeSelect.addEventListener('change', syncArgFields);
    syncArgFields();
  }

  /**
   * 列清洗规则表的客户端筛选：按表下拉 + 列名搜索过滤行，实时更新「共 N 条覆盖 M 表」
   * 汇总。新增入口只有底部表单一个提交按钮，表头不再放第二个同名的按钮。纯前端，不打库。
   */
  function bindColumnRuleFilter(table) {
    var card = table.closest('.column-rules-card');
    if (!card) return;
    var filter = card.querySelector('[data-role="column-rule-table-filter"]');
    var search = card.querySelector('[data-role="column-rule-search"]');
    var summary = card.querySelector('[data-role="column-rule-summary"]');
    var rows = Array.prototype.slice.call(table.querySelectorAll('tbody tr'));
    var template = summary ? (summary.getAttribute('data-template') || '') : '';

    function apply() {
      var t = filter ? filter.value : '';
      var q = search ? search.value.trim().toLowerCase() : '';
      var visible = 0;
      var tables = {};
      rows.forEach(function (row) {
        var rt = row.getAttribute('data-table') || '';
        var rc = (row.getAttribute('data-column') || '').toLowerCase();
        var show = (!t || rt === t) && (!q || rc.indexOf(q) >= 0);
        row.classList.toggle('is-hidden', !show);
        if (show) { visible++; tables[rt] = 1; }
      });
      if (summary && template) {
        summary.textContent = template
          .replace('{0}', String(visible))
          .replace('{1}', String(Object.keys(tables).length));
      }
    }

    if (filter) filter.addEventListener('change', apply);
    if (search) search.addEventListener('input', apply);
  }

  /* ─── 只读数据预览 ──────────────────────────────────────── */

  /**
   * 按进度行上的 data-side 拉取源/目标的前 100 行，填入弹窗。
   *
   * 纯 GET，不改变任何同步状态。数据库里的内容一律经 textContent 写入：
   * 单元格里出现 "<script>" 也只是文本，不会变成标记；列名同理。
   */
  /* ─── 批量游标优先级 ───────────────────────────────────── */

  /**
   * 项目级游标优先级标签输入。标签顺序就是匹配顺序；Enter/失焦生成标签，× 删除，
   * 拖动或 Alt+←/→ 调整顺序。保存只提交这组列名，不在这里读取源库。
   */
  /**
   * 目标数据库多选：第一枚标签是主目标，其余写入 fanoutTargetIds。标签和 hidden
   * input 同时提交，禁用 JS 时服务端渲染的标签也能正常工作。
   */
  // 目标选择器：整块输入区就是一个下拉。点框内任意处（或用键盘回车/下箭头）展开
  // 可选的 TARGET 连接，选中即变成标签；不再单独放「+ 添加目标」下拉控件。
  // 事件中转：选 Redis Stream 时才露出「Redis 目标」下拉。目标就是缓存投影用的那套
  // 连接配置（含加密口令），jar 直接运行也不再需要额外的服务端 URI 配置。
  function bindTargetPicker(picker) {
    var chips = picker.querySelector('[data-role="target-chips"]');
    var menu = picker.querySelector('[data-role="target-menu"]');
    var primary = picker.querySelector('[data-role="target-primary"]');
    var primaryHidden = picker.querySelector('[data-role="target-primary-hidden"]');
    var extras = picker.querySelector('[data-role="target-extras"]');
    if (!chips || !primary || !extras) return;
    var max = parseInt(picker.getAttribute('data-max'), 10) || 20;
    var locked = picker.getAttribute('data-locked') === 'true';

    function chipNodes() {
      return Array.prototype.slice.call(chips.querySelectorAll('.tag-chip'));
    }
    function selectedIds() {
      var selected = {};
      chipNodes().forEach(function (chip) {
        selected[chip.getAttribute('data-id')] = true;
      });
      return selected;
    }
    function sync() {
      var nodes = chipNodes();
      var primaryId = nodes.length ? nodes[0].getAttribute('data-id') : '';
      primary.value = primaryId;
      if (primaryHidden) primaryHidden.value = primaryId;
      extras.innerHTML = '';
      nodes.slice(1).forEach(function (chip) {
        var input = document.createElement('input');
        input.type = 'hidden';
        input.name = 'fanoutTargetIds';
        input.value = chip.getAttribute('data-id');
        extras.appendChild(input);
      });
      // The project form reveals the event-transport block once a second target exists.
      chips.dispatchEvent(new CustomEvent('jync:targets-changed', {
        bubbles: true, detail: { count: nodes.length }
      }));
    }
    function addChip(id, name, type) {
      if (!id || chipNodes().some(function (c) { return c.getAttribute('data-id') === id; })) return;
      if (chipNodes().length >= max) {
        toast(picker.getAttribute('data-label-max'), 'warn');
        closeMenu();
        return;
      }
      var chip = document.createElement('span');
      chip.className = 'tag-chip';
      chip.setAttribute('data-id', id);
      var label = document.createElement('span');
      label.textContent = name;
      chip.appendChild(label);
      if (type) {
        var typeLabel = document.createElement('span');
        typeLabel.className = 'fanout-chip-type';
        typeLabel.textContent = type;
        chip.appendChild(typeLabel);
      }
      var remove = document.createElement('button');
      remove.type = 'button';
      remove.setAttribute('data-remove', '');
      remove.textContent = '×';
      remove.setAttribute('aria-label', picker.getAttribute('data-label-remove'));
      chip.appendChild(remove);
      chips.appendChild(chip);
      sync();
    }
    // Rebuilt on every open: options the user already picked are not offered again, and a
    // removed chip becomes selectable immediately (no second source of truth to keep in sync).
    function renderMenu() {
      if (!menu) return;
      menu.innerHTML = '';
      var selected = selectedIds();
      Array.prototype.slice.call(primary.options).forEach(function (option) {
        if (!option.value || selected[option.value]) return;
        var item = document.createElement('button');
        item.type = 'button';
        item.className = 'target-menu-item';
        item.setAttribute('role', 'option');
        item.setAttribute('data-id', option.value);
        var label = document.createElement('span');
        label.textContent = option.getAttribute('data-name') || option.textContent;
        item.appendChild(label);
        var type = option.getAttribute('data-type');
        if (type) {
          var typeLabel = document.createElement('span');
          typeLabel.className = 'target-menu-type';
          typeLabel.textContent = type;
          item.appendChild(typeLabel);
        }
        item.addEventListener('click', function (event) {
          event.stopPropagation();
          addChip(option.value, option.getAttribute('data-name') || option.textContent, type || '');
          closeMenu();
          chips.focus();
        });
        menu.appendChild(item);
      });
      if (!menu.children.length) {
        var empty = document.createElement('div');
        empty.className = 'target-menu-empty';
        empty.textContent = picker.getAttribute('data-label-empty') || '';
        menu.appendChild(empty);
      }
    }
    function openMenu() {
      if (locked || !menu) return;
      renderMenu();
      menu.hidden = false;
      // The picker lives inside a card whose overflow is hidden; an absolutely positioned
      // menu was clipped at the card edge. Position it against the viewport instead and
      // flip above the box when the list would run off the bottom.
      var rect = chips.getBoundingClientRect();
      var width = Math.max(rect.width, 220);
      menu.style.width = width + 'px';
      var left = Math.max(8, Math.min(rect.left, window.innerWidth - width - 8));
      var top = rect.bottom + 4;
      var height = menu.offsetHeight;
      if (top + height > window.innerHeight - 8 && rect.top - height - 4 >= 8) {
        top = rect.top - height - 4;
      }
      menu.style.left = left + 'px';
      menu.style.top = top + 'px';
      picker.classList.add('is-open');
      chips.setAttribute('aria-expanded', 'true');
    }
    function closeMenu() {
      if (!menu || menu.hidden) return;
      menu.hidden = true;
      picker.classList.remove('is-open');
      chips.setAttribute('aria-expanded', 'false');
    }

    chips.addEventListener('click', function (event) {
      if (locked) return;
      var button = event.target.closest ? event.target.closest('button[data-remove]') : null;
      if (button) {
        var chip = button.closest('.tag-chip');
        if (chip) {
          chip.remove();
          sync();
        }
        return;
      }
      if (menu && menu.contains(event.target)) return;
      if (menu && menu.hidden) { openMenu(); } else { closeMenu(); }
    });
    chips.addEventListener('keydown', function (event) {
      if (locked) return;
      if (event.key === 'Enter' || event.key === ' ' || event.key === 'ArrowDown') {
        event.preventDefault();
        openMenu();
        var first = menu && menu.querySelector('.target-menu-item');
        if (first) first.focus();
      } else if (event.key === 'Escape') {
        closeMenu();
      }
    });
    if (menu) {
      menu.addEventListener('keydown', function (event) {
        if (event.key === 'Escape') {
          event.preventDefault();
          closeMenu();
          chips.focus();
        }
      });
    }
    document.addEventListener('click', function (event) {
      if (!picker.contains(event.target)) closeMenu();
    });
    // Fixed coordinates do not follow the page; a scroll or resize would leave the menu
    // floating over unrelated content.
    window.addEventListener('scroll', function (event) {
      // Scrolling INSIDE the menu is how a long target list is browsed; only a page
      // scroll invalidates the fixed coordinates.
      if (menu && event.target && menu.contains(event.target)) { return; }
      closeMenu();
    }, true);
    window.addEventListener('resize', closeMenu);
    // Preserve the stored primary target: the template renders chips in option order, but
    // the first chip is what sync() treats as primary.
    var initialPrimary = primary.value;
    if (initialPrimary) {
      var primaryChip = chips.querySelector('.tag-chip[data-id="'
        + initialPrimary.replace(/"/g, '\\"') + '"]');
      if (primaryChip) chips.insertBefore(primaryChip, chips.firstChild);
    }
    sync();
  }

  function bindCursorPriority(btn) {
    var modal = document.getElementById('cursor-priority-modal');
    if (!modal || !btn || !modal.dataset.action) { return; }
    var tagsBox = modal.querySelector('[data-role="cursor-priority-tags"]');
    var input = modal.querySelector('[data-role="cursor-priority-input"]');
    var saveBtn = modal.querySelector('[data-role="cursor-priority-save"]');
    if (!tagsBox || !input || !saveBtn) { return; }

    var initial = Array.prototype.slice.call(
      modal.querySelectorAll('[data-role="cursor-priority-initial"] input'))
      .map(function (item) { return item.value; });
    var saved = initial.slice();
    var draft = initial.slice();
    var dragFrom = -1;

    function commit() {
      var value = input.value.trim();
      input.value = '';
      if (!value) { return; }
      var duplicate = draft.some(function (item) {
        return item.toLowerCase() === value.toLowerCase();
      });
      if (!duplicate) {
        if (draft.length >= 20) {
          toast(t('cursor.priority.tooMany'), 'warn');
          return;
        }
        draft.push(value);
      }
      render();
    }

    function moveTag(from, to) {
      if (to < 0 || to >= draft.length || from === to) { return; }
      var moved = draft.splice(from, 1)[0];
      draft.splice(to, 0, moved);
      render();
      var chips = tagsBox.querySelectorAll('.tag-chip');
      if (chips[to]) { chips[to].focus(); }
    }

    function render() {
      Array.prototype.slice.call(tagsBox.querySelectorAll('.tag-chip'))
        .forEach(function (chip) { chip.remove(); });
      draft.forEach(function (value, index) {
        var chip = document.createElement('span');
        chip.className = 'tag-chip';
        chip.draggable = true;
        chip.tabIndex = 0;
        chip.dataset.index = String(index);
        chip.dataset.value = value;

        var label = document.createElement('span');
        label.textContent = value;
        chip.appendChild(label);

        var remove = document.createElement('button');
        remove.type = 'button';
        remove.textContent = '×';
        remove.title = t('cursor.priority.remove').replace('{0}', value);
        remove.setAttribute('aria-label', remove.title);
        var removeHandledOnPointerDown = false;
        var removeTag = function () {
          draft.splice(index, 1);
          render();
          input.focus();
        };
        // pointerdown runs before the input's blur and covers mouse and touch. Without
        // preventDefault, blur's commit() recreates every chip and detaches this button
        // before its click handler can run.
        remove.addEventListener('pointerdown', function (event) {
          event.preventDefault();
          event.stopPropagation();
          removeHandledOnPointerDown = true;
          removeTag();
        });
        remove.addEventListener('click', function (event) {
          event.stopPropagation();
          if (removeHandledOnPointerDown) {
            removeHandledOnPointerDown = false;
            return;
          }
          // Keyboard activation and touch have no mousedown; handle the click normally.
          removeTag();
        });
        chip.appendChild(remove);

        chip.addEventListener('dragstart', function (event) {
          dragFrom = index;
          chip.classList.add('dragging');
          if (event.dataTransfer) {
            event.dataTransfer.effectAllowed = 'move';
            event.dataTransfer.setData('text/plain', value);
          }
        });
        chip.addEventListener('dragend', function () {
          dragFrom = -1;
          chip.classList.remove('dragging');
        });
        chip.addEventListener('dragover', function (event) {
          event.preventDefault();
          if (event.dataTransfer) { event.dataTransfer.dropEffect = 'move'; }
        });
        chip.addEventListener('drop', function (event) {
          event.preventDefault();
          event.stopPropagation();
          if (dragFrom < 0 || dragFrom === index) { dragFrom = -1; return; }
          var target = dragFrom < index ? index - 1 : index;
          moveTag(dragFrom, target);
          dragFrom = -1;
        });
        chip.addEventListener('keydown', function (event) {
          if (!event.altKey) { return; }
          if (event.key === 'ArrowLeft') { event.preventDefault(); moveTag(index, index - 1); }
          if (event.key === 'ArrowRight') { event.preventDefault(); moveTag(index, index + 1); }
        });

        tagsBox.insertBefore(chip, input);
      });
    }

    tagsBox.addEventListener('click', function (event) {
      if (event.target === tagsBox) { input.focus(); }
    });
    btn.addEventListener('click', function () {
      draft = saved.slice();
      input.value = '';
      render();
    });
    input.addEventListener('keydown', function (event) {
      if (event.key === 'Enter') {
        event.preventDefault();
        commit();
      } else if (event.key === 'Backspace' && !input.value && draft.length) {
        draft.pop();
        render();
      }
    });
    input.addEventListener('blur', commit);
    saveBtn.addEventListener('click', function () {
      commit();
      saveBtn.disabled = true;
      var data = new FormData();
      draft.forEach(function (value) { data.append('cursorColumnPriority', value); });
      postJson(modal.dataset.action, data, false).then(function (payload) {
        if (!payload.success) {
          toast(t(payload.message || 'error.unexpected'), 'danger');
          return;
        }
        saved = draft.slice();
        setModalOpen('cursor-priority-modal', false);
        toast(t(payload.message || 'msg.cursor.priority.saved'), 'ok');
      }).catch(function () {
        toast(t('error.unexpected'), 'danger');
      }).then(function () {
        saveBtn.disabled = false;
      });
    });
    render();
  }

  /* ─── 行数核对 ──────────────────────────────────────────── */

  /**
   * 「核对行数」：逐表串行请求源/目标 COUNT(*)，结果填进弹窗。
   *
   * 串行的原因：COUNT(*) 在 InnoDB / PostgreSQL 是整表扫描，几十张表并发会把源库按住。
   * 关闭弹窗或点停止都会让队列在下一张表前退出，最多放行一个在途查询。
   */
  function bindRowCount(btn) {
    var modal = document.getElementById('row-count-modal');
    var body = document.getElementById('row-count-body');
    if (!modal || !body || !btn.dataset.action) { return; }
    var startBtn = document.getElementById('row-count-start');
    var stopBtn = document.getElementById('row-count-stop');
    var estimateBox = document.getElementById('row-count-estimate');
    var summary = document.getElementById('row-count-summary');
    var progressEl = document.getElementById('row-count-progress');
    var progressTemplate = progressEl
        ? (progressEl.getAttribute('data-template') || '') : '';
    var badge = document.getElementById('row-count-badge');
    var runId = 0;
    var batchRunning = false;
    var perRowBusy = false;
    var activeJobUrl = null;
    var activeJobRow = null;
    var filterName = modal.querySelector('[data-role="row-count-filter-name"]');
    var filterStatus = modal.querySelector('[data-role="row-count-filter-status"]');
    var filterCount = modal.querySelector('[data-role="row-count-filter-count"]');
    var filterClear = modal.querySelector('[data-role="row-count-filter-clear"]');
    var filterEmpty = modal.querySelector('[data-role="row-count-empty"]');
    var filterTemplate = filterCount
        ? (filterCount.getAttribute('data-template') || '') : '';
    var pagerBar = modal.querySelector('[data-role="row-count-pager"]');
    var pagerLabel = modal.querySelector('[data-role="row-count-page-label"]');
    var pagerButtons = modal.querySelector('[data-role="row-count-page-buttons"]');
    var pageSizeSelect = modal.querySelector('[data-role="row-count-page-size"]');
    var page = 1;
    var pageSize = 20;

    function rows() {
      return Array.prototype.slice.call(body.querySelectorAll('tr[data-object]'));
    }

    /**
     * 通过名称/状态筛选的全部行（跨分页）；「开始核对」核对的正是这一整组，而不是
     * 当前页可见的几十行。清空筛选后就是弹窗里的全部表。
     */
    function filteredRows() {
      return rows().filter(function (row) {
        return !row.classList.contains('is-hidden');
      });
    }

    /**
     * 核对结果由逐表回填，筛选要在每次结果变化后重跑。筛选决定「开始核对」的范围，
     * 汇总和卡片徽标也按这个范围统计；分页只影响显示，不影响核对范围。
     */
    function applyFilter(resetPage) {
      if (resetPage) {
        page = 1;
      }
      var q = filterName ? filterName.value.trim().toLowerCase() : '';
      var status = filterStatus ? filterStatus.value : '';
      var all = rows();
      var filtered = [];
      all.forEach(function (row) {
        var name = (row.getAttribute('data-object') || '').toLowerCase();
        var result = row.dataset.result || 'unchecked';
        var show = (!q || name.indexOf(q) >= 0) && (!status || result === status);
        row.classList.toggle('is-hidden', !show);
        if (show) {
          filtered.push(row);
        }
      });
      var pages = Math.max(1, Math.ceil(filtered.length / pageSize));
      if (page > pages) {
        page = pages;
      }
      // Paging hides matching rows outside the current slice; the filter class above is
      // kept separate so filteredRows() still sees the whole matching set.
      filtered.forEach(function (row, index) {
        var onPage = index >= (page - 1) * pageSize && index < page * pageSize;
        row.classList.toggle('is-page-hidden', !onPage);
      });
      if (filterEmpty) filterEmpty.classList.toggle('is-hidden', filtered.length > 0);
      if (filterCount) {
        filterCount.textContent = filterTemplate.replace('{0}', String(filtered.length))
            .replace('{1}', String(all.length));
      }
      if (filterClear) filterClear.classList.toggle('is-hidden', !q && !status);
      renderPager(filtered.length, pages);
    }

    function pageButton(value) {
      var b = document.createElement('button');
      b.type = 'button';
      b.className = 'pager-num' + (value === page ? ' is-current' : '');
      b.textContent = String(value);
      if (value === page) {
        b.disabled = true;
      }
      b.addEventListener('click', function () {
        if (page === value) return;
        page = value;
        applyFilter(false);
      });
      return b;
    }

    function renderPager(total, pages) {
      if (!pagerBar) return;
      // Keep the bar (and its page-size selector) visible whenever there is a table, even
      // on a single page; only the numbered buttons are pointless with one page.
      pagerBar.classList.toggle('is-hidden', total === 0);
      if (!pagerLabel || !pagerButtons) return;
      pagerButtons.textContent = '';
      if (total === 0) {
        pagerLabel.textContent = '';
        return;
      }
      var start = (page - 1) * pageSize + 1;
      var end = Math.min(total, page * pageSize);
      pagerLabel.textContent = t('rowcount.pageRange')
          .replace('{0}', String(start)).replace('{1}', String(end))
          .replace('{2}', String(total));
      function nav(prev, target) {
        var b = document.createElement('button');
        b.type = 'button';
        b.className = 'btn btn-ghost btn-xs pager-arrow';
        b.disabled = prev ? page <= 1 : page >= pages;
        b.title = t(prev ? 'log.previous' : 'log.next');
        b.innerHTML = '<svg class="ico" aria-hidden="true"><use href="#chevron-'
            + (prev ? 'left' : 'right') + '"/></svg>';
        b.addEventListener('click', function () {
          if (b.disabled) return;
          page = target;
          applyFilter(false);
        });
        pagerButtons.appendChild(b);
      }
      if (pages <= 1) {
        return;
      }
      nav(true, page - 1);
      var windowStart = Math.max(1, page - 3);
      var windowEnd = Math.min(pages, windowStart + 6);
      windowStart = Math.max(1, windowEnd - 6);
      if (windowStart > 1) {
        pagerButtons.appendChild(pageButton(1));
        if (windowStart > 2) {
          var gap = document.createElement('span');
          gap.className = 'pager-gap';
          gap.textContent = '\u2026';
          pagerButtons.appendChild(gap);
        }
      }
      for (var p = windowStart; p <= windowEnd; p++) {
        pagerButtons.appendChild(pageButton(p));
      }
      if (windowEnd < pages) {
        if (windowEnd < pages - 1) {
          var gap2 = document.createElement('span');
          gap2.className = 'pager-gap';
          gap2.textContent = '\u2026';
          pagerButtons.appendChild(gap2);
        }
        pagerButtons.appendChild(pageButton(pages));
      }
      nav(false, page + 1);
    }

    if (pageSizeSelect) {
      pageSizeSelect.addEventListener('change', function () {
        var size = parseInt(pageSizeSelect.value, 10);
        // Paging is display-only: changing the page size never resets a result row and
        // never restarts a batch that is already running.
        pageSize = size === 50 || size === 100 ? size : 20;
        applyFilter(true);
      });
    }
    if (filterName) filterName.addEventListener('input', function () { applyFilter(true); });
    if (filterStatus) filterStatus.addEventListener('change', function () { applyFilter(true); });
    if (filterClear) {
      filterClear.addEventListener('click', function () {
        if (filterName) filterName.value = '';
        if (filterStatus) filterStatus.value = '';
        applyFilter(true);
        if (filterName) filterName.focus();
      });
    }
    applyFilter(true);

    function oneButtons() {
      return body.querySelectorAll('[data-role="row-count-one"]');
    }

    function setRunning(running) {
      batchRunning = running;
      if (startBtn) {
        startBtn.disabled = running;
        startBtn.classList.toggle('is-hidden', running);
      }
      if (stopBtn) { stopBtn.classList.toggle('is-hidden', !running); }
      oneButtons().forEach(function (one) { one.disabled = running; });
    }

    function estimateMode() {
      return !!(estimateBox && estimateBox.checked);
    }

    function setStatus(row, key, cls) {
      var cell = row.querySelector('[data-role="status"]');
      if (!cell) { return; }
      cell.textContent = '';
      var span = document.createElement('span');
      span.className = ('badge ' + cls).trim();
      span.textContent = t(key);
      cell.appendChild(span);
    }

    function setCount(row, role, value, approximate) {
      var cell = row.querySelector('[data-role="' + role + '"]');
      if (!cell) { return; }
      cell.textContent = value == null ? '—'
          : (approximate ? '≈ ' : '') + Number(value).toLocaleString();
    }

    function fail(row, message) {
      row.dataset.result = 'failed';
      setStatus(row, 'rowcount.error', 'badge-danger');
      setCount(row, 'source-count', null);
      setCount(row, 'target-count', null);
      setCount(row, 'diff', null);
      var status = row.querySelector('[data-role="status"]');
      if (status && message) { status.title = t(message); }
      applyFilter();
    }

    function apply(row, result) {
      var source = result.source || {};
      var target = result.target || {};
      var approximate = !!(source.approximate || target.approximate);
      setCount(row, 'source-count', source.status === 'OK' ? source.count : null,
          source.approximate);
      setCount(row, 'target-count', target.status === 'OK' ? target.count : null,
          target.approximate);

      if (source.status === 'OK' && target.status === 'OK') {
        var diff = source.count - target.count;
        var diffCell = row.querySelector('[data-role="diff"]');
        if (diffCell) {
          diffCell.textContent = diff === 0 ? '0'
              : (approximate ? '≈ ' : '')
                  + (diff > 0 ? '+' : '') + Number(diff).toLocaleString();
        }
        if (approximate) {
          // Statistics are a scale check, not a consistency verdict: a difference
          // between two estimates must never be presented as proof of missing rows.
          row.dataset.result = 'estimated';
          setStatus(row, 'rowcount.estimated', 'badge-info');
        } else if (diff === 0) {
          row.dataset.result = 'ok';
          setStatus(row, 'rowcount.consistent', 'badge-ok');
        } else {
          row.dataset.result = 'mismatch';
          setStatus(row, 'rowcount.mismatch', 'badge-warn');
        }
        applyFilter();
        return;
      }

      row.dataset.result = 'failed';
      setCount(row, 'diff', null);
      if (target.status === 'MISSING_TABLE') {
        setStatus(row, 'rowcount.missingTarget', 'badge-warn');
      } else if (source.status === 'MISSING_TABLE') {
        setStatus(row, 'rowcount.missingSource', 'badge-warn');
      } else if (source.status === 'TIMEOUT' || target.status === 'TIMEOUT') {
        setStatus(row, 'rowcount.timeout', 'badge-warn');
      } else {
        setStatus(row, 'rowcount.error', 'badge-danger');
      }
      applyFilter();
    }

    function checkOne(row) {
      row.dataset.result = 'checking';
      setStatus(row, 'rowcount.checking', 'badge-info');
      applyFilter();
      var table = row.dataset.object || '';
      if (estimateMode()) {
        var url = btn.dataset.action + '?table=' + encodeURIComponent(table)
            + '&mode=estimate';
        return getJson(url).then(function (payload) {
          if (!payload.success) {
            fail(row, payload.message || '');
            return;
          }
          apply(row, payload.rowCount || {});
        }).catch(function () {
          fail(row, 'error.unexpected');
        });
      }

      // Exact COUNT(*) runs out of band: a very large table can take minutes, so the browser
      // must not hold the request open. The job is polled until it finishes or fails.
      var jobBase = btn.dataset.action.replace(/\/row-count$/, '/row-count-job');
      return postJson(jobBase + '?table=' + encodeURIComponent(table)).then(function (payload) {
        if (!payload.success || !payload.jobId) {
          fail(row, payload.message || 'error.unexpected');
          return;
        }
        var jobUrl = jobBase + '/' + payload.jobId;
        activeJobUrl = jobUrl;
        activeJobRow = row;
        return pollJob(row, jobUrl).then(function () {
          if (activeJobUrl === jobUrl) {
            activeJobUrl = null;
            activeJobRow = null;
          }
        });
      }).catch(function () {
        fail(row, 'error.unexpected');
      });
    }

    function pollJob(row, url) {
      return getJson(url).then(function (payload) {
        if (!payload.success) {
          fail(row, payload.message || 'rowcount.error');
          return;
        }
        var job = payload.job || {};
        if (job.status === 'DONE') {
          apply(row, job.rowCount || {});
          return;
        }
        if (job.status === 'ERROR') {
          fail(row, job.error || 'rowcount.error');
          return;
        }
        if (job.status === 'CANCELLED') {
          row.dataset.result = 'cancelled';
          setCount(row, 'source-count', null);
          setCount(row, 'target-count', null);
          setCount(row, 'diff', null);
          setStatus(row, 'rowcount.cancelled', 'badge-mute');
          applyFilter();
          return;
        }
        return new Promise(function (resolve) {
          setTimeout(resolve, 1500);
        }).then(function () {
          return pollJob(row, url);
        });
      }).catch(function () {
        fail(row, 'error.unexpected');
      });
    }

    /**
     * 汇总只覆盖本次「开始核对」的范围（筛选后可能只是部分表）；{0} 是本次核对的表数，
     * 不是项目全部表数，避免 3 张一致被读成整个项目全部一致。
     */
    function summarize(scope) {
      var all = scope || rows();
      var consistent = 0;
      var mismatch = 0;
      var failed = 0;
      var estimated = 0;
      var cancelled = 0;
      all.forEach(function (row) {
        if (row.dataset.result === 'ok') { consistent++; }
        else if (row.dataset.result === 'mismatch') { mismatch++; }
        else if (row.dataset.result === 'estimated') { estimated++; }
        else if (row.dataset.result === 'failed') { failed++; }
        else if (row.dataset.result === 'cancelled') { cancelled++; }
      });
      if (summary) {
        var text = (modal.dataset.summary || '')
            .replace('{0}', all.length)
            .replace('{1}', consistent)
            .replace('{2}', mismatch)
            .replace('{3}', failed);
        if (estimated > 0) {
          text += (modal.dataset.summaryEstimated || '').replace('{0}', estimated);
        }
        if (cancelled > 0) {
          text += (modal.dataset.summaryCancelled || '').replace('{0}', cancelled);
        }
        summary.textContent = text;
      }
      if (!badge) { return; }
      if (mismatch > 0) {
        badge.textContent = (modal.dataset.badgeMismatch || '').replace('{0}', mismatch);
        badge.className = 'badge badge-warn';
      } else if (failed > 0) {
        badge.textContent = (modal.dataset.badgeFailed || '').replace('{0}', failed);
        badge.className = 'badge badge-danger';
      } else if (cancelled > 0) {
        badge.textContent = (modal.dataset.badgeCancelled || '').replace('{0}', cancelled);
        badge.className = 'badge badge-mute';
      } else if (consistent > 0) {
        badge.textContent = t('rowcount.badgeClean').replace('{0}', consistent);
        badge.className = 'badge badge-ok';
      } else if (estimated > 0) {
        badge.textContent = (modal.dataset.badgeEstimated || '').replace('{0}', estimated);
        badge.className = 'badge badge-info';
      } else {
        badge.className = 'badge is-hidden';
      }
    }

    function stop() {
      // Background exact COUNT cannot be stopped by the browser request: cancel the job,
      // then mark the row. Do this even for a single-row recheck (no stop button visible).
      if (activeJobUrl) {
        postJson(activeJobUrl + '/cancel').catch(function () { /* next poll sees it */ });
        if (activeJobRow) {
          activeJobRow.dataset.result = 'cancelled';
          setCount(activeJobRow, 'source-count', null);
          setCount(activeJobRow, 'target-count', null);
          setCount(activeJobRow, 'diff', null);
          setStatus(activeJobRow, 'rowcount.cancelled', 'badge-mute');
          applyFilter();
        }
        activeJobUrl = null;
        activeJobRow = null;
      }
      // 没在跑时关弹窗不该把摘要改成「已停止」。
      if (stopBtn && stopBtn.classList.contains('is-hidden')) { return; }
      runId++;
      setRunning(false);
      hideProgress();
      if (summary) { summary.textContent = modal.dataset.stopped || ''; }
    }

    /** 逐表进度：已完成 / 总数 / 剩余；完成或停止后隐藏，最终结果由摘要承担。 */
    function updateProgress(done, total) {
      if (!progressEl) return;
      if (!total) {
        progressEl.hidden = true;
        return;
      }
      progressEl.hidden = false;
      progressEl.textContent = progressTemplate.replace('{0}', String(done))
          .replace('{1}', String(total))
          .replace('{2}', String(Math.max(0, total - done)));
    }

    function hideProgress() {
      if (progressEl) {
        progressEl.hidden = true;
      }
    }

    function runQueue(list, index, id) {
      if (id !== runId) { return; }
      // 关掉弹窗等同停止：不再发起下一张表，最多放行当前这一个查询。
      if (modal.getAttribute('aria-hidden') === 'true') {
        stop();
        return;
      }
      if (index >= list.length) {
        setRunning(false);
        hideProgress();
        summarize(list);
        return;
      }
      checkOne(list[index]).then(function () {
        // A stop/cancel between the request and its completion must not resurrect the bar.
        if (id !== runId) { return; }
        updateProgress(index + 1, list.length);
        runQueue(list, index + 1, id);
      });
    }

    function reset(row) {
      delete row.dataset.result;
      setStatus(row, 'rowcount.notChecked', '');
      setCount(row, 'source-count', null);
      setCount(row, 'target-count', null);
      setCount(row, 'diff', null);
      var status = row.querySelector('[data-role="status"]');
      if (status) { status.removeAttribute('title'); }
    }

    btn.addEventListener('click', function () {
      setModalOpen('row-count-modal', true);
    });

    modal.querySelectorAll('[data-close-modal="row-count-modal"]').forEach(function (el) {
      el.addEventListener('click', stop);
    });

    if (startBtn) {
      startBtn.addEventListener('click', function () {
        // Everything matching the filter, across pages: paging is only a display concern.
        var all = filteredRows();
        if (!all.length) { return; }
        var template;
        if (estimateMode()) {
          template = btn.dataset.running === 'true'
              ? (modal.dataset.confirmRunningEstimate || '')
              : (modal.dataset.confirmEstimate || '');
        } else {
          template = btn.dataset.running === 'true'
              ? (modal.dataset.confirmRunning || '') : (modal.dataset.confirm || '');
        }
        JyncDialog.confirm(template.replace('{0}', all.length), function () {
          all.forEach(reset);
          applyFilter();
          if (badge) { badge.className = 'badge is-hidden'; }
          if (summary) { summary.textContent = t('rowcount.notChecked'); }
          setRunning(true);
          runId++;
          updateProgress(0, all.length);
          runQueue(all, 0, runId);
        });
      });
    }

    if (stopBtn) {
      stopBtn.addEventListener('click', stop);
    }

    oneButtons().forEach(function (one) {
      one.addEventListener('click', function () {
        // 单表重查也必须排队：否则连点两行就是两个整表扫描并发。
        if (perRowBusy || batchRunning) { return; }
        var row = one.closest('tr[data-object]');
        if (!row) { return; }
        perRowBusy = true;
        if (startBtn) { startBtn.disabled = true; }
        oneButtons().forEach(function (b) { b.disabled = true; });
        checkOne(row).then(function () {
          perRowBusy = false;
          if (startBtn) { startBtn.disabled = false; }
          oneButtons().forEach(function (b) { b.disabled = false; });
        });
      });
    });
  }

  /**
   * 同步前检查：模态框里的「运行检查」调用只读预检接口，按严重级别分组渲染。
   * 结果里的 detail 来自库表名/错误文本，一律用 textContent 写入，不拼 HTML。
   */
  function bindPrecheck(btn) {
    var modal = document.getElementById('precheck-modal');
    if (!modal) { return; }
    var runBtn = document.getElementById('precheck-run');
    var summary = document.getElementById('precheck-summary');
    var empty = document.getElementById('precheck-empty');
    var groups = modal.querySelectorAll('[data-precheck-group]');

    function clear() {
      groups.forEach(function (group) {
        group.classList.add('is-hidden');
        var rows = group.querySelector('[data-role="precheck-rows"]');
        if (rows) { rows.textContent = ''; }
      });
    }

    function statusText(report) {
      var counts = { ERROR: 0, WARN: 0, INFO: 0, OK: 0, SKIP: 0 };
      (report.checks || []).forEach(function (check) {
        counts[check.severity] = (counts[check.severity] || 0) + 1;
      });
      var verdict = t(report.passed ? 'precheck.passed' : 'precheck.failed');
      var countsText = t('precheck.summary')
          .replace('{0}', counts.ERROR)
          .replace('{1}', counts.WARN)
          .replace('{2}', counts.OK)
          .replace('{3}', counts.SKIP);
      if (counts.INFO > 0) {
        countsText += ' · ' + t('precheck.summaryInfo').replace('{0}', counts.INFO);
      }
      return verdict + ' · ' + countsText;
    }

    function render(report) {
      clear();
      var checks = report.checks || [];
      if (!checks.length) {
        if (empty) { empty.classList.remove('is-hidden'); }
      } else if (empty) {
        empty.classList.add('is-hidden');
      }
      checks.forEach(function (check) {
        var group = modal.querySelector(
            '[data-precheck-group="' + check.severity + '"]');
        if (!group) { return; }
        var tbody = group.querySelector('[data-role="precheck-rows"]');
        if (!tbody) { return; }
        var row = document.createElement('tr');

        var objectCell = document.createElement('td');
        objectCell.className = 'mono';
        objectCell.textContent = check.objectName
            ? (check.objectType ? check.objectType + ' · ' + check.objectName
                : check.objectName)
            : (check.objectType || '');
        var messageCell = document.createElement('td');
        messageCell.textContent = t(check.messageKey);
        var detailCell = document.createElement('td');
        detailCell.className = 'small muted';
        detailCell.textContent = check.detail || '';

        row.appendChild(objectCell);
        row.appendChild(messageCell);
        row.appendChild(detailCell);
        tbody.appendChild(row);
        group.classList.remove('is-hidden');
      });
      if (summary) {
        summary.className = report.passed ? 'badge badge-ok' : 'badge badge-danger';
        summary.textContent = statusText(report);
      }
    }

    function setBusy(busy) {
      if (!runBtn) { return; }
      runBtn.disabled = busy;
      runBtn.textContent = t(busy ? 'precheck.running' : 'precheck.run');
    }

    function run() {
      if (!btn.dataset.action) { return; }
      setBusy(true);
      if (summary) {
        summary.className = 'small muted';
        summary.textContent = t('precheck.running');
      }
      getJson(btn.dataset.action).then(function (payload) {
        if (!payload.success) {
          throw new Error(payload.message || 'error.unexpected');
        }
        render(payload.precheck || {});
      }).catch(function () {
        clear();
        if (empty) { empty.classList.add('is-hidden'); }
        if (summary) {
          summary.className = 'badge badge-danger';
          summary.textContent = t('precheck.error');
        }
      }).then(function () {
        setBusy(false);
      });
    }

    btn.addEventListener('click', function () {
      setModalOpen('precheck-modal', true);
    });
    if (runBtn) { runBtn.addEventListener('click', run); }
  }

  /** Current preview target: one row button opens the modal; tabs reload only its body. */
  var previewState = null;
  /** Latest preview request; a slower earlier response must not overwrite a newer tab. */
  var previewRequest = 0;

  function bindTablePreview(btn) {
    btn.addEventListener('click', function () {
      var action = btn.dataset.action;
      if (!action) { return; }
      previewState = {
        action: action,
        checkAction: btn.dataset.checkAction || '',
        table: btn.dataset.table || ''
      };
      previewRequest++;
      setModalOpen('preview-modal', true);
      loadPreview('source');
    });
  }

  function bindPreviewSide(btn) {
    btn.addEventListener('click', function () {
      if (!previewState) { return; }
      loadPreview(btn.dataset.side === 'target' ? 'target' : 'source');
    });
  }

  function bindPreviewCheckTab(btn) {
    btn.addEventListener('click', function () {
      if (!previewState) { return; }
      loadPreviewCheck();
    });
    var rows = document.getElementById('preview-check-rows');
    if (rows) {
      rows.addEventListener('change', function () {
        if (btn.classList.contains('is-active')) { loadPreviewCheck(); }
      });
    }
  }

  function setPreviewTabActive(role, value) {
    document.querySelectorAll('[data-role="preview-side"], [data-role="preview-check-tab"]')
        .forEach(function (button) {
          var active = role === 'check'
              ? button.getAttribute('data-role') === 'preview-check-tab'
              : button.getAttribute('data-role') === 'preview-side'
                  && button.dataset.side === value;
          button.classList.toggle('is-active', active);
        });
    var rowsWrap = document.getElementById('preview-check-rows-wrap');
    if (rowsWrap) {
      rowsWrap.classList.toggle('is-hidden', role !== 'check');
    }
  }

  function loadPreview(side) {
    if (!previewState) { return; }
    var body = document.getElementById('preview-body');
    if (!body) { return; }
    var request = ++previewRequest;
    var url = previewState.action + '?table=' + encodeURIComponent(previewState.table)
            + '&side=' + encodeURIComponent(side);
    var title = document.getElementById('preview-title');
    var meta = document.getElementById('preview-meta');
    if (title) {
      title.textContent = t('preview.title') + ' · ' + previewState.table;
    }
    if (meta) { meta.textContent = ''; }
    body.innerHTML = '';
    body.appendChild(textBlock(t('preview.loading')));
    setPreviewTabActive('side', side);

    getJson(url).then(function (payload) {
      if (request !== previewRequest) { return; }
      if (!payload.success) {
        body.innerHTML = '';
        body.appendChild(textBlock(t(payload.message || 'error.unexpected'),
            'alert alert-danger'));
        return;
      }
      renderPreview(payload.preview);
    }).catch(function () {
      if (request !== previewRequest) { return; }
      // getJson() only normalizes 401 and non-JSON responses; a fetch rejection (the
      // server went away mid-request) still lands here. Without this the modal stays on
      // "Loading..." forever.
      body.innerHTML = '';
      body.appendChild(textBlock(t('error.unexpected'), 'alert alert-danger'));
    });
  }

  function loadPreviewCheck() {
    if (!previewState || !previewState.checkAction) { return; }
    var body = document.getElementById('preview-body');
    if (!body) { return; }
    var title = document.getElementById('preview-title');
    var meta = document.getElementById('preview-meta');
    if (title) {
      title.textContent = t('previewCheck.title') + ' · ' + previewState.table;
    }
    if (meta) { meta.textContent = ''; }
    body.innerHTML = '';
    body.appendChild(textBlock(t('previewCheck.running')));
    setPreviewTabActive('check');

    var request = ++previewRequest;
    var rowsSelect = document.getElementById('preview-check-rows');
    var rows = rowsSelect ? rowsSelect.value : '50';
    postJson(previewState.checkAction + '?table=' + encodeURIComponent(previewState.table)
        + '&rows=' + encodeURIComponent(rows), null, false).then(function (payload) {
      if (request !== previewRequest) { return; }
      if (!payload.success) {
        body.innerHTML = '';
        body.appendChild(textBlock(t(payload.message || 'error.unexpected'),
            'alert alert-danger'));
        return;
      }
      renderPreviewCheck(payload.previewCheck || null);
    }).catch(function () {
      if (request !== previewRequest) { return; }
      body.innerHTML = '';
      body.appendChild(textBlock(t('error.unexpected'), 'alert alert-danger'));
    });
  }

  function renderPreviewCheck(check) {
    var body = document.getElementById('preview-body');
    var meta = document.getElementById('preview-meta');
    if (!body) { return; }
    body.innerHTML = '';
    if (!check) {
      body.appendChild(textBlock(t('error.unexpected'), 'alert alert-danger'));
      return;
    }
    if (meta) { meta.textContent = t('previewCheck.hint'); }

    var wrap = document.createElement('div');
    var table = document.createElement('table');
    table.className = 'tbl dense';
    var tbody = document.createElement('tbody');

    function addRow(label, value) {
      var tr = document.createElement('tr');
      var th = document.createElement('th');
      th.textContent = t(label);
      var td = document.createElement('td');
      td.textContent = value == null ? '—' : String(value);
      tr.appendChild(th);
      tr.appendChild(td);
      tbody.appendChild(tr);
    }

    var resultRow = document.createElement('tr');
    var resultTh = document.createElement('th');
    resultTh.textContent = t('previewCheck.title');
    var resultTd = document.createElement('td');
    var badge = document.createElement('span');
    badge.className = 'badge '
        + (check.status === 'OK' ? 'badge-ok'
            : check.status === 'MISMATCH' ? 'badge-warn'
            : check.status === 'SKIPPED' ? 'badge-mute' : 'badge-danger');
    badge.textContent = t('previewCheck.status.' + (check.status || 'ERROR'));
    resultTd.appendChild(badge);
    resultRow.appendChild(resultTh);
    resultRow.appendChild(resultTd);
    tbody.appendChild(resultRow);

    if (check.status !== 'ERROR') {
      addRow('previewCheck.columns', (check.sourceColumns || 0) + ' / '
          + (check.targetColumns || 0));
      addRow('previewCheck.result', t('previewCheck.summary')
          .replace('{0}', check.sampledRows || 0)
          .replace('{1}', check.matchedRows || 0)
          .replace('{2}', check.mismatchedRows || 0)
          .replace('{3}', check.missingRows || 0));
      if (check.mismatchColumns && check.mismatchColumns.length) {
        addRow('previewCheck.mismatchColumns', check.mismatchColumns.join(', '));
      }
    }
    if (check.detail) {
      var detailKey = 'previewCheck.detail.' + check.detail;
      var detail = t(detailKey);
      if (detail === detailKey) {
        detail = t(check.detail);
      }
      addRow('previewCheck.detail', detail === check.detail ? check.detail : detail);
    }
    table.appendChild(tbody);
    wrap.appendChild(table);
    body.appendChild(wrap);
  }

  function renderPreview(preview) {
    var body = document.getElementById('preview-body');
    var meta = document.getElementById('preview-meta');
    if (!body) { return; }
    body.innerHTML = '';
    if (!preview) {
      body.appendChild(textBlock(t('error.unexpected'), 'alert alert-danger'));
      return;
    }
    if (meta) {
      var sideKey = preview.side === 'target' ? 'preview.metaTarget' : 'preview.metaSource';
      var prefix = t(sideKey).replace('{0}', preview.connection || '');
      meta.textContent = prefix + ' · '
          + (preview.schema ? preview.schema + '.' : '') + preview.table
          + ' · ' + preview.elapsedMs + ' ms';
    }

    if (!preview.rows || !preview.rows.length) {
      body.appendChild(textBlock(t('preview.empty')));
      return;
    }

    var wrap = document.createElement('div');
    wrap.className = 'tbl-wrap';
    var table = document.createElement('table');
    table.className = 'tbl dense mono small';
    var thead = document.createElement('thead');
    var headRow = document.createElement('tr');
    (preview.columns || []).forEach(function (col) {
      var th = document.createElement('th');
      th.textContent = col;
      headRow.appendChild(th);
    });
    thead.appendChild(headRow);
    table.appendChild(thead);

    var tbody = document.createElement('tbody');
    preview.rows.forEach(function (row) {
      var tr = document.createElement('tr');
      (preview.columns || []).forEach(function (_, i) {
        var cell = row[i];
        var td = document.createElement('td');
        var span = document.createElement('span');
        if (cell === null || cell === undefined) {
          // SQL NULL 是数据语义，不随界面语言翻译
          span.className = 'preview-null';
          span.textContent = 'NULL';
        } else {
          // Long text (addresses, JSON) must not turn one row into a tall multi-line block.
          // Keep every row on one line; the full value stays available as a hover title.
          span.className = 'preview-cell';
          span.textContent = cell;
          span.title = String(cell);
        }
        td.appendChild(span);
        tr.appendChild(td);
      });
      tbody.appendChild(tr);
    });
    table.appendChild(tbody);
    wrap.appendChild(table);
    body.appendChild(wrap);

    if (preview.truncated) {
      var template = body.dataset.template || '';
      if (template) {
        body.appendChild(textBlock(
            template.replace('{0}', preview.rows.length), 'help preview-note'));
      }
    }
  }

  /** Copies one preview cell; fallback keeps the feature usable on plain-HTTP intranets. */
  function copyPreviewCell(text) {
    function copied() { toast(t('msg.preview.copied'), 'ok'); }
    function fallback() {
      var area = document.createElement('textarea');
      area.value = text;
      area.style.position = 'fixed';
      area.style.opacity = '0';
      document.body.appendChild(area);
      area.select();
      try { document.execCommand('copy'); copied(); } catch (e) { /* select manually */ }
      document.body.removeChild(area);
    }
    if (navigator.clipboard && navigator.clipboard.writeText) {
      navigator.clipboard.writeText(text).then(copied).catch(fallback);
    } else {
      fallback();
    }
  }

  function bindPreviewCellCopy() {
    var body = document.getElementById('preview-body');
    if (!body) { return; }
    body.addEventListener('click', function (e) {
      var cell = e.target && e.target.closest ? e.target.closest('.preview-cell') : null;
      if (!cell || !cell.title) { return; }
      copyPreviewCell(cell.title);
    });
  }

  function textBlock(text, cls) {
    var div = document.createElement('div');
    div.className = cls || 'help';
    div.textContent = text;
    return div;
  }

  /**
   * 「补记外部基线范围」按钮位于会每 5 秒重绘的 CDC 卡片里，所以用文档级事件委托，
   * 卡片刷新后仍然有效。动作只写元数据，不移动位点。
   */
  function bindExternalScopeBackfill() {
    document.addEventListener('click', function (e) {
      var target = e.target && e.target.closest
          ? e.target.closest('[data-role="external-scope-backfill"]') : null;
      if (!target || target.disabled) { return; }
      e.preventDefault();
      JyncDialog.confirm(target.dataset.confirm, function () {
        target.disabled = true;
        postJson(target.dataset.action, null, false).then(function (payload) {
          if (!payload.success) {
            toast(t(payload.message || 'error.unexpected'), 'danger');
            target.disabled = false;
            return;
          }
          toast(t(payload.message || 'msg.cdc.external.backfill.done'), 'ok');
          setTimeout(function () { window.location.reload(); }, 850);
        }).catch(function () {
          toast(t('error.unexpected'), 'danger');
          target.disabled = false;
        });
      });
    });
  }

  /**
   * 项目级批量校验：逐表调用预览的前 50 行/列数检查。串行执行，避免一次打开几十个
   * 源/目标连接；关闭弹窗或点「停止」后，当前请求结束即不再继续下一张表。
   */
  function bindBatchCheck() {
    var modal = document.getElementById('batch-check-modal');
    if (!modal) { return; }
    var body = document.getElementById('batch-check-body');
    var summary = document.getElementById('batch-check-summary');
    var start = document.getElementById('batch-check-start');
    var stop = document.getElementById('batch-check-stop');
    var rows = body ? Array.prototype.slice.call(
        body.querySelectorAll('[data-role="batch-check-row"]')) : [];
    if (!body || !summary || !start || !stop || !rows.length) { return; }

    var filterName = modal.querySelector('[data-role="batch-check-filter-name"]');
    var filterStatus = modal.querySelector('[data-role="batch-check-filter-status"]');
    var filterCount = modal.querySelector('[data-role="batch-check-filter-count"]');
    var filterClear = modal.querySelector('[data-role="batch-check-filter-clear"]');
    var filterEmpty = modal.querySelector('[data-role="batch-check-empty"]');
    var filterTemplate = filterCount
        ? (filterCount.getAttribute('data-template') || '') : '';
    var running = false;
    var stopRequested = false;
    var index = 0;
    var runRows = rows;
    var counts = { OK: 0, MISMATCH: 0, SKIPPED: 0, ERROR: 0 };

    /** 当前筛选下可见的行；「开始校验」只校验这些表，清空筛选后即全部表。 */
    function visibleRows() {
      return rows.filter(function (row) {
        return !row.classList.contains('is-hidden');
      });
    }

    /**
     * 校验结果逐表回填，筛选在每次结果变化后重跑；本次校验的汇总只按 runRows 统计，
     * 不把未参与本次校验的表混进来。
     */
    function applyFilter() {
      var q = filterName ? filterName.value.trim().toLowerCase() : '';
      var status = filterStatus ? filterStatus.value : '';
      var visible = 0;
      rows.forEach(function (row) {
        var name = (row.getAttribute('data-table') || '').toLowerCase();
        var result = row.dataset.result || 'pending';
        var show = (!q || name.indexOf(q) >= 0) && (!status || result === status);
        row.classList.toggle('is-hidden', !show);
        if (show) visible++;
      });
      if (filterEmpty) filterEmpty.classList.toggle('is-hidden', visible > 0);
      if (filterCount) {
        filterCount.textContent = filterTemplate.replace('{0}', String(visible))
            .replace('{1}', String(rows.length));
      }
      if (filterClear) filterClear.classList.toggle('is-hidden', !q && !status);
    }

    if (filterName) filterName.addEventListener('input', applyFilter);
    if (filterStatus) filterStatus.addEventListener('change', applyFilter);
    if (filterClear) {
      filterClear.addEventListener('click', function () {
        if (filterName) filterName.value = '';
        if (filterStatus) filterStatus.value = '';
        applyFilter();
        if (filterName) filterName.focus();
      });
    }
    applyFilter();

    function format(template) {
      var values = Array.prototype.slice.call(arguments, 1);
      var text = template || '';
      values.forEach(function (value, i) {
        text = text.replace('{' + i + '}', value == null ? 0 : value);
      });
      return text;
    }

    function setStatus(row, status, columns, detail, badgeClass) {
      var columnsCell = row.querySelector('[data-role="batch-columns"]');
      var statusCell = row.querySelector('[data-role="batch-status"]');
      var detailCell = row.querySelector('[data-role="batch-detail"]');
      if (columnsCell) { columnsCell.textContent = columns; }
      if (statusCell) {
        statusCell.innerHTML = '';
        var badge = document.createElement('span');
        badge.className = 'badge ' + badgeClass;
        badge.textContent = t('previewCheck.status.' + status);
        statusCell.appendChild(badge);
      }
      if (detailCell) { detailCell.textContent = detail || '—'; }
      row.dataset.result = String(status || '').toLowerCase();
    }

    function resetRows(scope) {
      (scope || rows).forEach(function (row) {
        setStatus(row, 'SKIPPED', '—', '—', 'badge-mute');
        var statusCell = row.querySelector('[data-role="batch-status"]');
        if (statusCell) {
          statusCell.innerHTML = '<span class="badge badge-mute">'
              + t('batchCheck.pending') + '</span>';
        }
        row.dataset.result = 'pending';
      });
      applyFilter();
    }

    function detailText(check, fallback) {
      if (check.mismatchColumns && check.mismatchColumns.length) {
        return t('previewCheck.mismatchColumns') + ': ' + check.mismatchColumns.join(', ');
      }
      if (check.detail) {
        var key = 'previewCheck.detail.' + check.detail;
        var translated = t(key);
        if (translated !== key) { return translated; }
        var raw = t(check.detail);
        return raw === check.detail ? check.detail : raw;
      }
      return fallback;
    }

    function finish() {
      running = false;
      start.disabled = false;
      start.classList.remove('is-hidden');
      stop.classList.add('is-hidden');
      if (stopRequested) {
        summary.textContent = format(t('batchCheck.stopped'), index, runRows.length);
      } else {
        summary.textContent = format(t('batchCheck.summary'), runRows.length,
            counts.OK, counts.MISMATCH, counts.SKIPPED, counts.ERROR);
        toast(t('msg.batchCheck.done'), 'ok');
      }
      stopRequested = false;
    }

    function step() {
      if (!running) { return; }
      if (stopRequested || modal.getAttribute('aria-hidden') === 'true'
          || index >= runRows.length) {
        finish();
        return;
      }
      var row = runRows[index++];
      summary.textContent = format(t('batchCheck.progress'), index, runRows.length);
      row.dataset.result = 'checking';
      var checkingCell = row.querySelector('[data-role="batch-status"]');
      if (checkingCell) {
        checkingCell.textContent = '';
        var checkingBadge = document.createElement('span');
        checkingBadge.className = 'badge badge-info';
        checkingBadge.textContent = t('batchCheck.checking');
        checkingCell.appendChild(checkingBadge);
      }
      applyFilter();
      var rowsSelect = document.getElementById('batch-check-rows');
      var rowLimit = rowsSelect ? rowsSelect.value : '50';
      var url = modal.dataset.action + '?table='
          + encodeURIComponent(row.getAttribute('data-table') || '')
          + '&rows=' + encodeURIComponent(rowLimit);
      postJson(url, null, false).then(function (payload) {
        if (!running) { return; }
        if (!payload.success) {
          counts.ERROR++;
          setStatus(row, 'ERROR', '—', t(payload.message || 'error.unexpected'),
              'badge-danger');
          applyFilter();
          return;
        }
        var check = payload.previewCheck || {};
        var status = check.status || 'ERROR';
        counts[status] = (counts[status] || 0) + 1;
        var columns = (check.sourceColumns || 0) + ' / ' + (check.targetColumns || 0);
        var badgeClass = status === 'OK' ? 'badge-ok'
            : status === 'MISMATCH' ? 'badge-warn'
            : status === 'SKIPPED' ? 'badge-mute' : 'badge-danger';
        setStatus(row, status, columns, detailText(check, '—'), badgeClass);
        applyFilter();
      }).catch(function () {
        if (!running) { return; }
        counts.ERROR++;
        setStatus(row, 'ERROR', '—', t('error.unexpected'), 'badge-danger');
        applyFilter();
      }).then(function () {
        step();
      });
    }

    start.addEventListener('click', function () {
      if (running) { return; }
      var scope = visibleRows();
      if (!scope.length) { return; }
      var message = format(modal.dataset.confirm, scope.length);
      JyncDialog.confirm(message, function () {
        running = true;
        stopRequested = false;
        index = 0;
        runRows = scope;
        counts = { OK: 0, MISMATCH: 0, SKIPPED: 0, ERROR: 0 };
        resetRows(runRows);
        start.disabled = true;
        start.classList.add('is-hidden');
        stop.classList.remove('is-hidden');
        stop.disabled = false;
        step();
      });
    });

    stop.addEventListener('click', function () {
      if (!running) { return; }
      stopRequested = true;
      stop.disabled = true;
    });
  }

  /** Re-runs the external-baseline structure check from the CDC card. */
  function bindExternalBaselineReverify() {
    document.addEventListener('click', function (e) {
      var target = e.target && e.target.closest
          ? e.target.closest('[data-role="external-baseline-reverify"]') : null;
      if (!target || target.disabled) { return; }
      e.preventDefault();
      target.disabled = true;
      postJson(target.dataset.action, null, false).then(function (payload) {
        if (!payload.success) {
          toast(t(payload.message || 'error.unexpected'), 'danger');
          target.disabled = false;
          return;
        }
        toast(t(payload.message || 'msg.cdc.verify.started'), 'ok');
        setTimeout(function () { window.location.reload(); }, 850);
      }).catch(function () {
        toast(t('error.unexpected'), 'danger');
        target.disabled = false;
      });
    });
  }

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

    // 触发属性是 data-role="open-donate/close-donate" 而不是通用的
    // data-open-modal/data-close-modal，所以事件绑定留在这里；
    // Esc 关闭已由 bindGenericModals 统一处理（#donate-modal 带 .modal 类）
    document.querySelectorAll('[data-role="open-donate"]').forEach(function (btn) {
      btn.addEventListener('click', function () { setModalOpen(modal.id, true); });
    });
    document.querySelectorAll('[data-role="close-donate"]').forEach(function (el) {
      el.addEventListener('click', function () { setModalOpen(modal.id, false); });
    });

    var tabs = modal.querySelector('[data-role="pay-tabs"]');
    if (!tabs) return;
    var qr = document.getElementById('donate-qr');
    var tip = document.getElementById('donate-tip');

    tabs.addEventListener('click', function (e) {
      var btn = e.target.closest('.pay-tab');
      if (!btn) return;
      if (qr) {
        qr.src = assets + btn.dataset.pay + '.webp';
        qr.alt = btn.textContent.trim();
      }
      if (tip && btn.dataset.hint) tip.textContent = btn.dataset.hint;
      tabs.querySelectorAll('.pay-tab').forEach(function (b) {
        b.classList.toggle('active', b === btn);
      });
    });
  }

  /* ─── 导航项右上角的更新圆点（仅管理员，所有页面） ─────────────
     登录后第一次加载查一次，结果放进 sessionStorage：之后翻到别的菜单直接复用，
     圆点跟着导航一起留在页面上；进入系统信息页再强制查一次。
     服务端先查 GitHub、超时无结果再查 Gitee；两边都失败就静默返回。 */
  var NAV_UPDATE_CACHE_KEY = 'jync.navUpdateCheck';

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
    // 普通页面有缓存就不再请求；系统信息页每次都刷新
    if (cached && source.dataset.refresh !== 'true') { return; }
    getJson(source.dataset.url).then(function (payload) {
      if (!payload) { return; }
      var entry = patchNavUpdateCache({
        updateAvailable: !!payload.updateAvailable,
        artifactUpdated: !!payload.artifactUpdated,
        latestVersion: payload.latestVersion || null,
        // 内网检查失败时 checked=false，字段为空，同样写入缓存：整个会话只试一次
        ignored: !!payload.ignored
      });
      applyNavUpdateBadges(payload);
      maybeShowUpdatePrompt(entry);
      maybeReloadStaleVersionCard(payload);
    }).catch(function () {
      // 离线或请求超时：有缓存就保留，没有就保持安静
    });
  }

  /* ─── 看板的「发现新版本」弹窗（仅管理员，layout 里只在看板渲染） ──
     同版本重发（artifactUpdated）不弹，交给设置页的「忽略此提示」；
     服务端记住的忽略版本 >= 最新版本时也不弹，直到发布更高版本。 */
  function maybeShowUpdatePrompt(payload) {
    var modal = document.getElementById('update-available-modal');
    if (!modal || !payload || !payload.updateAvailable || payload.artifactUpdated
        || payload.ignored || !payload.latestVersion) {
      return;
    }
    // 升级弹窗（下载中/已就绪）更紧要：它已经打开时不再叠一层「发现新版本」。
    // 两个请求谁先回来都可能，另一侧的 bindUpgrade 也会把这里的弹窗收掉。
    var upgradeModal = document.getElementById('upgrade-modal');
    if (upgradeModal && upgradeModal.classList.contains('open')) { return; }
    var cached = readNavUpdateCache() || {};
    // 本次会话已经为这个版本弹过一次：关闭（X/遮罩）算「稍后」，刷新看板不再打扰
    if (cached.promptedVersion === payload.latestVersion) { return; }
    updatePromptVersion = payload.latestVersion;
    var chip = modal.querySelector('[data-role="update-prompt-version"]');
    if (chip) { chip.textContent = 'v' + payload.latestVersion; }
    patchNavUpdateCache({ promptedVersion: payload.latestVersion });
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
        if (payload && payload.success) {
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
    var restartBtn = modal.querySelector('[data-role="upgrade-restart"]');
    var readyBadge = document.getElementById('upgrade-ready-badge');

    var pollTimer = null;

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
      return checked ? checked.value : 'GITEE';
    }

    function mb(bytes) { return (bytes / 1048576).toFixed(1) + ' MB'; }

    function show(el, on) { if (el) el.hidden = !on; }

    function stopPolling() {
      if (pollTimer) { clearInterval(pollTimer); pollTimer = null; }
    }

    /** 纯渲染：把一个 status 快照映射到弹窗各区块的显隐，不发请求、不动轮询。 */
    function render(s) {
      var phase = s.phase;
      var downloading = phase === 'DOWNLOADING';
      show(progressBox, downloading);
      show(sourceGroup, !downloading && phase !== 'READY' && phase !== 'RESTARTING');
      show(actionsIdle, phase === 'IDLE' || phase === 'FAILED');
      show(actionsReady, phase === 'READY');
      show(actionsRestarting, phase === 'RESTARTING');
      show(restartWarn, phase === 'READY');
      // 下载中进度条自己说话；其余阶段有 message 就展示（失败原因/就绪提示/重启中）
      var showMsg = !!s.message && !downloading;
      show(messageBox, showMsg);
      if (showMsg) messageText.textContent = s.message;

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
        if (startBtn) startBtn.disabled = true;
      } else {
        if (startBtn) startBtn.disabled = false;
      }
      if (readyBadge) readyBadge.hidden = phase !== 'READY';
    }

    var pollInFlight = false;
    function pollOnce() {
      if (pollInFlight) { return; }
      pollInFlight = true;
      getJson(statusUrl).then(function (s) {
        if (!s || s.success === false) { stopPolling(); return; } // 会话过期等兜底载荷
        render(s);
        if (s.phase !== 'DOWNLOADING') stopPolling();
      }).catch(function () {
        // A transient status failure must not leave the guard stuck forever.
      }).then(function () { pollInFlight = false; });
    }

    function startPolling() {
      stopPolling();
      pollOnce();
      pollTimer = setInterval(pollOnce, 1000);
    }

    function fail(text) {
      if (messageText) messageText.textContent = text;
      show(messageBox, true);
      show(actionsIdle, true);
      show(progressBox, false);
      if (startBtn) startBtn.disabled = false;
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
      startBtn.disabled = true;
      postJson(startUrl + '?source=' + encodeURIComponent(selectedSource()))
        .then(function (p) {
          if (p && p.success) {
            show(messageBox, false);
            startPolling();
          } else {
            // 409 拒绝（已有任务进行中/已是最新/非 jar 运行…）：message 是原文，t() 原样兜底
            fail(t(p && p.message ? p.message : 'error.unexpected'));
          }
        })
        .catch(function (err) { fail(describeError(err)); });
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
    getJson(statusUrl).then(function (s) {
      if (!s || s.success === false) return;
      render(s);
      if (s.phase === 'DOWNLOADING') startPolling();
      if (s.phase === 'RESTARTING') watchForRestart(); // 重启途中手动刷新了页面
      if (s.phase === 'READY' || s.phase === 'DOWNLOADING') {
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

      // 这里取的是整页 HTML（喂给 DOMParser）而不是 JSON，所以不能套用 getJson
      fetch(window.location.href, { cache: 'no-store' })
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
          var freshCount = fresh.getElementById('log-count');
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
          if (!swapRowIds) {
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
            if (!nextUrl) {
              stop();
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
            if (current) {
              current.outerHTML = freshRow.outerHTML;
            }
          }
          if (!nextUrl) {
            stop();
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
      if (!document.hidden && !wasOn) refresh();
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

    function incrementalOf(row) {
      var badge = row.querySelector('[data-status-cell="incState"] [data-inc-state]');
      return badge ? badge.getAttribute('data-inc-state') : '';
    }

    function apply() {
      var q = nameInput ? nameInput.value.trim().toLowerCase() : '';
      var inc = incSelect ? incSelect.value : '';
      var visible = 0;
      rows.forEach(function (row) {
        var name = (row.getAttribute('data-progress-table') || '').toLowerCase();
        var show = (!q || name.indexOf(q) >= 0)
            && (!inc || incrementalOf(row) === inc);
        row.classList.toggle('is-hidden', !show);
        if (show) visible++;
      });
      if (empty) empty.classList.toggle('is-hidden', visible > 0);
      if (count) {
        count.textContent = template.replace('{0}', String(visible))
            .replace('{1}', String(rows.length));
      }
      if (clear) clear.classList.toggle('is-hidden', !q && !inc);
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
          if (target) {
            target.innerHTML = cell.innerHTML;
          }
        });
      });
      var summary = document.getElementById('progress-summary');
      var freshSummary = fresh.getElementById('progress-summary-data');
      if (summary && freshSummary) {
        summary.innerHTML = freshSummary.innerHTML;
      }
      // 增量状态可能随轮询变化，按新徽标重新判断哪些行仍然匹配筛选。
      if (onStatusRefresh) onStatusRefresh();
    }

    function refresh() {
      if (inFlight) return;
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
          card.innerHTML = freshCard.innerHTML;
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
    refresh();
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
          if (rows && current) {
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
    document.addEventListener('visibilitychange', apply);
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
    var inFlight = false;

    function closePinned() {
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
      if (list.childElementCount || inFlight) return; // 已经取过，固定态直接复用
      inFlight = true;
      list.appendChild(message(t('dashboard.tip.cpu.top.loading')));
      fetch(btn.getAttribute('data-url'), { cache: 'no-store' })
        .then(function (response) {
          if (!response.ok) throw new Error('HTTP ' + response.status);
          return response.json();
        })
        .then(function (data) { render(list, data); })
        .catch(function () {
          list.textContent = '';
          list.appendChild(message(t('dashboard.tip.cpu.top.failed')));
        })
        .then(function () { inFlight = false; });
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

  var LIVE_REFRESH_INTERVAL = 10000;
  var SERIES_REFRESH_INTERVAL = 15000;
  var FEED_ROTATE_INTERVAL = 4000;

  function prefersReducedMotion() {
    return !!(window.matchMedia && window.matchMedia('(prefers-reduced-motion: reduce)').matches);
  }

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
          // 片段里没有统计块 = 会话过期换成登录页，整页重载交给安全层
          if (!freshGrid) {
            window.location.reload();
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
          grid.innerHTML = freshGrid.innerHTML;
          animateCounters(grid, previousValues);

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
    document.addEventListener('visibilitychange', function () {
      var wasOn = feedTimer !== null;
      apply();
      if (!document.hidden && !wasOn) refresh();
    });

    apply();
    setInterval(tick, FEED_ROTATE_INTERVAL);
  }

  /**
   * 通用弹窗：[data-open-modal=id] 打开、[data-close-modal=id] 关闭、Esc 关当前开着的。
   * 赞赏弹窗的触发属性名不同、还带收款码切换，事件绑定留在 bindDonate 里，
   * 但开/关效果与 Esc 同样复用这一套。
   */
  /** Focusable controls inside a modal, in DOM order. */
  function modalFocusables(modal) {
    return Array.prototype.filter.call(modal.querySelectorAll(
      'a[href], button:not([disabled]), input:not([disabled]):not([type="hidden"]),'
      + ' select:not([disabled]), textarea:not([disabled]),'
      + ' [tabindex]:not([tabindex="-1"])'
    ), function (el) {
      return !!(el.offsetWidth || el.offsetHeight || el.getClientRects().length);
    });
  }

  function focusFirstInModal(modal) {
    var items = modalFocusables(modal);
    if (items.length) {
      items[0].focus();
      return;
    }
    // A read-only dialog still needs a focus target so Esc/Tab are not lost behind it.
    if (!modal.hasAttribute('tabindex')) { modal.setAttribute('tabindex', '-1'); }
    modal.focus();
  }

  function setModalOpen(id, open) {
    var modal = document.getElementById(id);
    if (!modal) return;
    // aria-hidden 的子树里不能留着焦点（读屏会丢掉当前位置，浏览器也会告警）；
    // 关弹窗前先让焦点落地，再改 aria-hidden。
    if (!open && modal.contains(document.activeElement)) {
      document.activeElement.blur();
    }
    if (open) {
      modal._opener = document.activeElement;
    }
    modal.classList.toggle('open', open);
    modal.setAttribute('aria-hidden', open ? 'false' : 'true');
    // 弹窗自己可滚动，锁住背景避免两层滚动条打架
    document.body.style.overflow = open ? 'hidden' : '';
    if (open) {
      focusFirstInModal(modal);
    } else {
      var opener = modal._opener;
      modal._opener = null;
      if (opener && opener.focus) {
        // The click that closed the modal may move focus; restore after it settles.
        setTimeout(function () { opener.focus(); }, 0);
      }
    }
  }

  function bindGenericModals() {
    // 强制改密弹窗由服务端直接渲染成打开状态，没走 setModalOpen，
    // 这里补上背景滚动锁，否则弹窗后面还能滚。
    document.querySelectorAll('.modal.open[data-forced]').forEach(function (modal) {
      document.body.style.overflow = 'hidden';
      // The forced password modal is rendered open by the server; it never went through
      // setModalOpen, so give it the same initial focus.
      if (!modal.contains(document.activeElement)) { focusFirstInModal(modal); }
    });
    // Keep Tab inside the topmost open modal; without this the keyboard walks the page
    // behind the overlay (and the forced password dialog) and the overlay is invisible.
    document.addEventListener('keydown', function (event) {
      if (event.key !== 'Tab') { return; }
      var open = Array.prototype.slice.call(document.querySelectorAll('.modal.open'));
      if (!open.length) { return; }
      var modal = open[open.length - 1];
      var items = modalFocusables(modal);
      if (!items.length) { return; }
      var first = items[0];
      var last = items[items.length - 1];
      if (!modal.contains(document.activeElement)) {
        event.preventDefault();
        first.focus();
      } else if (event.shiftKey && document.activeElement === first) {
        event.preventDefault();
        last.focus();
      } else if (!event.shiftKey && document.activeElement === last) {
        event.preventDefault();
        first.focus();
      }
    });
    document.querySelectorAll('[data-open-modal]').forEach(function (btn) {
      btn.addEventListener('click', function () {
        setModalOpen(btn.getAttribute('data-open-modal'), true);
      });
    });
    document.querySelectorAll('[data-close-modal]').forEach(function (el) {
      el.addEventListener('click', function () {
        setModalOpen(el.getAttribute('data-close-modal'), false);
      });
    });
    document.addEventListener('keydown', function (e) {
      if (e.key !== 'Escape') return;
      // data-forced 的弹窗不给关：它是唯一的强制改密入口，Esc 也放行就形同虚设。
      document.querySelectorAll('.modal.open:not([data-forced])').forEach(function (m) {
        setModalOpen(m.id, false);
      });
    });
  }

  /**
   * 用户名下拉：点击展开/收起，点菜单外或 Esc 收起；
   * 菜单里的退出项提交隐藏表单（CSRF 隐藏域由服务端渲染）。
   */
  /**
   * 变更日志 / 审计日志共用的「按日期删除」弹窗。开合走通用 data-open/close-modal；
   * 这里只负责提交：日期 + 弹窗自带的范围隐藏域 → 服务端 JSON（已本地化的条数文案），
   * 成功后提示并刷新列表。截止日期上限由服务端渲染（昨天），今天永远删不到。
   */
  /**
   * 按日期删除的日期选择器（变更日志 / 审计日志 / 系统日志共用）。
   *
   * 原生 <input type=date> 只有点右侧小图标才会展开，面板由浏览器绘制，跟随不了
   * 页面主题与密度。这里用页面自己的面板：点输入框任意位置展开，月份可翻页，
   * 「今天 / 清除」一键，截止上限（昨天）之后的日子禁用。
   *
   * 面板挂到 body、用 fixed 定位：删除弹窗的 .modal-dialog 是滚动容器，面板放在
   * 里面会被裁掉，也会被弹窗的位移动画带偏。
   */
  function bindPurgeDatePicker(modal, input) {
    var pop = modal.querySelector('[data-role="date-pop"]');
    if (!pop) return null;
    var field = input.closest('.date-field') || input;
    var max = input.getAttribute('max') || '';
    var lang = document.documentElement.getAttribute('lang') || 'zh-CN';
    var today = new Date();
    var todayIso = isoOf(today);
    var view = new Date(today.getFullYear(), today.getMonth(), 1);
    document.body.appendChild(pop);

    input.setAttribute('aria-haspopup', 'dialog');
    pop.setAttribute('role', 'dialog');
    pop.setAttribute('aria-label', input.getAttribute('placeholder') || '');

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
    function labelledButton(label, cls) {
      var b = document.createElement('button');
      b.type = 'button';
      if (cls) b.className = cls;
      b.setAttribute('aria-label', label);
      // 文字按钮直接用 label 当内容；翻页按钮随后会用图标 innerHTML 覆盖它。
      b.textContent = label;
      return b;
    }

    function render() {
      pop.textContent = '';
      var head = document.createElement('div');
      head.className = 'date-pop-head';
      var prev = labelledButton(t('date.prevMonth'), 'date-nav');
      prev.innerHTML = '<svg class="ico" aria-hidden="true"><use href="#chevron-left"/></svg>';
      var next = labelledButton(t('date.nextMonth'), 'date-nav');
      next.innerHTML = '<svg class="ico" aria-hidden="true"><use href="#chevron-right"/></svg>';
      var maxDate = parseIso(max);
      if (maxDate && monthKey(view) >= monthKey(maxDate)) next.disabled = true;
      var title = document.createElement('div');
      title.className = 'date-pop-title';
      title.textContent = new Intl.DateTimeFormat(lang, { year: 'numeric', month: 'long' })
          .format(view);
      head.appendChild(prev);
      head.appendChild(title);
      head.appendChild(next);
      pop.appendChild(head);

      var week = document.createElement('div');
      week.className = 'date-week';
      var weekFmt = new Intl.DateTimeFormat(lang, { weekday: 'narrow' });
      // 从周日开始，与中文日历的读法一致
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
        if (max && value > max) btn.disabled = true;
        if (value === todayIso) btn.classList.add('is-today');
        if (value === input.value) btn.classList.add('is-selected');
        btn.addEventListener('click', (function (v) {
          return function () {
            input.value = v;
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
      clear.addEventListener('click', function () { input.value = ''; close(); input.focus(); });
      var now = labelledButton(t('date.today'), 'date-foot-btn');
      if (max && todayIso > max) now.disabled = true;
      now.addEventListener('click', function () { input.value = todayIso; close(); input.focus(); });
      foot.appendChild(clear);
      foot.appendChild(now);
      pop.appendChild(foot);

      prev.addEventListener('click', function () {
        view = new Date(view.getFullYear(), view.getMonth() - 1, 1);
        render();
        // 有的月份是六行，翻页后高度会变，重新贴一次边
        place();
      });
      next.addEventListener('click', function () {
        view = new Date(view.getFullYear(), view.getMonth() + 1, 1);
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
      var current = parseIso(input.value);
      var maxDate = parseIso(max);
      // 没有选中值且「今天」已经落到上限之后的月份（每月 1 号）：直接打开上限所在月，
      // 否则整个月都是禁用格，看起来像坏了。
      var anchor = maxDate && monthKey(today) > monthKey(maxDate) ? maxDate : today;
      view = current
          ? new Date(current.getFullYear(), current.getMonth(), 1)
          : new Date(anchor.getFullYear(), anchor.getMonth(), 1);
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
        // 先关日历，不要顺带把整个删除弹窗关掉。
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
    // Capture phase: a day/month button's own click handler re-renders the panel and
    // detaches the clicked node, so a bubble-phase check would see neither pop nor field
    // containing it and close the picker on every navigation. Check before that happens.
    document.addEventListener('click', function (e) {
      if (pop.hidden) return;
      if (pop.contains(e.target) || field.contains(e.target)) return;
      close();
    }, true);
    window.addEventListener('scroll', close, true);
    window.addEventListener('resize', close);
    // 面板挂在 body 上，弹窗一关它不会跟着消失。看弹窗的开合状态而不是逐个按钮：
    // 取消 / 遮罩 / × / Esc / 程序化关闭都走同一条路。
    new MutationObserver(function () {
      if (!modal.classList.contains('open')) close();
    }).observe(modal, { attributes: true, attributeFilter: ['class'] });

    return { close: close };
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
      var fromInput = holder.querySelector('input[name="etlFrom"]');
      var toInput = holder.querySelector('input[name="etlTo"]');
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
    confirmBtn.addEventListener('click', function () {
      if (busy) return;
      var day = dateInput.value;
      if (!day) { dateInput.focus(); return; }
      var body = new URLSearchParams();
      body.set('date', day);
      modal.querySelectorAll('input[data-purge-scope]').forEach(function (input) {
        if (input.value) body.set(input.name, input.value);
      });
      busy = true;
      confirmBtn.disabled = true;
      postJson(url, body).then(function (res) {
        busy = false;
        confirmBtn.disabled = false;
        if (res && res.success) {
          setModalOpen('log-purge-modal', false);
          toast(res.message, 'ok');
          // 列表与计数都变了；稍等让提示被看见再刷新。
          window.setTimeout(function () { window.location.reload(); }, 900);
        } else {
          toast((res && res.message) || t('error.unexpected'), 'danger');
        }
      }).catch(function () {
        busy = false;
        confirmBtn.disabled = false;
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

    var logoutBtn = document.getElementById('logout-btn');
    var logoutForm = document.getElementById('logout-form');
    if (logoutBtn && logoutForm) {
      logoutBtn.addEventListener('click', function () { logoutForm.submit(); });
    }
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
      invalid: cfg.getAttribute('data-invalid') || 'Connection no longer valid'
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
          if (!response.ok) throw new Error('health ' + response.status);
          return response.json();
        })
        .then(function (list) {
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
          // 网络或会话问题：保持「检测中」比谎报异常诚实，也不影响行上的其他按钮。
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
  var LOG_CDC_STRATEGIES = {
    BINLOG_CDC: 1, LOGMINER_CDC: 1, PG_LOGICAL_CDC: 1, SQLSERVER_CDC: 1, YSTREAM_CDC: 1
  };
  function isLogCdcStrategy(value) {
    return !!(value && LOG_CDC_STRATEGIES[value]);
  }

  /* 取数脚本：选中 .sql 文件后把内容填进文本框。文件本身不随表单提交 ——
     表单是普通 urlencoded POST，服务端不会按 multipart 解析。 */
  function bindSourceSqlFile() {
    var input = document.getElementById('sourceSqlFile');
    var textarea = document.getElementById('sourceSql');
    if (!input || !textarea || !window.FileReader) { return; }
    input.addEventListener('change', function () {
      var file = input.files && input.files[0];
      if (!file) { return; }
      var reader = new FileReader();
      reader.onload = function () {
        textarea.value = String(reader.result == null ? '' : reader.result);
        textarea.dispatchEvent(new Event('input', { bubbles: true }));
        // 清空后再次选同一个文件仍会触发 change。
        input.value = '';
      };
      reader.readAsText(file);
    });
  }

  /* 目标表选择器：选好目标连接后读一次它的表清单，输入框里按关键字（空格分隔、
     不区分大小写）筛选，点一项即填入。输入框始终是可编辑的自由文本 —— ETL 会在
     表不存在时建表，所以清单只是帮手；读取失败也只是提示「手动输入」，绝不拦表单。 */
  function bindTargetTablePicker(root) {
    var input = root.querySelector('input[name="targetTable"]');
    var panel = root.querySelector('[data-role="target-table-panel"]');
    var status = root.querySelector('[data-role="target-table-status"]');
    var select = document.getElementById('targetDbId');
    // A batch member renders the target as a nameless hidden input (the connection is
    // locked), so resolve the id from the form when there is no editable select.
    var form = root.closest ? root.closest('form') : null;
    var fixedTarget = form ? form.querySelector('input[type="hidden"][name="targetDbId"]') : null;
    if (!input || !panel || !status || (!select && !fixedTarget)) { return; }
    // A Kafka target has no table catalogue: the field holds the event table used by the
    // topic template, so the picker must neither fetch "tables for a Kafka id" nor open.
    var kindField = document.getElementById('etl-target-kind-field');
    var fixedKind = form ? form.querySelector('input[type="hidden"][name="targetKind"]') : null;
    function kafkaSelected() {
      if (kindField) {
        var checked = kindField.querySelector('input[name="targetKind"]:checked');
        return !!checked && checked.value === 'KAFKA';
      }
      return !!fixedKind && fixedKind.value === 'KAFKA';
    }
    function currentTargetId() {
      if (kafkaSelected()) { return ''; }
      return select ? select.value : (fixedTarget ? fixedTarget.value : '');
    }

    var url = (root.getAttribute('data-tables-url') || '').replace(/\/$/, '');
    var text = {
      loading: root.getAttribute('data-loading-text') || '',
      loaded: root.getAttribute('data-loaded-text') || '',
      failed: root.getAttribute('data-failed-text') || '',
      empty: root.getAttribute('data-empty-text') || '',
      noMatch: root.getAttribute('data-no-match-text') || ''
    };
    var cache = {};   // 连接 id → 表名数组；一次表单生命周期内每个连接只读一次
    var tables = null;  // null = 还没读到（不弹面板），[] = 读到了但没有表
    var options = [];   // 面板里当前可选的表名，下标与键盘高亮位置一致
    var active = -1;

    function say(message) {
      status.textContent = message;
      status.hidden = !message;
    }

    function loadedLabel(count) {
      return text.loaded.replace('{0}', String(count));
    }

    function hidePanel() {
      panel.hidden = true;
      panel.innerHTML = '';
      options = [];
      active = -1;
      input.setAttribute('aria-expanded', 'false');
    }

    function choose(name) {
      input.value = name;
      input.dispatchEvent(new Event('input', { bubbles: true }));
      hidePanel();
      input.focus();
    }

    function highlight(index) {
      var items = panel.querySelectorAll('.table-picker-option');
      if (!items.length) { return; }
      if (index >= items.length) { index = 0; }
      if (index < 0) { index = items.length - 1; }
      for (var i = 0; i < items.length; i++) {
        items[i].setAttribute('aria-selected', i === index ? 'true' : 'false');
      }
      active = index;
      if (items[index].scrollIntoView) { items[index].scrollIntoView({ block: 'nearest' }); }
    }

    function paint() {
      panel.innerHTML = '';
      options = [];
      active = -1;
      if (!tables) { return; }
      var tokens = String(input.value || '').toLowerCase().split(/\s+/).filter(Boolean);
      var matches = tables.filter(function (name) {
        var lower = String(name).toLowerCase();
        for (var i = 0; i < tokens.length; i++) {
          if (lower.indexOf(tokens[i]) < 0) { return false; }
        }
        return true;
      });
      if (!matches.length) {
        var empty = document.createElement('div');
        empty.className = 'table-picker-empty muted';
        empty.textContent = tokens.length ? text.noMatch : text.empty;
        panel.appendChild(empty);
      } else {
        matches.forEach(function (name) {
          var option = document.createElement('button');
          option.type = 'button';   // 面板在表单里：不能让点击变成提交
          option.className = 'table-picker-option';
          option.setAttribute('role', 'option');
          option.setAttribute('aria-selected', 'false');
          option.textContent = name;
          // mousedown + preventDefault：保住输入框焦点，避免 blur 先一步收起面板。
          option.addEventListener('mousedown', function (event) {
            event.preventDefault();
            choose(name);
          });
          panel.appendChild(option);
          options.push(name);
        });
      }
      panel.hidden = false;
      input.setAttribute('aria-expanded', 'true');
    }

    function load(id) {
      tables = null;
      hidePanel();
      if (!id) { say(''); return; }
      if (cache[id]) {
        tables = cache[id];
        say(tables.length ? loadedLabel(tables.length) : text.empty);
        return;
      }
      say(text.loading);
      getJson(url + '/' + encodeURIComponent(id) + '/tables').then(function (payload) {
        // 连接在请求返回前又换了：这份清单已经和下拉框对不上，丢弃。
        if (currentTargetId() !== id) { return; }
        if (!payload || !payload.success) { say(text.failed); return; }
        tables = payload.tables || [];
        cache[id] = tables;
        say(tables.length ? loadedLabel(tables.length) : text.empty);
      }).catch(function () {
        // 网络或服务端异常也要落到状态行，否则一直停在“加载中”。
        if (currentTargetId() === id) { say(text.failed); }
      });
    }

    input.addEventListener('focus', function () {
      if (!kafkaSelected() && tables) { paint(); }
    });
    input.addEventListener('input', function () {
      if (!kafkaSelected() && tables) { paint(); }
    });
    input.addEventListener('blur', function () { hidePanel(); });
    input.addEventListener('keydown', function (event) {
      if (panel.hidden) {
        if (event.key === 'ArrowDown' && !kafkaSelected() && tables) {
          event.preventDefault();
          paint();
        }
        return;
      }
      if (event.key === 'ArrowDown') {
        event.preventDefault();
        highlight(active + 1);
      } else if (event.key === 'ArrowUp') {
        event.preventDefault();
        highlight(active - 1);
      } else if (event.key === 'Enter') {
        if (active >= 0 && options[active]) {
          event.preventDefault();   // 有高亮项时回车是「选表」，不是「提交」
          choose(options[active]);
        } else {
          hidePanel();
        }
      } else if (event.key === 'Escape') {
        hidePanel();
      }
    });
    if (select) {
      select.addEventListener('change', function () { load(select.value); });
    }

    // 编辑页会带上已保存的目标连接：进页面就读一次，省掉一次手动重选。
    if (currentTargetId()) { load(currentTargetId()); }
  }

  /* ETL 表单只显示当前源类型用得上的字段：原生 MongoDB 源用集合 + 过滤条件，
     其余 SQL 源用取数 SQL。服务端已按已保存的任务渲染正确的半边，这里只负责
     跟着源下拉走；隐藏的一侧照样随表单提交，由服务端按源类型清空，所以来回
     切换不会把已填的 SQL 或集合静默丢掉。 */
  function bindEtlSourceKind() {
    var select = document.getElementById('sourceDbId');
    var sqlGroup = document.querySelector('[data-role="source-sql-group"]');
    var mongoGroup = document.querySelector('[data-role="source-mongo-group"]');
    if (!select || !sqlGroup || !mongoGroup) { return; }
    // Mongo-only resume advice in the always-visible options card.
    var mongoResumeHint = document.querySelector('[data-role="mongo-resume-hint"]');

    function apply() {
      var option = select.options[select.selectedIndex];
      var mongo = !!option && option.getAttribute('data-type') === 'MONGODB_NATIVE';
      sqlGroup.hidden = mongo;
      mongoGroup.hidden = !mongo;
      if (mongoResumeHint) { mongoResumeHint.hidden = !mongo; }
    }

    select.addEventListener('change', apply);
    apply();
  }

  /* ETL 表单只显示当前写入方式用得上的字段：范围覆盖用范围条件，追加/范围覆盖用
     续传键，主键更新用主键列。首屏已由服务端按已保存的模式渲染，这里只跟随后续
     切换；隐藏的是属性而不是禁用，来回切模式不丢已填的值，服务端仍按最终模式校验。 */
  function bindEtlWriteMode() {
    var select = document.getElementById('writeMode');
    var rangeGroup = document.querySelector('[data-role="range-group"]');
    var resumeGroup = document.querySelector('[data-role="resume-group"]');
    var upsertGroup = document.querySelector('[data-role="upsert-group"]');
    if (!select || !rangeGroup || !resumeGroup || !upsertGroup) { return; }
    var kindField = document.getElementById('etl-target-kind-field');
    var form = select.closest ? select.closest('form') : null;
    var fixedKind = form ? form.querySelector('input[type="hidden"][name="targetKind"]') : null;
    function kafkaTarget() {
      if (kindField) {
        var checked = kindField.querySelector('input[name="targetKind"]:checked');
        return !!checked && checked.value === 'KAFKA';
      }
      return !!fixedKind && fixedKind.value === 'KAFKA';
    }

    function apply() {
      var mode = select.value;
      var kafka = kafkaTarget();
      rangeGroup.hidden = mode !== 'RANGE_OVERWRITE';
      // A Kafka event is keyed in both append and upsert; it has no resume checkpoint.
      resumeGroup.hidden = kafka || (mode !== 'APPEND' && mode !== 'RANGE_OVERWRITE');
      upsertGroup.hidden = mode !== 'UPSERT' && !(kafka && mode === 'APPEND');
    }

    select.addEventListener('change', apply);
    apply();
  }

  /* 批次表单的写入方式（新建批次 / 编辑页批量设置）只影响「主键列」：选主键更新
     才显示，与单任务表单一致；隐藏的是属性而不是禁用，来回切换不会丢已填的主键。 */
  function bindBatchWriteMode() {
    var select = document.querySelector('[data-role="batch-write-mode"]');
    var group = document.querySelector('[data-role="batch-upsert-group"]');
    if (!select || !group) { return; }

    function apply() { group.hidden = select.value !== 'UPSERT'; }

    select.addEventListener('change', apply);
    apply();
  }

  /* 批次的表选择器：源连接选好后读一次它的表清单，渲染成 name="tables" 的复选框。
     新建页跟着源下拉走；编辑页的源已锁定，由 data-source-id 提供。批次内已有的
     目标表禁用并标注，避免两个 OVERWRITE 成员互相覆盖（服务端还会再拒绝一次）。
     读取失败只提示，不拦表单 —— 至少不会让整页不可用。 */
  function bindBatchTablePicker(root) {
    var list = root.querySelector('[data-role="batch-table-list"]');
    var status = root.querySelector('[data-role="batch-table-status"]');
    var toolbar = root.querySelector('[data-role="batch-table-toolbar"]');
    var filter = root.querySelector('[data-role="batch-table-filter"]');
    var selectAll = root.querySelector('[data-role="batch-select-all"]');
    var sourceSelect = document.getElementById('sourceDbId');
    if (!list || !status) { return; }

    var base = (root.getAttribute('data-base') || '').replace(/\/$/, '');
    var fixedSource = root.getAttribute('data-source-id') || '';
    var selected = split(root.getAttribute('data-selected'));
    var existing = split(root.getAttribute('data-existing'));
    var hint = (status.textContent || '').trim();
    var cache = {};   // 源 id → 表名数组

    function split(value) {
      return String(value || '').split(',').map(function (item) {
        return item.trim();
      }).filter(Boolean);
    }

    function say(text) { status.textContent = text; }

    function sourceId() {
      return fixedSource || (sourceSelect ? sourceSelect.value : '');
    }

    function render(tables) {
      list.innerHTML = '';
      if (!tables.length) {
        list.textContent = t('etl.batch.noTables');
        toolbar.hidden = true;
        return;
      }
      tables.forEach(function (name) {
        var label = document.createElement('label');
        label.className = 'batch-table-option';
        label.setAttribute('data-name', String(name).toLowerCase());
        var box = document.createElement('input');
        box.type = 'checkbox';
        box.name = 'tables';
        box.value = name;
        box.checked = selected.indexOf(name) >= 0;
        if (existing.indexOf(name) >= 0) {
          box.disabled = true;
          label.classList.add('is-disabled');
        }
        label.appendChild(box);
        var caption = document.createElement('span');
        caption.textContent = name;
        label.appendChild(caption);
        if (existing.indexOf(name) >= 0) {
          var note = document.createElement('span');
          note.className = 'small muted';
          note.textContent = t('etl.batch.existingTables');
          label.appendChild(note);
        }
        list.appendChild(label);
      });
      toolbar.hidden = false;
    }

    function load(id) {
      list.innerHTML = '';
      toolbar.hidden = true;
      if (!id) { say(hint); return; }
      if (cache[id]) { render(cache[id]); say(''); return; }
      say(t('etl.batch.tablesLoading'));
      getJson(base + '/' + encodeURIComponent(id) + '/tables').then(function (payload) {
        // 源在请求返回前又换了：这份清单已经和下拉框对不上，丢弃。
        if (sourceId() !== id) { return; }
        if (!payload || !payload.success) { say(t('etl.batch.tablesFailed')); return; }
        cache[id] = payload.tables || [];
        render(cache[id]);
        say('');
      }).catch(function () {
        if (sourceId() === id) { say(t('etl.batch.tablesFailed')); }
      });
    }

    if (filter) {
      filter.addEventListener('input', function () {
        var tokens = String(filter.value || '').toLowerCase().split(/\s+/).filter(Boolean);
        list.querySelectorAll('.batch-table-option').forEach(function (label) {
          var name = label.getAttribute('data-name') || '';
          var match = tokens.every(function (token) { return name.indexOf(token) >= 0; });
          label.hidden = !match;
        });
      });
    }

    if (selectAll) {
      selectAll.addEventListener('click', function () {
        list.querySelectorAll('input[name="tables"]').forEach(function (box) {
          if (!box.disabled && !box.closest('.batch-table-option').hidden) { box.checked = true; }
        });
      });
    }

    if (!fixedSource && sourceSelect) {
      sourceSelect.addEventListener('change', function () { load(sourceSelect.value); });
    }
    if (sourceId()) { load(sourceId()); }
  }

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

  /* ─── 初始化 ────────────────────────────────────────────── */

  document.addEventListener('DOMContentLoaded', function () {
    document.querySelectorAll('[data-role="api-btn"]').forEach(bindActionButton);
    document.querySelectorAll('[data-role="redis-rebuild"]').forEach(bindRedisRebuild);
    document.querySelectorAll('[data-role="test-conn"]').forEach(bindConnectionTest);
    document.querySelectorAll('[data-role="picker"]').forEach(bindPicker);
    document.querySelectorAll('[data-role="find-drivers"]').forEach(bindDriverDiscovery);
    var driverCardEl = document.getElementById('jar-card');
    if (driverCardEl) bindVendorDriverToggle(driverCardEl);
    document.querySelectorAll('[data-role="type-select"]').forEach(bindTypeSelect);
    document.querySelectorAll('[data-role="protocol-select"]').forEach(bindProtocolSelect);
    document.querySelectorAll('[data-role="ai-draft"]').forEach(bindAiDraft);
    document.querySelectorAll('[data-role="validate-sql"]').forEach(bindValidateSql);
    document.querySelectorAll('[data-role="nav-toggle"]').forEach(bindNavToggle);
    document.querySelectorAll('[data-role="toggle-password"]').forEach(bindPasswordToggle);
    document.querySelectorAll('[data-role="cursor-open"]').forEach(bindCursorPicker);
    bindCursorPickerSave();
    bindTaskResultTranslation();
    document.querySelectorAll('[data-role="column-rule-form"]').forEach(bindColumnRuleForm);
    document.querySelectorAll('[data-role="column-rule-table"]').forEach(bindColumnRuleFilter);
    document.querySelectorAll('[data-role="cursor-priority-open"]').forEach(bindCursorPriority);
    document.querySelectorAll('[data-role="target-picker"]').forEach(bindTargetPicker);
    document.querySelectorAll('.fanout-card').forEach(bindFanoutTable);
    document.querySelectorAll('[data-role="row-count-open"]').forEach(bindRowCount);
    document.querySelectorAll('[data-role="precheck-open"]').forEach(bindPrecheck);
    document.querySelectorAll('[data-role="preview"]').forEach(bindTablePreview);
    document.querySelectorAll('[data-role="preview-side"]').forEach(bindPreviewSide);
    document.querySelectorAll('[data-role="preview-check-tab"]').forEach(bindPreviewCheckTab);
    document.querySelectorAll('[data-role="table-reload"]').forEach(bindTableReload);
    document.querySelectorAll('[data-role="dismiss-default-pw"]').forEach(bindDefaultPwDismiss);
    document.querySelectorAll('[data-role="log-refresh"]').forEach(bindLogRefresh);
    document.querySelectorAll('[data-role="pager"]').forEach(bindPager);
    bindCdcRefresh();
    bindExternalScopeBackfill();
    bindExternalBaselineReverify();
    bindBatchCheck();
    bindPreviewCellCopy();
    bindFullLoadRefresh(bindProgressFilter());
    bindFanoutStatusRefresh();
    bindResourceRefresh();
    bindGaugeTopProcesses();
    bindLiveStats();
    bindActivityChart();
    bindActivityFeed();
    bindDatabaseHealth();
    bindDonate();
    bindGenericModals();
    bindLogPurge();
    bindRangeDatePickers();
    bindNavUpdateBadge();
    bindUpdatePrompt();
    bindArtifactDismiss();
    bindUpgrade();
    bindUserMenu();
    bindSourceSqlFile();
    bindEtlSourceKind();
    bindEtlWriteMode();
    bindBatchWriteMode();
    document.querySelectorAll('[data-role="target-table"]').forEach(bindTargetTablePicker);
    document.querySelectorAll('[data-batch-tables]').forEach(bindBatchTablePicker);
    bindInstantTips();
    bindErrorDetailTips();
    initConfigDirtyTracking();
    bindConfigSave();
    document.querySelectorAll('[data-tls-upload]').forEach(bindTlsUpload);

    // B9：顶部 Flash 横幅统一转成居中弹窗 —— 成功用自动消失的轻卡片，
    // 错误/无权限用必须点击的阻塞弹窗。读完文案即移除原 .alert 节点，
    // 避免「顶部 + 居中」双重提示；关闭按钮与 5 秒自动消失逻辑随之退役。
    // 选择器必须精确到 Flash 两种形态：页面自带的静态状态条（AI 配置/转换
    // 列表的能力条、项目详情的源库告警、看板错误计数）也是 main 直接子级的
    // .alert，宽选择器会把它们误弹成弹窗并从页面上摘走。
    // 片段刷新后也复用同一个函数：ETL 动作的 POST 响应页里带着 flash，客户端
    // 只替换 #etl-live 时必须把这条提示单独取出来展示。
    function showFlashAlerts(root) {
      root.querySelectorAll(
          'main.shell > .alert-ok[data-auto-dismiss], main.shell > .alert-danger'
      ).forEach(function (el) {
        var body = el.querySelector('.alert-body');
        var text = (body ? body.textContent : el.textContent).trim();
        var isOk = el.className.indexOf('alert-ok') >= 0;
        if (el.parentNode) { el.parentNode.removeChild(el); }
        if (!text) { return; }
        if (isOk) { JyncDialog.auto(text, 'ok'); }
        else { JyncDialog.alert(text, 'danger'); }
      });
    }
    window.JyncShowFlashAlerts = showFlashAlerts;
    showFlashAlerts(document);

    // 提交前确认（删除等不可逆操作）。JyncDialog 是异步回调：submit 一律先
    // preventDefault，确认后走 form.submit() 程序化提交 —— 它不会再触发本
    // 监听器（无循环），且浏览器约束校验在 submit 事件发出前已经完成。
    // Delegated instead of bound per form: the ETL list/detail pages replace their live
    // region in place (background refresh), and a substitute form would otherwise lose its
    // confirmation step after the first refresh. submit bubbles; form.submit() below does not
    // fire this listener again.
    document.addEventListener('submit', function (e) {
      var form = e.target;
      if (!form || !form.matches || !form.matches('form[data-confirm]')) { return; }
      // A second click after confirmation must not submit twice (an accidental double-click
      // on a delete button) — stop the duplicate POST.
      if (form.dataset.submitted === '1') { e.preventDefault(); return; }
      e.preventDefault();
      JyncDialog.confirm(form.dataset.confirm, function () {
        if (form.dataset.submitted === '1') { return; }
        form.dataset.submitted = '1';
        // ETL 列表的动作只刷新列表片段，不整页跳走。其它页面仍走普通提交。
        if (form.closest && form.closest('#etl-live')
            && typeof window.JyncSubmitEtlForm === 'function') {
          window.JyncSubmitEtlForm(form);
          return;
        }
        form.submit();
      });
    });

    // ETL 列表里没有二次确认的动作（启用/停用/运行/取消）走同一个片段刷新入口。
    // 带 data-confirm 的删除表单由上面的 confirm 监听器处理，避免这里抢先提交。
    document.addEventListener('submit', function (e) {
      var form = e.target;
      if (!form || !form.matches || !form.matches('form[method="post"]')) { return; }
      if (!form.closest || !form.closest('#etl-live')) { return; }
      if (form.hasAttribute('data-confirm') || e.defaultPrevented) { return; }
      if (form.dataset.submitted === '1') { e.preventDefault(); return; }
      e.preventDefault();
      form.dataset.submitted = '1';
      if (typeof window.JyncSubmitEtlForm === 'function') {
        window.JyncSubmitEtlForm(form);
      } else {
        form.submit();
      }
    });

    // role-pick 选中态兜底：CSS 里 .role-pick:has(input:checked) 需 Chromium 105 /
    // Firefox 121+，老内核整条丢弃，选中的角色卡片将没有任何视觉反馈。这里同步一个
    // .is-checked class，配合 CSS 的并列选择器 .role-pick.is-checked 保证新旧内核一致。
    var syncRolePicks = function () {
      document.querySelectorAll('.role-pick').forEach(function (pick) {
        var input = pick.querySelector('input');
        if (input) { pick.classList.toggle('is-checked', input.checked); }
      });
    };
    syncRolePicks();
    document.addEventListener('change', function (e) {
      var el = e.target;
      if (el && el.matches && el.matches('.role-pick input')) { syncRolePicks(); }
    });

    // 捕获策略卡片（C1）：role-pick 同款选中模式。卡片爬升手写 while 循环
    // （不用 closest()、不依赖 :has()，ES5 语义，老内核可用）；.picked 服务端
    // 已按 selectedStrategy 渲染，这里点选后同步，change 兜底覆盖键盘操作。
    var syncStrategyPicks = function () {
      document.querySelectorAll('.strategy-card').forEach(function (card) {
        var input = card.querySelector('input[type=radio]');
        if (input) { card.classList.toggle('picked', input.checked); }
      });
    };
    syncStrategyPicks();
    document.addEventListener('click', function (e) {
      var el = e.target, card = null;
      while (el && el.nodeType === 1) {
        if (el.className && String(el.className).indexOf('strategy-card') >= 0) { card = el; break; }
        el = el.parentNode;
      }
      if (!card) { return; }
      var input = card.querySelector('input[type=radio]');
      if (!input || input.disabled) { return; }
      if (!input.checked) {
        input.checked = true;
        // 冒泡阶段程序化勾选压掉了原生激活行为的 change（勾选态没有再「发生
        // 变化」），configForm 的脏标记监听收不到 —— 这里显式补记，否则鼠标
        // 切换策略后点启动/立即同步不会触发三选一拦截。键盘方向键走原生
        // change，不经过本处理器，无需补。
        markConfigDirty();
      }
      syncStrategyPicks();
    });
    document.addEventListener('change', function (e) {
      var el = e.target;
      if (el && el.matches && el.matches('.strategy-card input')) { syncStrategyPicks(); }
    });

    // 策略联动隐藏：日志 CDC 模式下，轮询专属字段（调度卡片、每表游标列）是死配置，
    // 直接藏掉避免用户改了却不生效。data-role="polling-only" 标记这些字段。
    // 初始状态由服务端按 data-cdc-active 渲染的 is-hidden 类决定，这里同步点击后即时联动。
    var syncPollingOnlyVisibility = function () {
      var picked = document.querySelector('input[name=captureStrategy]:checked');
      var isCdc = picked && isLogCdcStrategy(picked.value);
      document.querySelectorAll('[data-role="polling-only"]').forEach(function (el) {
        el.classList.toggle('is-hidden', !!isCdc);
      });
    };
    syncPollingOnlyVisibility();

    // 基线分组:视图/存储过程连四个「只在基线全量加载时生效」的开关,在日志 CDC 下
    // 收进默认收起的分组,标题常显即作用域;收起只改界面,输入照常提交,切回轮询后
    // 整组恢复常显。展开状态记在按钮的 aria-expanded 上,切换策略时不会被重算覆盖。
    var syncBaselineOptionsVisibility = function () {
      var picked = document.querySelector('input[name=captureStrategy]:checked');
      var isCdc = picked && isLogCdcStrategy(picked.value);
      document.querySelectorAll('[data-role="baseline-options-toggle"]').forEach(function (el) {
        el.classList.toggle('is-hidden', !isCdc);
      });
      document.querySelectorAll('[data-role="baseline-options-body"]').forEach(function (el) {
        var toggle = el.parentNode && el.parentNode.querySelector('[data-role="baseline-options-toggle"]');
        var expanded = !isCdc || (!!toggle && toggle.getAttribute('aria-expanded') === 'true');
        el.classList.toggle('is-hidden', !expanded);
      });
    };
    syncBaselineOptionsVisibility();

    // B9(#1)：运行控制按钮区跟随「当前所选」策略实时联动 —— 选中日志 CDC 时
    // （哪怕尚未保存）隐藏「立即同步」及其帮助文案，避免“选了 CDC 却还看到
    // 立即同步按钮”的误导窗口；服务端仍按已保存配置兜底拒绝。初始状态由
    // 服务端按已保存配置渲染，这里在加载后同步一次让两边口径一致。
    // 注意：运行控制按钮已有 data-role="api-btn"（精确匹配选择器），所以
    // 联动标记走独立属性 data-cdc-visibility，不复用 data-role。
    var syncRunControlVisibility = function () {
      var picked = document.querySelector('input[name=captureStrategy]:checked');
      var isCdc = picked && isLogCdcStrategy(picked.value);
      document.querySelectorAll('[data-cdc-visibility="non-cdc"]').forEach(function (el) {
        el.classList.toggle('is-hidden', !!isCdc);
      });
      document.querySelectorAll('[data-cdc-visibility="cdc"]').forEach(function (el) {
        el.classList.toggle('is-hidden', !isCdc);
      });
      // 空闲轮询间隔只属于轮询式日志 CDC 引擎(LogMiner/PG/SQLServer/YStream);
      // binlog 推送不走轮询。隐藏时内部输入同时 disable,杜绝陈旧值随表单提交。
      var POLLING_CDC = {
        LOGMINER_CDC: 1, PG_LOGICAL_CDC: 1, SQLSERVER_CDC: 1, YSTREAM_CDC: 1
      };
      var isPollingCdc = picked && POLLING_CDC[picked.value];
      document.querySelectorAll('[data-cdc-visibility="polling-cdc"]').forEach(function (el) {
        el.classList.toggle('is-hidden', !isPollingCdc);
        el.querySelectorAll('input').forEach(function (input) {
          input.disabled = !isPollingCdc;
        });
      });
      // 达梦归档开关只对 LogMiner 有意义。卡片按「达梦源」服务端渲染,选中策略
      // 后才显示;隐藏时不禁用输入框,否则拨到轮询保存会把已保存的勾选重置为 false。
      var isDmLogMiner = picked && picked.value === 'LOGMINER_CDC';
      document.querySelectorAll('[data-cdc-visibility="dm-archive"]').forEach(function (el) {
        el.classList.toggle('is-hidden', !isDmLogMiner);
      });
    };
    syncRunControlVisibility();

    document.addEventListener('change', function (e) {
      var el = e.target;
      if (el && el.matches && el.matches('.strategy-card input')) {
        syncPollingOnlyVisibility();
        syncRunControlVisibility();
        syncBaselineOptionsVisibility();
      }
    });
    document.addEventListener('click', function (e) {
      var el = e.target;
      // 基线分组的展开/收起:按钮只在 CDC 下显示,展开状态写在 aria-expanded 上。
      var toggle = el && typeof el.closest === 'function'
        ? el.closest('[data-role="baseline-options-toggle"]') : null;
      if (toggle) {
        var open = toggle.getAttribute('aria-expanded') === 'true';
        toggle.setAttribute('aria-expanded', open ? 'false' : 'true');
        toggle.classList.toggle('is-open', !open);
        var bodyId = toggle.getAttribute('aria-controls');
        var body = bodyId && document.getElementById(bodyId);
        if (body) body.classList.toggle('is-hidden', open);
        return;
      }
      while (el && el.nodeType === 1) {
        if (el.className && String(el.className).indexOf('strategy-card') >= 0) {
          syncPollingOnlyVisibility();
          syncRunControlVisibility();
          syncBaselineOptionsVisibility();
          break;
        }
        el = el.parentNode;
      }
    });

    // 自定义调度开关:开启时展开轮询间隔/Cron/批次大小三个输入框,关闭时折叠。
    // 初始状态由服务端按已有配置(customSched)渲染 is-hidden,这里联动点击即时切换。
    var syncCustomScheduleVisibility = function () {
      var toggle = document.querySelector('[data-role="custom-schedule-input"]');
      var fields = document.querySelector('[data-role="custom-schedule-fields"]');
      if (!toggle || !fields) { return; }
      fields.classList.toggle('is-hidden', !toggle.checked);
    };
    syncCustomScheduleVisibility();
    document.addEventListener('change', function (e) {
      var el = e.target;
      if (el && el.matches && el.matches('[data-role="custom-schedule-input"]')) {
        syncCustomScheduleVisibility();
      }
    });
  });

  /**
   * 密码框的显示/隐藏。
   *
   * 只切 type 属性，不把明文写进任何变量或 DOM 文本节点，
   * 于是不会有一份密码留在别处等着被别的脚本读到。
   */
  function bindPasswordToggle(btn) {
    var input = document.getElementById(btn.dataset.target);
    if (!input) return;
    btn.addEventListener('click', function () {
      var shown = input.type === 'text';
      input.type = shown ? 'password' : 'text';
      btn.classList.toggle('active', !shown);
      input.focus();
    });
  }

  // 有意暴露的全局入口（承自改名前的 SyncToolUI）：供浏览器控制台调试与后续扩展使用。
  // 仓库内搜不到调用方属预期情况，不是死代码，评审时请勿删除。
  // readSse / extractSqlPrefix 一并暴露：流式解析不依赖页面 DOM，控制台里用
  // 合成的 Response 就能单测，排查「起草不实时」时也用得上。
  window.JyncUI = {
    toast: toast, dialog: JyncDialog, t: t, icon: icon, iconHtml: iconHtml,
    readSse: readSse, extractSqlPrefix: extractSqlPrefix,
    bindCardRefresh: bindCardRefresh
  };
})();
