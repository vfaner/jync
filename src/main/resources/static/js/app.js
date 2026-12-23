/* ==========================================================================
   基础层：消息 t()、图标、JyncDialog、toast、API 封装、通用弹窗与焦点管理。
   app.js 拆分后的基础文件；window.Jync 是拆分文件间的内部命名空间，
   window.JyncUI 才是对页面暴露的调试入口（见 app-init.js）。
   纯原生 JS(ES5)，不依赖任何框架，全部本地资源。
   ========================================================================== */
(function () {
  'use strict';

  /* 拆分文件间的内部命名空间：后加载的文件从这里取用本文件的助手。 */
  window.Jync = window.Jync || {};
  var Jync = window.Jync;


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
   * 外置 SVG 精灵表：地址由布局 <meta name="icon-sprite"> 给出，图标只下载一次并命中
   * 一年 immutable 缓存；meta 缺失时退回页内片段引用。
   */
  var iconSpriteMeta = document.querySelector('meta[name="icon-sprite"]');
  var iconSprite = iconSpriteMeta && iconSpriteMeta.content ? iconSpriteMeta.content : '';

  function iconHref(name) {
    return (iconSprite ? iconSprite + '#' : '#') + name;
  }


  /**
   * 构造一个引用外置 SVG 精灵表的图标元素。
   */
  function icon(name, cls) {
    var svg = document.createElementNS('http://www.w3.org/2000/svg', 'svg');
    svg.setAttribute('class', 'ico' + (cls ? ' ' + cls : ''));
    var use = document.createElementNS('http://www.w3.org/2000/svg', 'use');
    // href 需要用 setAttribute：SVG 元素没有可写的 href 属性
    use.setAttribute('href', iconHref(name));
    svg.appendChild(use);
    return svg;
  }


  /** 图标的 HTML 字符串形式，供需要拼 innerHTML 的地方使用 */
  function iconHtml(name, cls) {
    return '<svg class="ico' + (cls ? ' ' + cls : '') + '"><use href="'
        + iconHref(name) + '"/></svg>';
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
      if (key === 'Escape' || key === 'Esc' || key === 27) { close('dismiss'); }
    }

    function close(reason) {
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
      if (onClose) { onClose(reason || 'dismiss'); }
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
          close(spec.primary ? 'ok' : 'cancel');
          if (spec.onClick) { spec.onClick(); }
        });
        if (spec.primary) { primary = b; }
        actions.appendChild(b);
      });

      if (buttons.length) { card.appendChild(actions); }
      ov.appendChild(card);

      // 点背景关闭；对所有形态都等价于「取消/知道了」，不会误触发确认回调
      ov.addEventListener('click', function (e) {
        if (e.target === ov) { close('dismiss'); }
      });
      if (opts.auto) { card.addEventListener('click', function () { close('dismiss'); }); }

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
          // ESC / clicking the backdrop is a cancel too, not only the Cancel button.
          onClose: function (reason) {
            if (reason !== 'ok' && reason !== 'cancel' && onCancel) {
              onCancel();
            }
          },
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
  function fetchWithTimeout(url, options, timeoutMs) {
    if (!timeoutMs || timeoutMs <= 0 || typeof AbortController === 'undefined') {
      return fetch(url, options);
    }
    var controller = new AbortController();
    var timer = setTimeout(function () { controller.abort(); }, timeoutMs);
    var opts = options || {};
    opts.signal = controller.signal;
    return fetch(url, opts).then(function (response) {
      clearTimeout(timer);
      return response;
    }, function (err) {
      clearTimeout(timer);
      throw err;
    });
  }

  function postJson(url, body, json, timeoutMs) {
    var headers = { 'Accept': 'application/json' };
    if (json) headers['Content-Type'] = 'application/json';
    // CSRF：表单由 Thymeleaf 自动注入隐藏域，fetch 得自己带头。
    // 令牌在 layout.html 的 <meta> 里，所以整个 JS 层只有这一处要管。
    var token = document.querySelector('meta[name="_csrf"]');
    var header = document.querySelector('meta[name="_csrf_header"]');
    if (token && header && token.content && header.content) {
      headers[header.content] = token.content;
    }
    return fetchWithTimeout(url, {
      method: 'POST',
      headers: headers,
      body: body
    }, timeoutMs).then(function (response) {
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
  function getJson(url, timeoutMs) {
    return fetchWithTimeout(url, {
      method: 'GET',
      headers: { 'Accept': 'application/json' }
    }, timeoutMs).then(function (response) {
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


  function textBlock(text, cls) {
    var div = document.createElement('div');
    div.className = cls || 'help';
    div.textContent = text;
    return div;
  }


  function prefersReducedMotion() {
    // Low-end devices also skip decorative motion (counter roll, feed rotation), not
    // just the CSS backdrop blur toggled in theme-bootstrap.
    return !!(document.documentElement.classList.contains('low-end')
        || (window.matchMedia && window.matchMedia('(prefers-reduced-motion: reduce)').matches));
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
    if (!open) {
      // Let a modal-specific controller stop polling / cancel background work when the
      // generic close button, mask or Esc closes the dialog.
      try {
        modal.dispatchEvent(new CustomEvent('jync:modal-closed'));
      } catch (ignored) {
        // Very old browsers without CustomEvent constructor: close still works.
      }
    }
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
    /* 改密表单（强制弹窗与账户页共用）：先按安全加固的口令策略本地校验，不达标不发请求、
     错误就地显示；弹窗表单达标后走 fetch 提交，失败把服务端原因写回弹窗内，
     不再出现「弹窗关闭 → 跳转 /account/password」的打断式流程。 */
  document.addEventListener('submit', function (e) {
    var form = e.target;
    if (!form.matches || !form.matches('form[action$="/account/password"]')) return;
    var min = parseInt(form.getAttribute('data-pw-min') || '6', 10);
    var complex = form.getAttribute('data-pw-complex') === 'true';
    var nw = form.querySelector('[name="newPassword"]');
    var cf = form.querySelector('[name="confirmPassword"]');
    var box = form.querySelector('[data-role="pw-error"]');
    function show(key) {
      if (box) { box.hidden = false; box.textContent = t(key); }
      e.preventDefault();
    }
    if (box) box.hidden = true;
    var value = nw ? nw.value : '';
    if (value.length < min) { show('account.error.tooShort'); return; }
    if (complex && !/^(?=.*[a-z])(?=.*[A-Z])(?=.*\d)(?=.*[^A-Za-z0-9]).+$/.test(value)) {
      show('account.error.complexity'); return;
    }
    if (cf && cf.value !== value) { show('account.error.mismatch'); return; }
    if (form.closest('.modal')) {
      e.preventDefault();
      // 900ms 跳转窗口与在途请求期间再点一次，只会换来一条「原密码错」盖掉成功提示。
      if (form.dataset.pwBusy === '1') return;
      form.dataset.pwBusy = '1';
      form.querySelectorAll('button[type="submit"]').forEach(function (b) {
        b.disabled = true;
      });
      postJson(form.getAttribute('action'), new URLSearchParams(new FormData(form)))
        .then(function (res) {
          if (res && res.success) {
            // 先关弹窗、给出成功提示，再跳登录页：直接跳走会让「改成功了」这件事
            // 只剩登录页上的一条 alert，用户以为是被踢下线。
            var modal = form.closest('.modal');
            if (modal && modal.id) setModalOpen(modal.id, false);
            toast(t('msg.account.passwordChanged'), 'ok');
            window.setTimeout(function () {
              window.location.href = res.redirect || '/login?changed';
            }, 900);
            return;
          }
          form.dataset.pwBusy = '';
          form.querySelectorAll('button[type="submit"]').forEach(function (b) {
            b.disabled = false;
          });
          if (box) {
            box.hidden = false;
            box.textContent = t((res && res.message) || 'error.unexpected');
          }
        })
        .catch(function () {
          // 网络失败时 postJson 会 reject：不恢复按钮，弹窗就永远点不动。
          form.dataset.pwBusy = '';
          form.querySelectorAll('button[type="submit"]').forEach(function (b) {
            b.disabled = false;
          });
          if (box) {
            box.hidden = false;
            box.textContent = t('error.unexpected');
          }
        });
    }
  }, true);

  // A modal can be rendered open by the server (forced password change, report preview);
  // it never went through setModalOpen, so lock scrolling and apply initial focus here.
  document.querySelectorAll('.modal.open').forEach(function (modal) {
      document.body.style.overflow = 'hidden';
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
      prev.innerHTML = '<svg class="ico" aria-hidden="true"><use href="'
          + iconHref('chevron-left') + '"/></svg>';
      var next = labelledButton(t('date.nextMonth'), 'date-nav');
      next.innerHTML = '<svg class="ico" aria-hidden="true"><use href="'
          + iconHref('chevron-right') + '"/></svg>';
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

    return { close: close, open: open };
  }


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

  /* ─── 注册到 window.Jync，供后续拆分文件与 app-init.js 引用 ─── */
  Jync.messages = messages;
  Jync.charts = charts;
  Jync.cssVar = cssVar;
  Jync.group3 = group3;
  Jync.el = el;
  Jync.niceTop = niceTop;
  Jync.smoothPath = smoothPath;
  Jync.t = t;
  Jync.describeError = describeError;
  Jync.FACES = FACES;
  Jync.faceHtml = faceHtml;
  Jync.icon = icon;
  Jync.iconHref = iconHref;
  Jync.iconHtml = iconHtml;
  Jync.JyncDialog = JyncDialog;
  Jync.toast = toast;
  Jync.postJson = postJson;
  Jync.getJson = getJson;
  Jync.postSse = postSse;
  Jync.readSse = readSse;
  Jync.withBusy = withBusy;
  Jync.busyLabel = busyLabel;
  Jync.textBlock = textBlock;
  Jync.prefersReducedMotion = prefersReducedMotion;
  Jync.modalFocusables = modalFocusables;
  Jync.focusFirstInModal = focusFirstInModal;
  Jync.setModalOpen = setModalOpen;
  Jync.bindGenericModals = bindGenericModals;
  Jync.bindPurgeDatePicker = bindPurgeDatePicker;
  Jync.bindPasswordToggle = bindPasswordToggle;
})();
