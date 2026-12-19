/* ==========================================================================
   页面骨架与全局挂件：AI 协议预填 + 转换复审的 AI 起草与语法检查
   （仅 ai / projects 页面加载）。
   app-chrome.js 拆分出的按页脚本：顶部从 window.Jync 取用基础助手，
   文件末尾把公开入口注册回 Jync，供 app-init.js 挂接。
   纯原生 JS(ES5)，不依赖任何框架，全部本地资源。
   ========================================================================== */
(function () {
  'use strict';

  var Jync = window.Jync;
  var JyncDialog = Jync.JyncDialog;
  var busyLabel = Jync.busyLabel;
  var describeError = Jync.describeError;
  var getJson = Jync.getJson;
  var icon = Jync.icon;
  var postJson = Jync.postJson;
  var postSse = Jync.postSse;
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

  Jync.bindProtocolSelect = bindProtocolSelect;
  Jync.showDraftNotice = showDraftNotice;
  Jync.extractSqlPrefix = extractSqlPrefix;
  Jync.bindAiDraft = bindAiDraft;
  Jync.bindValidateSql = bindValidateSql;
})();
