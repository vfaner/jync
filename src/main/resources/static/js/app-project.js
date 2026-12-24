/* ==========================================================================
   项目表单与动作：配置脏检查、动作按钮、连接测试、对象选择、驱动/类型、游标、列清洗、外部基线。
   app.js 拆分文件之一：顶部从 window.Jync 取用前序文件的助手，
   文件末尾把自己的顶层名字注册回 Jync。代码本体为原样搬运。
   纯原生 JS(ES5)，不依赖任何框架，全部本地资源。
   ========================================================================== */
(function () {
  'use strict';

  var Jync = window.Jync;
  var JyncDialog = Jync.JyncDialog;
  var busyLabel = Jync.busyLabel;
  var describeError = Jync.describeError;
  var el = Jync.el;
  var getJson = Jync.getJson;
  var icon = Jync.icon;
  var iconHref = Jync.iconHref;
  var postJson = Jync.postJson;
  var setModalOpen = Jync.setModalOpen;
  var t = Jync.t;
  var textBlock = Jync.textBlock;
  var toast = Jync.toast;
  var withBusy = Jync.withBusy;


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

  var DM_RLOG_FIX_SQL = "CALL SP_SET_PARA_VALUE(1,'RLOG_APPEND_LOGIC',2);";

  function copyDmRlogSql() {
    var text = DM_RLOG_FIX_SQL;
    function copied() { toast(t('cdc.dm.rlog.copied'), 'ok'); }
    function fallback() {
      var area = document.createElement('textarea');
      area.value = text;
      area.style.position = 'fixed';
      area.style.opacity = '0';
      document.body.appendChild(area);
      area.select();
      try { document.execCommand('copy'); copied(); } catch (e) { /* 用户可手工复制 */ }
      document.body.removeChild(area);
    }
    if (navigator.clipboard && navigator.clipboard.writeText) {
      navigator.clipboard.writeText(text).then(copied).catch(fallback);
    } else {
      fallback();
    }
  }

  /** 达梦 RLOG_APPEND_LOGIC≠2：阻塞启动，给出明确的修复命令与后果。 */
  function showDmRlogDialog(current) {
    var value = current === null || current === undefined || current === ''
        ? '?' : String(current);
    var message = t('cdc.dm.rlog.message')
        .replace('{0}', value)
        .replace('{1}', DM_RLOG_FIX_SQL);
    JyncDialog.choose('danger', t('cdc.dm.rlog.title'), message, [
      { label: t('cdc.dm.rlog.copy'), cls: 'btn btn-ghost btn-sm', onClick: copyDmRlogSql },
      { label: t('common.close'), cls: 'btn btn-primary btn-sm', primary: true }
    ]);
  }


  /** 带加载态的动作按钮，完成后可选刷新页面 */
  function bindActionButton(btn) {
    btn.addEventListener('click', function (e) {
      e.preventDefault();
      // 启动全量进度轮询要等用户确认之后再开始；否则点「取消」仍会白白轮询一分钟。
      var run = function () {
        if (/\/(start|sync-now|cdc-rebaseline)(\?|$)/.test(btn.dataset.action || '')) {
          document.dispatchEvent(new Event('jync:full-load-poll'));
        }
        var original = btn.innerHTML;
        btn.disabled = true;
        btn.innerHTML = busyLabel(btn);

        postJson(btn.dataset.action).then(function (payload) {
          if (!payload.success && payload.code === 'DM_RLOG_APPEND_LOGIC') {
            showDmRlogDialog(payload.current);
            btn.disabled = false;
            btn.innerHTML = original;
            return;
          }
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
      btn.innerHTML = '<svg class="ico"><use href="' + iconHref('x-lg')
          + '"/></svg><span>' + t('tableReload.cancel') + '</span>';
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


  /** 受未保存配置影响的动作：URL 命中 start / sync-now / cdc-rebaseline / align-sequences 才拦。 */
  var CONFIG_RUN_ACTION = /\/(start|sync-now|cdc-rebaseline|align-sequences|reset-sequences|table-reload(?:-job)?)(\?|$)/;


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
              line.className = 'test-line ' + (checks[i].warning ? 'cdc-warn'
                      : (checks[i].passed ? 'cdc-ok' : 'cdc-fail'));
              line.textContent = (checks[i].warning ? '⚠ '
                      : (checks[i].passed ? '✓ ' : '✗ '))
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

    // 批量匹配：粘贴表名（换行/逗号/分号分隔，支持 * 通配）一次性勾选，
    // 未匹配的名称计入结果提示，不误清已有勾选。
    var matchBox = panel.querySelector('[data-match-box]');
    var matchOpen = panel.querySelector('[data-match-open]');
    if (matchBox && matchOpen) {
      var matchInput = matchBox.querySelector('[data-match-input]');
      var matchResult = matchBox.querySelector('[data-match-result]');
      matchOpen.addEventListener('click', function (e) {
        e.preventDefault();
        matchBox.hidden = !matchBox.hidden;
        if (!matchBox.hidden && matchInput) { matchInput.focus(); }
      });
      var matchApply = matchBox.querySelector('[data-match-apply]');
      if (matchApply) {
        matchApply.addEventListener('click', function (e) {
          e.preventDefault();
          var patterns = (matchInput ? matchInput.value : '')
            .split(/[\n,;，；]+/).map(function (x) { return x.trim(); })
            .filter(function (x) { return x.length > 0; });
          if (!patterns.length) { return; }
          var picked = {};
          var unmatched = 0;
          patterns.forEach(function (pattern) {
            var escaped = pattern.replace(/[.+?^${}()|[\]\\]/g, '\\$&').replace(/\*/g, '.*');
            var re = new RegExp('^' + escaped + '$', 'i');
            var hit = false;
            boxes.forEach(function (cb) {
              if (re.test(cb.value)) { hit = true; picked[cb.value] = true; cb.checked = true; }
            });
            if (!hit) { unmatched++; }
          });
          var names = Object.keys(picked);
          refresh();
          if (names.length) { markConfigDirty(); }
          if (matchResult) {
            matchResult.textContent = names.length
              ? (matchResult.dataset.hit || '{0}/{1}')
                  .replace('{0}', names.length).replace('{1}', unmatched)
              : (matchResult.dataset.none || '');
          }
        });
      }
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
    // 过滤：候选行的小写文本只取一次，输入再加 100ms 防抖。几千张表时，原先
    // 每个按键都重新 querySelector + toLowerCase 全表扫描，输入会明显掉帧。
    var pickRows = Array.prototype.slice.call(panel.querySelectorAll('.pick'));
    var pickTexts = pickRows.map(function (row) {
      var label = row.querySelector('span');
      return label ? label.textContent.toLowerCase() : '';
    });
    panel.querySelectorAll('[data-filter]').forEach(function (input) {
      var timer = null;
      function applyFilter() {
        timer = null;
        var term = input.value.trim().toLowerCase();
        for (var i = 0; i < pickRows.length; i++) {
          pickRows[i].style.display =
            (!term || pickTexts[i].indexOf(term) !== -1) ? '' : 'none';
        }
      }
      input.addEventListener('input', function () {
        if (timer) { clearTimeout(timer); }
        timer = setTimeout(applyFilter, 100);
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


  /** Re-runs the external-baseline structure check from the CDC card. */
  /** Generic copy-to-clipboard for configuration snippets rendered with data-copy-text. */
  function bindCopyText() {
    document.addEventListener('click', function (e) {
      var btn = e.target && e.target.closest ? e.target.closest('[data-copy-text]') : null;
      if (!btn) { return; }
      e.preventDefault();
      var text = btn.getAttribute('data-copy-text') || '';
      function copied() { toast(t('incremental.parallel.copied'), 'ok'); }
      function fallback() {
        var area = document.createElement('textarea');
        area.value = text;
        area.style.position = 'fixed';
        area.style.opacity = '0';
        document.body.appendChild(area);
        area.select();
        try { document.execCommand('copy'); copied(); } catch (err) { /* manual copy */ }
        document.body.removeChild(area);
      }
      if (navigator.clipboard && navigator.clipboard.writeText) {
        navigator.clipboard.writeText(text).then(copied).catch(fallback);
      } else {
        fallback();
      }
    });
  }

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

  var LOG_CDC_STRATEGIES = {
    BINLOG_CDC: 1, LOGMINER_CDC: 1, PG_LOGICAL_CDC: 1, SQLSERVER_CDC: 1, YSTREAM_CDC: 1
  };

  function isLogCdcStrategy(value) {
    return !!(value && LOG_CDC_STRATEGIES[value]);
  }

  /* 取数脚本：选中 .sql 文件后把内容填进文本框。文件本身不随表单提交 ——
     表单是普通 urlencoded POST，服务端不会按 multipart 解析。 */

  /**
   * Redis 字段映射弹窗：维护隐藏 JSON 字段（表 -> 源列 -> 目标字段）。
   * 不引入任意脚本/模板，只做声明式表名、源列、JavaBean 字段名三列的增删；
   * 提交仍走主配置表单，服务端再统一做冲突与契约校验。
   */
  function bindRedisFieldMappings(modal) {
    var hidden = document.getElementById('redisFieldMappingsJson');
    if (!modal || !hidden) { return; }
    var tableInput = modal.querySelector('#redisMappingTable');
    var sourceInput = modal.querySelector('#redisMappingSource');
    var targetInput = modal.querySelector('#redisMappingTarget');
    var addBtn = modal.querySelector('[data-role="redis-mapping-add"]');
    var rowsBody = modal.querySelector('[data-role="redis-mapping-rows"]');
    var empty = modal.querySelector('[data-role="redis-mapping-empty"]');
    var errorBox = modal.querySelector('[data-role="redis-mapping-error"]');
    var summary = document.querySelector('[data-role="redis-field-mapping-summary"]');
    var tablePanel = modal.querySelector('[data-role="redis-mapping-table-panel"]');
    var sourcePanel = modal.querySelector('[data-role="redis-mapping-source-panel"]');
    var tableOptionsList = modal.querySelector('#redis-mapping-tables');
    var columnsUrl = modal.getAttribute('data-columns-url') || '';
    var mqSource = modal.getAttribute('data-mq-source') === 'true';
    if (!tableInput || !sourceInput || !targetInput || !addBtn || !rowsBody) { return; }

    var data = {};
    try {
      var parsed = JSON.parse(hidden.value || '{}');
      if (parsed && typeof parsed === 'object' && !Array.isArray(parsed)) {
        Object.keys(parsed).forEach(function (table) {
          var inner = parsed[table];
          if (inner && typeof inner === 'object' && !Array.isArray(inner)) {
            var clean = {};
            Object.keys(inner).forEach(function (source) {
              if (typeof inner[source] === 'string' && inner[source].trim()) {
                clean[source] = inner[source].trim();
              }
            });
            if (Object.keys(clean).length) { data[table] = clean; }
          }
        });
      }
    } catch (ignored) { data = {}; }

    function showError(key) {
      if (!errorBox) { return; }
      errorBox.textContent = t(key);
      errorBox.classList.remove('is-hidden');
    }
    function clearError() {
      if (!errorBox) { return; }
      errorBox.textContent = '';
      errorBox.classList.add('is-hidden');
    }
    function findKey(map, wanted) {
      var lower = wanted.toLowerCase();
      var keys = Object.keys(map || {});
      for (var i = 0; i < keys.length; i++) {
        if (keys[i].toLowerCase() === lower) { return keys[i]; }
      }
      return null;
    }
    function countMappings() {
      var n = 0;
      Object.keys(data).forEach(function (table) {
        n += Object.keys(data[table] || {}).length;
      });
      return n;
    }
    function updateSummary() {
      var n = countMappings();
      if (summary) {
        var template = summary.getAttribute('data-template') || '{0}';
        summary.textContent = template.replace('{0}', String(n));
      }
    }
    function commit() {
      Object.keys(data).forEach(function (table) {
        if (!Object.keys(data[table] || {}).length) { delete data[table]; }
      });
      hidden.value = JSON.stringify(data);
      hidden.dispatchEvent(new Event('change', { bubbles: true }));
      render();
    }
    function render() {
      rowsBody.textContent = '';
      var total = 0;
      Object.keys(data).forEach(function (table) {
        Object.keys(data[table] || {}).forEach(function (source) {
          total++;
          var tr = document.createElement('tr');
          [table, source, data[table][source]].forEach(function (text) {
            var td = document.createElement('td');
            td.className = 'mono';
            td.textContent = text;
            tr.appendChild(td);
          });
          var actionTd = document.createElement('td');
          // Keep the hook literal in markup form so the static frontend-wiring check sees
          // it as a definition; the label and data are still set safely via textContent.
          actionTd.innerHTML = '<button type="button" class="btn btn-ghost btn-sm"'
              + ' data-role="redis-mapping-remove"></button>';
          var remove = actionTd.firstElementChild;
          remove.setAttribute('data-table', table);
          remove.setAttribute('data-source', source);
          remove.textContent = t('redis.projection.fieldMappingsRemove');
          tr.appendChild(actionTd);
          rowsBody.appendChild(tr);
        });
      });
      if (empty) { empty.classList.toggle('is-hidden', total > 0); }
      updateSummary();
    }
    /* Source columns follow the selected table: fetch once per table, cache by lower-case
       name, and render a custom searchable listbox. Native datalist rebuilds its open popup
       whenever options change, which made the list flash and close on click. MQ sources have
       no source table metadata and keep free text. */
    var tableNames = [];
    if (tableOptionsList) {
      Array.prototype.forEach.call(tableOptionsList.options || [], function (opt) {
        if (opt.value) { tableNames.push(opt.value); }
      });
    }
    var columnCache = {};
    var columnRequests = {};

    function currentTableValue() {
      return (tableInput.value || '').trim();
    }
    function matchesQuery(value, query) {
      var text = String(value).toLowerCase();
      var tokens = String(query || '').toLowerCase().split(/\s+/).filter(Boolean);
      for (var i = 0; i < tokens.length; i++) {
        if (text.indexOf(tokens[i]) < 0) { return false; }
      }
      return true;
    }
    function ensureColumns(table) {
      var key = table.toLowerCase();
      if (Object.prototype.hasOwnProperty.call(columnCache, key)) {
        return Promise.resolve(columnCache[key]);
      }
      if (mqSource || !columnsUrl) { return Promise.resolve(null); }
      if (!columnRequests[key]) {
        columnRequests[key] = getJson(columnsUrl + '?table=' + encodeURIComponent(table))
          .then(function (data) {
            delete columnRequests[key];
            var columns = data && data.success && Array.isArray(data.columns)
                ? data.columns : null;
            columnCache[key] = columns;
            if (sourcePicker && sourcePicker.isOpen()) { sourcePicker.repaint(); }
            return columns;
          })
          .catch(function () {
            delete columnRequests[key];
            columnCache[key] = null;
            if (sourcePicker && sourcePicker.isOpen()) { sourcePicker.repaint(); }
            return null;
          });
      }
      return columnRequests[key];
    }

    function bindPicker(input, panel, hooks) {
      var active = -1;

      function optionButtons() {
        return panel ? panel.querySelectorAll('.table-picker-option') : [];
      }
      function hide() {
        if (!panel) { return; }
        panel.hidden = true;
        panel.textContent = '';
        active = -1;
        input.setAttribute('aria-expanded', 'false');
      }
      function highlight(index) {
        var items = optionButtons();
        if (!items.length) { return; }
        if (index >= items.length) { index = 0; }
        if (index < 0) { index = items.length - 1; }
        for (var i = 0; i < items.length; i++) {
          items[i].setAttribute('aria-selected', i === index ? 'true' : 'false');
        }
        active = index;
        if (items[index].scrollIntoView) {
          items[index].scrollIntoView({ block: 'nearest' });
        }
      }
      function positionPanel() {
        if (!panel || panel.hidden) { return; }
        var rect = input.getBoundingClientRect();
        var gap = 6;
        var spaceBelow = window.innerHeight - rect.bottom - gap;
        var spaceAbove = rect.top - gap;
        var wanted = Math.min(220, panel.scrollHeight || 220);
        if (spaceBelow < wanted && spaceAbove > spaceBelow) {
          panel.style.top = 'auto';
          panel.style.bottom = (window.innerHeight - rect.top + gap) + 'px';
          panel.style.maxHeight = Math.max(80, Math.min(220, spaceAbove)) + 'px';
        } else {
          panel.style.bottom = 'auto';
          panel.style.top = (rect.bottom + gap) + 'px';
          panel.style.maxHeight = Math.max(80, Math.min(220, spaceBelow)) + 'px';
        }
        panel.style.left = rect.left + 'px';
        panel.style.width = rect.width + 'px';
      }
      function paint() {
        if (!panel) { return; }
        var state = hooks.render() || { items: [], emptyKey: '' };
        panel.textContent = '';
        active = -1;
        if (!state.items.length) {
          var empty = document.createElement('div');
          empty.className = 'table-picker-empty muted';
          empty.textContent = state.emptyKey ? t(state.emptyKey) : '';
          panel.appendChild(empty);
        } else {
          var fragment = document.createDocumentFragment();
          state.items.forEach(function (item) {
            var option = document.createElement('button');
            option.type = 'button';
            option.className = 'table-picker-option';
            option.setAttribute('role', 'option');
            option.setAttribute('aria-selected', 'false');
            option.textContent = item;
            option.addEventListener('mousedown', function (event) {
              event.preventDefault();
              hide();
              hooks.choose(item);
            });
            fragment.appendChild(option);
          });
          panel.appendChild(fragment);
        }
        panel.hidden = false;
        input.setAttribute('aria-expanded', 'true');
        positionPanel();
        if (state.items.length) { highlight(0); }
      }
      function open() {
        if (hooks.enabled && !hooks.enabled()) { return; }
        if (hooks.prefetch) { hooks.prefetch(); }
        paint();
      }

      input.addEventListener('focus', open);
      input.addEventListener('click', function () {
        if (!panel || panel.hidden) { open(); }
      });
      window.addEventListener('resize', positionPanel);
      window.addEventListener('scroll', positionPanel, true);
      input.addEventListener('input', function () {
        if (hooks.enabled && !hooks.enabled()) { return; }
        if (hooks.prefetch) { hooks.prefetch(); }
        if (!panel || !panel.hidden) { paint(); }
      });
      input.addEventListener('blur', hide);
      input.addEventListener('keydown', function (event) {
        if (hooks.enabled && !hooks.enabled()) { return; }
        if (event.key === 'ArrowDown' || event.key === 'ArrowUp') {
          event.preventDefault();
          event.stopImmediatePropagation();
          if (panel.hidden) { open(); return; }
          highlight(active + (event.key === 'ArrowDown' ? 1 : -1));
        } else if (event.key === 'Enter' && panel && !panel.hidden) {
          event.preventDefault();
          event.stopImmediatePropagation();
          var items = optionButtons();
          if (active >= 0 && items[active]) {
            var value = items[active].textContent;
            hide();
            hooks.choose(value);
          } else {
            hide();
          }
        } else if (event.key === 'Escape' && panel && !panel.hidden) {
          event.preventDefault();
          event.stopImmediatePropagation();
          hide();
        }
      });
      return {
        hide: hide,
        repaint: function () { if (panel && !panel.hidden) { paint(); } },
        isOpen: function () { return !!(panel && !panel.hidden); }
      };
    }

    var sourcePicker = bindPicker(sourceInput, sourcePanel, {
      enabled: function () { return !mqSource; },
      prefetch: function () {
        var table = currentTableValue();
        if (table) { ensureColumns(table); }
      },
      render: function () {
        var table = currentTableValue();
        if (!table) {
          return { items: [], emptyKey: 'redis.projection.fieldMappingsColumnsChooseTable' };
        }
        var key = table.toLowerCase();
        if (!Object.prototype.hasOwnProperty.call(columnCache, key)) {
          ensureColumns(table);
          return { items: [], emptyKey: 'redis.projection.fieldMappingsColumnsLoading' };
        }
        var columns = columnCache[key];
        if (!Array.isArray(columns) || !columns.length) {
          return { items: [], emptyKey: 'redis.projection.fieldMappingsColumnsEmpty' };
        }
        var matches = columns.filter(function (col) {
          return matchesQuery(col, sourceInput.value || '');
        });
        return {
          items: matches,
          emptyKey: 'redis.projection.fieldMappingsColumnsNoMatch'
        };
      },
      choose: function (value) {
        sourceInput.value = value;
        sourcePicker.hide();
        targetInput.focus();
      }
    });

    var tablePicker = bindPicker(tableInput, tablePanel, {
      render: function () {
        if (!tableNames.length) {
          return { items: [], emptyKey: 'redis.projection.fieldMappingsTablesEmpty' };
        }
        var matches = tableNames.filter(function (name) {
          return matchesQuery(name, tableInput.value);
        });
        return {
          items: matches,
          emptyKey: 'redis.projection.fieldMappingsTablesNoMatch'
        };
      },
      choose: function (value) {
        var previous = currentTableValue();
        tableInput.value = value;
        tablePicker.hide();
        if (previous.toLowerCase() !== value.toLowerCase()) {
          sourceInput.value = '';
          sourcePicker.hide();
        }
        ensureColumns(value);
        sourceInput.focus();
      }
    });
    tableInput.addEventListener('change', function () {
      if (currentTableValue()) { ensureColumns(currentTableValue()); }
      if (sourcePicker.isOpen()) { sourcePicker.repaint(); }
    });

    function commitMapping(table, source, target) {
      var existingTable = findKey(data, table);
      var tableKey = existingTable || table;
      if (!data[tableKey]) { data[tableKey] = {}; }
      var existingSource = findKey(data[tableKey], source);
      if (existingSource) {
        if (data[tableKey][existingSource] !== target) {
          showError('error.project.redis.fieldMapping.conflict');
          return;
        }
      } else {
        var conflict = Object.keys(data[tableKey]).some(function (key) {
          return data[tableKey][key].toLowerCase() === target.toLowerCase();
        });
        if (conflict) {
          showError('error.project.redis.fieldMapping.conflict');
          return;
        }
        data[tableKey][source] = target;
      }
      sourceInput.value = '';
      targetInput.value = '';
      commit();
      sourceInput.focus();
    }

    var adding = false;
    function addMapping() {
      if (adding) { return; }
      clearError();
      var table = currentTableValue();
      var source = (sourceInput.value || '').trim();
      var target = (targetInput.value || '').trim();
      if (!table || !source || !target
          || !/^[A-Za-z_$][A-Za-z0-9_$]{0,127}$/.test(target)) {
        showError('error.project.redis.fieldMapping.invalid');
        return;
      }
      if (mqSource || !columnsUrl) {
        commitMapping(table, source, target);
        return;
      }
      adding = true;
      addBtn.disabled = true;
      ensureColumns(table).then(function (columns) {
        adding = false;
        addBtn.disabled = false;
        if (Array.isArray(columns)) {
          var match = null;
          for (var i = 0; i < columns.length; i++) {
            if (String(columns[i]).toLowerCase() === source.toLowerCase()) {
              match = String(columns[i]);
              break;
            }
          }
          if (!match) {
            showError('error.project.redis.fieldMapping.unknownColumn');
            sourceInput.focus();
            return;
          }
          source = match;
        }
        commitMapping(table, source, target);
      });
    }

    addBtn.addEventListener('click', addMapping);
    [tableInput, sourceInput, targetInput].forEach(function (input) {
      input.addEventListener('keydown', function (e) {
        if (e.key === 'Enter') { e.preventDefault(); addMapping(); }
      });
    });
    rowsBody.addEventListener('click', function (e) {
      var btn = e.target && e.target.closest
          ? e.target.closest('[data-role="redis-mapping-remove"]') : null;
      if (!btn) { return; }
      var table = btn.getAttribute('data-table');
      var source = btn.getAttribute('data-source');
      var tableKey = findKey(data, table);
      var sourceKey = tableKey ? findKey(data[tableKey], source) : null;
      if (tableKey && sourceKey) {
        delete data[tableKey][sourceKey];
        commit();
      }
    });
    render();
  }

  /* ─── 注册到 window.Jync，供后续拆分文件与 app-init.js 引用 ─── */
  Jync.STALE_CONFIG_REFUSAL = STALE_CONFIG_REFUSAL;
  Jync.bindActionButton = bindActionButton;
  Jync.bindTableReload = bindTableReload;
  Jync.bindRedisRebuild = bindRedisRebuild;
  Jync.configForm = configForm;
  Jync.configDirty = configDirty;
  Jync.markConfigDirty = markConfigDirty;
  Jync.initConfigDirtyTracking = initConfigDirtyTracking;
  Jync.setDirtyBadge = setDirtyBadge;
  Jync.CONFIG_RUN_ACTION = CONFIG_RUN_ACTION;
  Jync.configActionBlocked = configActionBlocked;
  Jync.saveConfigThen = saveConfigThen;
  Jync.postConfigForm = postConfigForm;
  Jync.applySavedConfig = applySavedConfig;
  Jync.reorderPickers = reorderPickers;
  Jync.isPicked = isPicked;
  Jync.normalizeSavedMappings = normalizeSavedMappings;
  Jync.applyNoSyncWork = applyNoSyncWork;
  Jync.saveConfigAjax = saveConfigAjax;
  Jync.bindTlsUpload = bindTlsUpload;
  Jync.bindConfigSave = bindConfigSave;
  Jync.CONFIG_DISABLE_ON_NO_WORK = CONFIG_DISABLE_ON_NO_WORK;
  Jync.showDirtyChoice = showDirtyChoice;
  Jync.bindConnectionTest = bindConnectionTest;
  Jync.bindPicker = bindPicker;
  Jync.bindDriverDiscovery = bindDriverDiscovery;
  Jync.syncMinerSection = syncMinerSection;
  Jync.syncMongoUriCopy = syncMongoUriCopy;
  Jync.setDriverCardState = setDriverCardState;
  Jync.bindVendorDriverToggle = bindVendorDriverToggle;
  Jync.enhanceTypePicker = enhanceTypePicker;
  Jync.bindTypeSelect = bindTypeSelect;
  Jync.bindCursorPicker = bindCursorPicker;
  Jync.bindCursorPickerSave = bindCursorPickerSave;
  Jync.bindTaskResultTranslation = bindTaskResultTranslation;
  Jync.bindColumnRuleForm = bindColumnRuleForm;
  Jync.bindColumnRuleFilter = bindColumnRuleFilter;
  Jync.bindTargetPicker = bindTargetPicker;
  Jync.bindCursorPriority = bindCursorPriority;
  Jync.bindExternalScopeBackfill = bindExternalScopeBackfill;
  Jync.bindExternalBaselineReverify = bindExternalBaselineReverify;
  Jync.bindCopyText = bindCopyText;
  Jync.bindRedisFieldMappings = bindRedisFieldMappings;
  Jync.LOG_CDC_STRATEGIES = LOG_CDC_STRATEGIES;
  Jync.isLogCdcStrategy = isLogCdcStrategy;
})();
