/* ==========================================================================
   初始化：DOMContentLoaded 统一挂接，组装 window.JyncUI。
   app.js 拆分文件之一：必须在所有域文件之后加载。
   纯原生 JS(ES5)，不依赖任何框架，全部本地资源。
   ========================================================================== */
(function () {
  'use strict';

  var Jync = window.Jync;
  var JyncDialog = Jync.JyncDialog;
  var bindActionButton = Jync.bindActionButton;
  var bindActivityChart = Jync.bindActivityChart;
  var bindActivityFeed = Jync.bindActivityFeed;
  var bindAiDraft = Jync.bindAiDraft;
  var bindArtifactDismiss = Jync.bindArtifactDismiss;
  var bindBatchCheck = Jync.bindBatchCheck;
  var bindBatchTablePicker = Jync.bindBatchTablePicker;
  var bindBatchWriteMode = Jync.bindBatchWriteMode;
  var bindCardRefresh = Jync.bindCardRefresh;
  var bindCdcRefresh = Jync.bindCdcRefresh;
  var bindColumnRuleFilter = Jync.bindColumnRuleFilter;
  var bindColumnRuleForm = Jync.bindColumnRuleForm;
  var bindConfigSave = Jync.bindConfigSave;
  var bindConnectionTest = Jync.bindConnectionTest;
  var bindCursorPicker = Jync.bindCursorPicker;
  var bindCursorPickerSave = Jync.bindCursorPickerSave;
  var bindCursorPriority = Jync.bindCursorPriority;
  var bindDatabaseHealth = Jync.bindDatabaseHealth;
  var bindDefaultPwDismiss = Jync.bindDefaultPwDismiss;
  var bindDonate = Jync.bindDonate;
  var bindDriverDiscovery = Jync.bindDriverDiscovery;
  var bindErrorDetailTips = Jync.bindErrorDetailTips;
  var bindEtlPrecheck = Jync.bindEtlPrecheck;
  var bindEtlSourceKind = Jync.bindEtlSourceKind;
  var bindEtlWriteMode = Jync.bindEtlWriteMode;
  var bindEtlVariablesModal = Jync.bindEtlVariablesModal;
  var bindExternalBaselineReverify = Jync.bindExternalBaselineReverify;
  var bindCopyText = Jync.bindCopyText;
  var bindExternalScopeBackfill = Jync.bindExternalScopeBackfill;
  var bindFanoutStatusRefresh = Jync.bindFanoutStatusRefresh;
  var bindFanoutTable = Jync.bindFanoutTable;
  var bindFullLoadRefresh = Jync.bindFullLoadRefresh;
  var bindGaugeTopProcesses = Jync.bindGaugeTopProcesses;
  var bindGenericModals = Jync.bindGenericModals;
  var bindInstantTips = Jync.bindInstantTips;
  var bindLiveStats = Jync.bindLiveStats;
  var bindLogPurge = Jync.bindLogPurge;
  var bindLogRefresh = Jync.bindLogRefresh;
  var bindNavToggle = Jync.bindNavToggle;
  var bindNavUpdateBadge = Jync.bindNavUpdateBadge;
  var bindPager = Jync.bindPager;
  var bindPasswordToggle = Jync.bindPasswordToggle;
  var bindPicker = Jync.bindPicker;
  var bindPrecheck = Jync.bindPrecheck;
  var bindPreviewCellCopy = Jync.bindPreviewCellCopy;
  var bindPreviewCheckTab = Jync.bindPreviewCheckTab;
  var bindPreviewSide = Jync.bindPreviewSide;
  var bindProgressFilter = Jync.bindProgressFilter;
  var bindProtocolSelect = Jync.bindProtocolSelect;
  var bindRangeDatePickers = Jync.bindRangeDatePickers;
  var bindRedisFieldMappings = Jync.bindRedisFieldMappings;
  var bindRedisRebuild = Jync.bindRedisRebuild;
  var bindResourceRefresh = Jync.bindResourceRefresh;
  var bindRowCount = Jync.bindRowCount;
  var bindSourceSqlFile = Jync.bindSourceSqlFile;
  var bindTablePreview = Jync.bindTablePreview;
  var bindTableReload = Jync.bindTableReload;
  var bindTargetPicker = Jync.bindTargetPicker;
  var bindTargetTablePicker = Jync.bindTargetTablePicker;
  var bindTaskResultTranslation = Jync.bindTaskResultTranslation;
  var bindTlsUpload = Jync.bindTlsUpload;
  var bindTypeSelect = Jync.bindTypeSelect;
  var bindUpdatePrompt = Jync.bindUpdatePrompt;
  var bindUpgrade = Jync.bindUpgrade;
  var bindUserMenu = Jync.bindUserMenu;
  var bindValidateSql = Jync.bindValidateSql;
  var bindVendorDriverToggle = Jync.bindVendorDriverToggle;
  var el = Jync.el;
  var extractSqlPrefix = Jync.extractSqlPrefix;
  var icon = Jync.icon;
  var iconHtml = Jync.iconHtml;
  var initConfigDirtyTracking = Jync.initConfigDirtyTracking;
  var isLogCdcStrategy = Jync.isLogCdcStrategy;
  var markConfigDirty = Jync.markConfigDirty;
  var readSse = Jync.readSse;
  var t = Jync.t;
  var toast = Jync.toast;

  /* ─── 初始化 ────────────────────────────────────────────── */

  document.addEventListener('DOMContentLoaded', function () {
    // Domain scripts (app-project / app-etl / app-live / app-dashboard) are loaded only on
    // pages that declare them in layout.html, so their binders can be undefined here.
    function eachBind(selector, binder) {
      if (typeof binder !== 'function') { return; }
      document.querySelectorAll(selector).forEach(binder);
    }
    function callBind(binder, arg) {
      if (typeof binder === 'function') { return binder(arg); }
      return undefined;
    }

    eachBind('[data-role="api-btn"]', bindActionButton);
    eachBind('[data-role="redis-rebuild"]', bindRedisRebuild);
    eachBind('[data-role="test-conn"]', bindConnectionTest);
    eachBind('[data-role="picker"]', bindPicker);
    eachBind('[data-role="find-drivers"]', bindDriverDiscovery);
    var driverCardEl = document.getElementById('jar-card');
    if (driverCardEl) callBind(bindVendorDriverToggle, driverCardEl);
    eachBind('[data-role="type-select"]', bindTypeSelect);
    eachBind('[data-role="protocol-select"]', bindProtocolSelect);
    eachBind('[data-role="ai-draft"]', bindAiDraft);
    eachBind('[data-role="validate-sql"]', bindValidateSql);
    eachBind('[data-role="nav-toggle"]', bindNavToggle);
    eachBind('[data-role="toggle-password"]', bindPasswordToggle);
    eachBind('[data-role="cursor-open"]', bindCursorPicker);
    callBind(bindCursorPickerSave);
    callBind(bindTaskResultTranslation);
    eachBind('[data-role="column-rule-form"]', bindColumnRuleForm);
    eachBind('[data-role="column-rule-table"]', bindColumnRuleFilter);
    eachBind('[data-role="redis-mapping-modal"]', bindRedisFieldMappings);
    eachBind('[data-role="cursor-priority-open"]', bindCursorPriority);
    eachBind('[data-role="target-picker"]', bindTargetPicker);
    eachBind('.fanout-card', bindFanoutTable);
    eachBind('[data-role="row-count-open"]', bindRowCount);
    eachBind('[data-role="precheck-open"]', bindPrecheck);
    eachBind('[data-role="preview"]', bindTablePreview);
    eachBind('[data-role="preview-side"]', bindPreviewSide);
    eachBind('[data-role="preview-check-tab"]', bindPreviewCheckTab);
    eachBind('[data-role="table-reload"]', bindTableReload);
    eachBind('[data-role="dismiss-default-pw"]', bindDefaultPwDismiss);
    eachBind('[data-role="log-refresh"]', bindLogRefresh);
    eachBind('[data-role="pager"]', bindPager);
    callBind(bindCdcRefresh);
    callBind(bindExternalScopeBackfill);
    callBind(bindExternalBaselineReverify);
    callBind(bindCopyText);
    callBind(bindBatchCheck);
    callBind(bindPreviewCellCopy);
    callBind(bindFullLoadRefresh, callBind(bindProgressFilter));
    callBind(bindFanoutStatusRefresh);
    callBind(bindResourceRefresh);
    callBind(bindGaugeTopProcesses);
    callBind(bindLiveStats);
    callBind(bindActivityChart);
    callBind(bindActivityFeed);
    bindDatabaseHealth();
    bindDonate();
    bindGenericModals();
    callBind(bindLogPurge);
    callBind(bindRangeDatePickers);
    bindNavUpdateBadge();
    bindUpdatePrompt();
    bindArtifactDismiss();
    callBind(bindUpgrade);
    bindUserMenu();
    callBind(bindSourceSqlFile);
    callBind(bindEtlPrecheck);
    callBind(bindEtlSourceKind);
    callBind(bindEtlWriteMode);
    callBind(bindEtlVariablesModal);
    callBind(bindBatchWriteMode);
    eachBind('[data-role="target-table"]', bindTargetTablePicker);
    eachBind('[data-batch-tables]', bindBatchTablePicker);
    bindInstantTips();
    bindErrorDetailTips();
    callBind(initConfigDirtyTracking);
    callBind(bindConfigSave);
    eachBind('[data-tls-upload]', bindTlsUpload);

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
          'main.shell > .alert-ok[data-auto-dismiss], main.shell > .alert-danger:not([data-flash-keep])'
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
        // 套用安全基线等「确认后保存」的表单同样走局部保存，而不是整页跳转。
        if (form.matches && form.matches('form[data-ajax-save]')) {
          submitAjax(form, null);
          return;
        }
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

    // 原生表单提交（非 AJAX、无二次确认）：按下后立即把提交按钮置灰。
    // 服务端处理慢时（按日期删日志、删账号要走完整个请求才有 302），页面在跳转
    // 之前没有任何变化，用户会认为「点了没反应」并去刷新。置灰是最廉价、最直接
    // 的「已收到」反馈；按钮都没有 name，禁用不会改变提交内容。
    document.addEventListener('submit', function (e) {
      var form = e.target;
      if (!form || !form.matches || !form.matches('form[method="post"]')) { return; }
      // 上面两个监听器已经接管（确认框 / ETL 片段提交）的表单不走原生提交。
      if (e.defaultPrevented) { return; }
      // 下载型表单（POST 直接回附件）不导航，页面留在原地；置灰后没有新文档
      // 来恢复按钮，用户就再也导出不了。这类表单在模板里显式标 data-download。
      if (form.hasAttribute('data-download')) { return; }
      var btn = e.submitter || defaultSubmitter(form);
      if (btn && !btn.disabled) {
        btn.disabled = true;
        form.setAttribute('aria-busy', 'true');
        // 兜底：万一响应不导航（下载之外的未知 204/附件、被扩展拦下），不能让
        // 按钮永久点不动。正常导航会连同定时器一起丢弃，只有留在本页时才会
        // 走回来，把按钮恢复；这比重载页面才能再操作温和得多。
        // 60s：慢请求（一次建上千任务、批量导入）可能仍在途，过早恢复会被当成
        // 「没反应」再点一次，发出第二个并发 POST。
        window.setTimeout(function () {
          if (btn.disabled) {
            btn.disabled = false;
            form.removeAttribute('aria-busy');
          }
        }, 60000);
      }
    });

    // 局部保存（页签页）：标记 data-ajax-save 的表单提交后只替换 <main> 内容，
    // 保留滚动位置、导航与页签；服务端仍是同一条 Thymeleaf 渲染路径（响应是整页
    // HTML），客户端只取 main.shell 并重新执行其中的内联脚本（页签、自适应高度）。
    // 失败（网络/5xx/登录页）时恢复按钮并弹错误，不整页刷新。
    function rerunInlineScripts() {
      // The page's own scripts render at the END OF <body> (layout separates content from
      // scripts), so replacing <main> left their listeners bound to removed nodes — the tab
      // bar opened once and then ignored every click, and the flash banner stayed inline.
      // Re-execute inline scripts; data blocks (non-JS type) and scripts the layout marked
      // data-no-rebind are skipped.
      Array.prototype.slice.call(document.querySelectorAll('body script:not([src])'))
        .forEach(function (old) {
          var type = (old.getAttribute('type') || '').toLowerCase();
          if (type && type.indexOf('javascript') < 0 && type !== 'module') { return; }
          if (old.hasAttribute('data-no-rebind')) { return; }
          var fresh = document.createElement('script');
          fresh.textContent = old.textContent;
          old.parentNode.replaceChild(fresh, old);
        });
    }

    function defaultSubmitter(form) {
      // Enter-submits carry no submitter; prefer the page's save button over a
      // formaction test/auxiliary button (those must not run on an Enter in a field).
      // The save button may live outside the form and associate via form="id".
      var own = form.querySelector('button[type="submit"]:not([formaction])');
      if (own) { return own; }
      if (form.id) {
        var external = Array.prototype.slice.call(
            document.querySelectorAll('button[type="submit"]')).filter(function (btn) {
          return btn.getAttribute('form') === form.id
              && !btn.hasAttribute('formaction');
        })[0];
        if (external) { return external; }
      }
      return null;
    }

    function submitAjax(form, submitter) {
      if (form.dataset.ajaxPending === '1') { return; }
      form.dataset.ajaxPending = '1';
      submitter = submitter || defaultSubmitter(form);
      // 测试发送等按钮用 formaction 覆盖目标，必须按提交者取实际动作。
      var action = (submitter && submitter.getAttribute('formaction'))
              || form.getAttribute('action');
      if (!action) {
        form.dataset.ajaxPending = '';
        form.submit();
        return;
      }
      // 系统配置页的页签脚本重跑后默认落到 security，要回到保存时所在的那一栏。
      var activeTabBtn = document.querySelector('#sc-tabs .seg-btn.is-active');
      var activeTab = activeTabBtn ? activeTabBtn.getAttribute('data-sc-tab') : null;
      if (submitter && !submitter.disabled) {
        submitter.disabled = true;
        form.setAttribute('aria-busy', 'true');
      }
      fetch(action, {
        method: 'POST',
        body: new FormData(form),
        credentials: 'same-origin'
      }).then(function (response) {
        if (!response.ok) { throw new Error('HTTP ' + response.status); }
        return response.text();
      }).then(function (html) {
        var fresh = new DOMParser().parseFromString(html, 'text/html');
        var freshMain = fresh.querySelector('main.shell');
        var currentMain = document.querySelector('main.shell');
        // 会话过期会拿到登录页（没有 main.shell）：交给整页刷新去走安全层的跳转。
        if (!freshMain || !currentMain) { window.location.reload(); return; }
        currentMain.innerHTML = freshMain.innerHTML;
        rerunInlineScripts();
        // Element-scoped handlers bound once at load do not survive the swap.
        if (typeof bindTlsUpload === 'function') {
          document.querySelectorAll('[data-tls-upload]').forEach(bindTlsUpload);
        }
        if (activeTab) {
          var sameTab = document.querySelector('#sc-tabs [data-sc-tab="' + activeTab + '"]');
          if (sameTab) { sameTab.click(); }
        }
        if (window.JyncShowFlashAlerts) { window.JyncShowFlashAlerts(document); }
      }).catch(function () {
        form.dataset.ajaxPending = '';
        if (submitter) { submitter.disabled = false; }
        form.removeAttribute('aria-busy');
        JyncDialog.alert(t('error.unexpected'), 'danger');
      });
    }

    document.addEventListener('submit', function (e) {
      var form = e.target;
      if (!form || !form.matches || !form.matches('form[data-ajax-save]')) { return; }
      if (e.defaultPrevented) { return; }   // 确认框 / ETL 片段提交优先
      // In-flight guard: Enter in a field submits without a submitter, and the button's
      // disabled state does not stop a second submit event — one POST per form at a time.
      if (form.dataset.ajaxPending === '1') { e.preventDefault(); return; }
      e.preventDefault();
      submitAjax(form, e.submitter);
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
        if (typeof markConfigDirty === 'function') { markConfigDirty(); }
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
      var isCdc = picked && typeof isLogCdcStrategy === 'function'
        && isLogCdcStrategy(picked.value);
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
      var isCdc = picked && typeof isLogCdcStrategy === 'function'
        && isLogCdcStrategy(picked.value);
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
      var isCdc = picked && typeof isLogCdcStrategy === 'function'
        && isLogCdcStrategy(picked.value);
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

    // AI 运维助手脚本按需加载：入口悬停/聚焦/触摸/点击时才拉取 support.js；会话状态
    // 里已有打开面板或进行中的回答时立即加载以恢复现场。脚本到达前发生的那次点击，
    // 在 onload 后补发一次 click，保证第一次点击就能打开面板。
    var supportRoot = document.querySelector('.support-widget');
    if (supportRoot) {
      var supportScript = supportRoot.getAttribute('data-script-src');
      var supportFab = supportRoot.querySelector('[data-role="support-toggle"]');
      var supportLoad = 'idle';
      var supportOpenOnLoad = false;
      var loadSupport = function (openAfterLoad) {
        if (supportLoad === 'ready') { return; }
        if (openAfterLoad) { supportOpenOnLoad = true; }
        if (supportLoad === 'loading' || !supportScript) { return; }
        supportLoad = 'loading';
        var script = document.createElement('script');
        script.src = supportScript;
        script.async = true;
        script.onload = function () {
          supportLoad = 'ready';
          if (supportOpenOnLoad && supportFab) {
            supportOpenOnLoad = false;
            supportFab.click();
          }
        };
        script.onerror = function () {
          supportLoad = 'idle';
          supportOpenOnLoad = false;
          if (script.parentNode) { script.parentNode.removeChild(script); }
        };
        document.head.appendChild(script);
      };
      if (supportFab) {
        ['pointerenter', 'mouseenter', 'focus', 'touchstart', 'click'].forEach(function (type) {
          supportFab.addEventListener(type, function () {
            loadSupport(type === 'click');
          }, { passive: true });
        });
      }
      var supportRestore = false;
      try {
        var savedSupport = JSON.parse(sessionStorage.getItem('jync.support') || '{}');
        supportRestore = !!(savedSupport && (savedSupport.open || savedSupport.runId));
      } catch (e) { /* 隐私模式或坏数据 */ }
      if (supportRestore) { loadSupport(false); }
    }
  });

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
