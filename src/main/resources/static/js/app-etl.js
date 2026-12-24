/* ==========================================================================
   ETL 页交互：行数核对、预检、数据预览、批量校验、表单联动。
   app.js 拆分文件之一：顶部从 window.Jync 取用前序文件的助手，
   文件末尾把自己的顶层名字注册回 Jync。代码本体为原样搬运。
   纯原生 JS(ES5)，不依赖任何框架，全部本地资源。
   ========================================================================== */
(function () {
  'use strict';

  var Jync = window.Jync;
  var JyncDialog = Jync.JyncDialog;
  var el = Jync.el;
  var getJson = Jync.getJson;
  var iconHref = Jync.iconHref;
  var postJson = Jync.postJson;
  var setModalOpen = Jync.setModalOpen;
  var t = Jync.t;
  var textBlock = Jync.textBlock;
  var toast = Jync.toast;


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
    var perRowSeq = 0;
    var activeJobUrl = null;
    var activeJobRow = null;
    var rowCountConfirmPending = false;
    var batchScope = null;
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
        b.innerHTML = '<svg class="ico" aria-hidden="true"><use href="'
            + iconHref(prev ? 'chevron-left' : 'chevron-right') + '"/></svg>';        b.addEventListener('click', function () {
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
        var estimateToken = runId;
        var url = btn.dataset.action + '?table=' + encodeURIComponent(table)
            + '&mode=estimate';
        return getJson(url).then(function (payload) {
          if (estimateToken !== runId) { return; }
          if (!payload.success) {
            fail(row, payload.message || '');
            return;
          }
          apply(row, payload.rowCount || {});
        }).catch(function () {
          if (estimateToken === runId) {
            fail(row, 'error.unexpected');
          }
        });
      }

      // Exact COUNT(*) runs out of band: a very large table can take minutes, so the browser
      // must not hold the request open. The job is polled until it finishes or fails.
      var jobBase = btn.dataset.action.replace(/\/row-count$/, '/row-count-job');
      var token = runId;
      return postJson(jobBase + '?table=' + encodeURIComponent(table)).then(function (payload) {
        if (!payload.success || !payload.jobId) {
          if (token === runId) {
            fail(row, payload.message || 'error.unexpected');
          }
          return;
        }
        var jobUrl = jobBase + '/' + payload.jobId;
        if (token !== runId) {
          // Stopped/closed while the start request was in flight: cancel the server job
          // instead of polling and overwriting the row's cancelled state.
          postJson(jobUrl + '/cancel').catch(function () {});
          return;
        }
        activeJobUrl = jobUrl;
        activeJobRow = row;
        return pollJob(row, jobUrl, token).then(function () {
          if (activeJobUrl === jobUrl && token === runId) {
            activeJobUrl = null;
            activeJobRow = null;
          }
        });
      }).catch(function () {
        if (token === runId) { fail(row, 'error.unexpected'); }
      });
    }

    function pollJob(row, url, token) {
      if (token !== runId || activeJobUrl !== url) { return Promise.resolve(); }
      return getJson(url).then(function (payload) {
        if (token !== runId || activeJobUrl !== url) { return; }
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
          return pollJob(row, url, token);
        });
      }).catch(function () {
        if (token !== runId || activeJobUrl !== url) { return; }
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
      var checked = consistent + mismatch + failed + estimated + cancelled;
      if (summary) {
        var text = (modal.dataset.summary || '')
            .replace('{0}', checked)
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
      } else if (estimated > 0) {
        badge.textContent = (modal.dataset.badgeEstimated || '').replace('{0}', estimated);
        badge.className = 'badge badge-info';
      } else if (consistent > 0) {
        badge.textContent = t('rowcount.badgeClean').replace('{0}', consistent);
        badge.className = 'badge badge-ok';
      } else {
        badge.className = 'badge is-hidden';
      }
    }

    function stop() {
      // Invalidate every in-flight poll/start first: a single-row recheck has no visible
      // stop button, but closing the modal must still stop its background polling.
      runId++;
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
      // In-flight estimate checks and exact jobs whose start request has not returned yet
      // have no activeJobUrl to mark above; clear any row still showing Checking….
      var clearedChecking = false;
      body.querySelectorAll('tr[data-result="checking"]').forEach(function (row) {
        row.dataset.result = 'cancelled';
        setCount(row, 'source-count', null);
        setCount(row, 'target-count', null);
        setCount(row, 'diff', null);
        setStatus(row, 'rowcount.cancelled', 'badge-mute');
        clearedChecking = true;
      });
      if (clearedChecking) { applyFilter(); }
      // Single-row recheck has no visible stop button, but closing the modal must still
      // release the local busy lock and re-enable its trigger.
      perRowSeq++;
      if (perRowBusy) {
        perRowBusy = false;
        if (startBtn) { startBtn.disabled = false; }
        oneButtons().forEach(function (one) { one.disabled = false; });
      }
      // 没在跑时关弹窗不该把摘要改成「已停止」。
      if (stopBtn && stopBtn.classList.contains('is-hidden')) {
        if (clearedChecking) { summarize(rows()); }
        return;
      }
      setRunning(false);
      hideProgress();
      summarize(batchScope || rows());
      batchScope = null;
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
    // Esc and the shared modal mask close without calling the explicit close listeners.
    modal.addEventListener('jync:modal-closed', stop);

    if (startBtn) {
      startBtn.addEventListener('click', function () {
        // Everything matching the filter, across pages: paging is only a display concern.
        var all = filteredRows();
        if (!all.length || rowCountConfirmPending) { return; }
        var template;
        if (estimateMode()) {
          template = btn.dataset.running === 'true'
              ? (modal.dataset.confirmRunningEstimate || '')
              : (modal.dataset.confirmEstimate || '');
        } else {
          template = btn.dataset.running === 'true'
              ? (modal.dataset.confirmRunning || '') : (modal.dataset.confirm || '');
        }
        rowCountConfirmPending = true;
        JyncDialog.confirm(template.replace('{0}', all.length), function () {
          rowCountConfirmPending = false;
          if (batchRunning || perRowBusy) { return; }
          all.forEach(reset);
          applyFilter();
          if (badge) { badge.className = 'badge is-hidden'; }
          if (summary) { summary.textContent = t('rowcount.notChecked'); }
          setRunning(true);
          batchScope = all;
          runId++;
          updateProgress(0, all.length);
          runQueue(all, 0, runId);
        }, function () {
          rowCountConfirmPending = false;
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
        var seq = ++perRowSeq;
        if (startBtn) { startBtn.disabled = true; }
        oneButtons().forEach(function (b) { b.disabled = true; });
        checkOne(row).then(function () {
          if (seq !== perRowSeq) { return; }
          perRowBusy = false;
          if (startBtn) { startBtn.disabled = false; }
          oneButtons().forEach(function (b) { b.disabled = false; });
          summarize(rows());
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
        objectCell.className = 'mono precheck-object';
        var objectTypeLabel = check.objectType
            ? t('objectType.' + check.objectType) : '';
        objectCell.textContent = check.objectName
            ? (objectTypeLabel ? objectTypeLabel + ' · ' + check.objectName
                : check.objectName)
            : objectTypeLabel;
        var messageCell = document.createElement('td');
        messageCell.className = 'precheck-message';
        var messageText = t(check.messageKey);
        if (check.detail && messageText.indexOf('{0}') >= 0) {
            var detailText = String(check.detail);
            messageText = messageText.replace(/\{0\}/g, function () {
                return detailText;
            });
        }
        messageCell.textContent = messageText;
        var detailCell = document.createElement('td');
        detailCell.className = 'small muted precheck-detail';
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
      addRow('previewCheck.detail', detail);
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
    var confirmPending = false;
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
        var columnsCell = row.querySelector('[data-role="batch-columns"]');
        if (columnsCell) { columnsCell.textContent = '—'; }
        var detailCell = row.querySelector('[data-role="batch-detail"]');
        if (detailCell) { detailCell.textContent = '—'; }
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
      if (modal.getAttribute('aria-hidden') === 'true') {
        // Closing the dialog mid-run is a stop, not a successful completion.
        stopRequested = true;
      }
      if (stopRequested || index >= runRows.length) {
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
      if (running || confirmPending) { return; }
      var scope = visibleRows();
      if (!scope.length) { return; }
      var message = format(modal.dataset.confirm, scope.length);
      confirmPending = true;
      JyncDialog.confirm(message, function () {
        confirmPending = false;
        if (running) { return; }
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
      }, function () {
        confirmPending = false;
      });
    });

    stop.addEventListener('click', function () {
      if (!running) { return; }
      stopRequested = true;
      stop.disabled = true;
    });
  }

  function bindSourceSqlFile() {
    var input = document.getElementById('sourceSqlFile');
    var textarea = document.getElementById('sourceSql');
    var openBtn = document.getElementById('sourceSqlFileBtn');
    if (!input || !textarea || !window.FileReader) { return; }
    if (openBtn) {
      openBtn.addEventListener('click', function () { input.click(); });
    }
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
    // Lower-cased names, computed once per loaded list: typing used to lower-case every
    // table name on every keystroke.
    var lowered = null;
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
      if (lowered === null) {
        lowered = tables.map(function (name) { return String(name).toLowerCase(); });
      }
      var tokens = String(input.value || '').toLowerCase().split(/\s+/).filter(Boolean);
      var matches = tables.filter(function (name, index) {
        var lower = lowered[index];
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
        // One fragment: thousands of matches otherwise force a layout per appended button.
        var fragment = document.createDocumentFragment();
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
          fragment.appendChild(option);
          options.push(name);
        });
        panel.appendChild(fragment);
      }
      panel.hidden = false;
      input.setAttribute('aria-expanded', 'true');
    }

    function load(id) {
      tables = null;
      lowered = null;
      hidePanel();
      if (!id) { say(''); return; }
      if (cache[id]) {
        tables = cache[id];
        lowered = null;
        say(tables.length ? loadedLabel(tables.length) : text.empty);
        return;
      }
      say(text.loading);
      getJson(url + '/' + encodeURIComponent(id) + '/tables').then(function (payload) {
        // 连接在请求返回前又换了：这份清单已经和下拉框对不上，丢弃。
        if (currentTargetId() !== id) { return; }
        if (!payload || !payload.success) { say(text.failed); return; }
        tables = payload.tables || [];
        lowered = null;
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
    if (kindField) {
      kindField.querySelectorAll('input[name="targetKind"]').forEach(function (radio) {
        radio.addEventListener('change', function () {
          if (kafkaSelected()) {
            tables = null;
            lowered = null;
            hidePanel();
            say('');
          } else if (currentTargetId()) {
            load(currentTargetId());
          }
        });
      });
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

  /* ETL 内置变量弹窗：三页表格（日期时间 / 月年 / 任务运行与时间戳），
     只切换显示页，不重新请求服务端。沿用通用弹窗的打开/关闭机制。 */
  function bindEtlVariablesModal() {
    var modal = document.getElementById('etl-vars-modal');
    if (!modal || modal.getAttribute('data-vars-bound') === '1') { return; }
    modal.setAttribute('data-vars-bound', '1');
    var pages = modal.querySelectorAll('[data-vars-page-index]');
    var pageButtons = modal.querySelectorAll('[data-vars-page-button]');
    var prev = modal.querySelector('[data-role="etl-vars-prev"]');
    var next = modal.querySelector('[data-role="etl-vars-next"]');
    var label = modal.querySelector('[data-role="etl-vars-page-label"]');
    var template = label ? (label.getAttribute('data-template') || '') : '';
    var current = 0;
    if (!pages.length) { return; }

    function show(index) {
      current = Math.max(0, Math.min(pages.length - 1, index));
      if (pages[0].parentNode) { pages[0].parentNode.scrollTop = 0; }
      Array.prototype.forEach.call(pages, function (page, i) {
        page.hidden = i !== current;
      });
      Array.prototype.forEach.call(pageButtons, function (button, i) {
        var active = i === current;
        button.classList.toggle('is-current', active);
        button.disabled = active;
        if (active) { button.setAttribute('aria-current', 'page'); }
        else { button.removeAttribute('aria-current'); }
      });
      if (prev) { prev.disabled = current === 0; }
      if (next) { next.disabled = current === pages.length - 1; }
      if (label && template) {
        label.textContent = template.replace('{0}', String(current + 1))
            .replace('{1}', String(pages.length));
      }
    }

    Array.prototype.forEach.call(pageButtons, function (button, i) {
      button.addEventListener('click', function () { show(i); });
    });
    if (prev) { prev.addEventListener('click', function () { show(current - 1); }); }
    if (next) { next.addEventListener('click', function () { show(current + 1); }); }
    document.querySelectorAll('[data-open-modal="etl-vars-modal"]').forEach(function (opener) {
      opener.addEventListener('click', function () { show(0); });
    });
    show(0);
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

  /* 批次的表/视图选择器：源连接选好后读一次清单，在弹窗里渲染成 name="tables" 的复选框。
     新建页跟着源下拉走；编辑页的源已锁定，由 data-source-id 提供。批次内已有的目标表禁用
     并标注；视图带类型标记。上千个对象时只渲染前 200 个匹配项，其余可筛选或“加载更多”，
     已勾选状态在筛选/换页后保留。读取失败只提示，不拦表单。 */

  function bindBatchTablePicker(root) {
    var list = root.querySelector('[data-role="batch-table-list"]');
    var status = root.querySelector('[data-role="batch-table-status"]');
    var toolbar = root.querySelector('[data-role="batch-table-toolbar"]');
    var filter = root.querySelector('[data-role="batch-table-filter"]');
    var selectAll = root.querySelector('[data-role="batch-select-all"]');
    var typeTabs = root.querySelectorAll('[data-role="batch-table-type-tab"]');
    var countEl = root.querySelector('[data-role="batch-table-count"]');
    var hiddenInputs = root.querySelector('[data-role="batch-table-selected-inputs"]');
    var summary = document.querySelector('[data-role="batch-table-summary"]');
    var sourceSelect = document.getElementById('sourceDbId');
    if (!list || !status) { return; }

    var base = (root.getAttribute('data-base') || '').replace(/\/$/, '');
    var fixedSource = root.getAttribute('data-source-id') || '';
    var existing = split(root.getAttribute('data-existing'));
    var selectedMap = {};
    split(root.getAttribute('data-selected')).forEach(function (name) {
      selectedMap[name] = true;
    });
    var cache = {};   // 源 id → [{name, type}] 数组
    var currentObjects = [];
    var activeType = 'ALL';
    var limit = 200;
    var RENDER_LIMIT = 200;
    var modal = root.closest('.modal');
    var baseline = copyMap(selectedMap);

    function copyMap(source) {
      var copy = {};
      Object.keys(source).forEach(function (key) { copy[key] = true; });
      return copy;
    }

    function split(value) {
      return String(value || '').split(',').map(function (item) {
        return item.trim();
      }).filter(Boolean);
    }

    function say(text) { status.textContent = text; }

    function sourceId() {
      return fixedSource || (sourceSelect ? sourceSelect.value : '');
    }

    function selectedCount() {
      return Object.keys(selectedMap).length;
    }

    function syncHiddenInputs() {
      if (!hiddenInputs) { return; }
      hiddenInputs.innerHTML = '';
      Object.keys(selectedMap).forEach(function (name) {
        var input = document.createElement('input');
        input.type = 'hidden';
        input.name = 'tables';
        input.value = name;
        hiddenInputs.appendChild(input);
      });
    }

    function updateSummary() {
      var count = selectedCount();
      if (summary) {
        summary.textContent = count
            ? t('etl.batch.selectedCount').replace('{0}', String(count))
            : t('etl.batch.noneSelected');
      }
      var confirm = modal ? modal.querySelector('[data-role="batch-table-confirm"]') : null;
      if (confirm) { confirm.disabled = count === 0; }
      var submit = modal ? modal.querySelector('.modal-actions button[type="submit"]') : null;
      if (submit) { submit.disabled = count === 0; }
      syncHiddenInputs();
    }

    function objectsOf(payload) {
      if (payload && Array.isArray(payload.objects) && payload.objects.length) {
        return payload.objects.map(function (item) {
          return { name: String(item.name), type: String(item.type || 'TABLE') };
        });
      }
      // 旧响应或测试替身只有 tables：按普通表处理。
      return ((payload && payload.tables) || []).map(function (name) {
        return { name: String(name), type: 'TABLE' };
      });
    }

    function filteredObjects() {
      var tokens = filter
          ? String(filter.value || '').toLowerCase().split(/\s+/).filter(Boolean)
          : [];
      return currentObjects.filter(function (item) {
        if (activeType !== 'ALL' && item.type !== activeType) { return false; }
        var name = item.name.toLowerCase();
        return tokens.every(function (token) { return name.indexOf(token) >= 0; });
      });
    }

    function updateCount(shown) {
      if (!countEl) { return; }
      countEl.textContent = t('etl.batch.objectCount').replace('{0}', String(shown));
    }

    function renderList() {
      list.innerHTML = '';
      if (!currentObjects.length) {
        list.textContent = t('etl.batch.noTables');
        toolbar.hidden = true;
        updateCount(0);
        updateSummary();
        return;
      }
      toolbar.hidden = false;
      var matches = filteredObjects();
      updateCount(matches.length);
      if (!matches.length) {
        list.textContent = t('etl.batch.noMatch');
        updateSummary();
        return;
      }
      var slice = matches.slice(0, limit);
      var fragment = document.createDocumentFragment();
      slice.forEach(function (item) {
        var name = item.name;
        var isView = item.type === 'VIEW';
        var label = document.createElement('label');
        label.className = 'batch-table-option';
        label.setAttribute('data-name', String(name).toLowerCase());
        if (isView) { label.title = t('etl.batch.viewNote'); }
        var box = document.createElement('input');
        box.type = 'checkbox';
        box.value = name;
        box.checked = !!selectedMap[name];
        if (existing.indexOf(name) >= 0) {
          box.disabled = true;
          label.classList.add('is-disabled');
        }
        box.addEventListener('change', function () {
          if (box.checked) {
            selectedMap[name] = true;
          } else {
            delete selectedMap[name];
          }
          updateSummary();
        });
        label.appendChild(box);
        var caption = document.createElement('span');
        caption.textContent = name;
        label.appendChild(caption);
        if (isView) {
          var viewBadge = document.createElement('span');
          viewBadge.className = 'chip small';
          viewBadge.textContent = t('etl.batch.viewBadge');
          label.appendChild(viewBadge);
        }
        if (existing.indexOf(name) >= 0) {
          var note = document.createElement('span');
          note.className = 'small muted';
          note.textContent = t('etl.batch.existingTables');
          label.appendChild(note);
        }
        fragment.appendChild(label);
      });
      list.appendChild(fragment);
      if (matches.length > slice.length) {
        var more = document.createElement('button');
        more.type = 'button';
        more.className = 'btn btn-ghost btn-sm';
        more.style.marginTop = '6px';
        more.textContent = t('etl.batch.showMore').replace('{0}', String(matches.length - slice.length));
        more.addEventListener('click', function () {
          limit += RENDER_LIMIT;
          renderList();
        });
        list.appendChild(more);
      }
      updateSummary();
    }

    function load(id) {
      list.innerHTML = '';
      toolbar.hidden = true;
      if (!id) {
        currentObjects = [];
        updateCount(0);
        say(t('etl.batch.selectSourceFirst'));
        updateSummary();
        return;
      }
      if (cache[id]) {
        currentObjects = cache[id];
        limit = RENDER_LIMIT;
        renderList();
        say('');
        return;
      }
      currentObjects = [];
      updateCount(0);
      say(t('etl.batch.tablesLoading'));
      getJson(base + '/' + encodeURIComponent(id) + '/tables').then(function (payload) {
        // 源在请求返回前又换了：这份清单已经和下拉框对不上，丢弃。
        if (sourceId() !== id) { return; }
        if (!payload || !payload.success) {
          updateCount(0);
          say(t('etl.batch.tablesFailed'));
          return;
        }
        cache[id] = objectsOf(payload);
        currentObjects = cache[id];
        limit = RENDER_LIMIT;
        renderList();
        say('');
      }).catch(function () {
        if (sourceId() === id) {
          updateCount(0);
          say(t('etl.batch.tablesFailed'));
        }
      });
    }

    if (filter) {
      filter.addEventListener('input', function () {
        limit = RENDER_LIMIT;
        renderList();
      });
      filter.addEventListener('keydown', function (event) {
        // Enter in the search box must not submit the surrounding create/add form.
        if (event.key === 'Enter') { event.preventDefault(); }
      });
    }

    typeTabs.forEach(function (tab) {
      tab.addEventListener('click', function () {
        activeType = tab.getAttribute('data-type') || 'ALL';
        typeTabs.forEach(function (other) {
          other.classList.toggle('is-active', other === tab);
        });
        limit = RENDER_LIMIT;
        renderList();
      });
    });

    if (selectAll) {
      selectAll.addEventListener('click', function () {
        filteredObjects().forEach(function (item) {
          if (existing.indexOf(item.name) < 0) {
            selectedMap[item.name] = true;
          }
        });
        renderList();
      });
    }

    if (!fixedSource && sourceSelect) {
      sourceSelect.addEventListener('change', function () {
        // 换源后旧源勾选项不再属于本表单，清空避免提交不存在的对象名。
        selectedMap = {};
        baseline = copyMap(selectedMap);
        if (filter) { filter.value = ''; }
        limit = RENDER_LIMIT;
        updateSummary();
        load(sourceSelect.value);
      });
    }
    // 打开时记录基线；取消/关闭恢复，确认（新建页）提交当前选择。
    document.querySelectorAll('[data-open-modal="batch-table-picker-modal"]').forEach(function (btn) {
      btn.addEventListener('click', function () {
        baseline = copyMap(selectedMap);
      });
    });
    var confirmBtn = modal ? modal.querySelector('[data-role="batch-table-confirm"]') : null;
    if (confirmBtn) {
      confirmBtn.addEventListener('click', function () {
        baseline = copyMap(selectedMap);
        if (setModalOpen) { setModalOpen(modal.id, false); }
      });
    }
    if (modal) {
      modal.addEventListener('jync:modal-closed', function () {
        selectedMap = copyMap(baseline);
        updateSummary();
        if (currentObjects.length) { renderList(); }
      });
    }
    if (sourceId()) { load(sourceId()); }
    else if (!fixedSource) { say(t('etl.batch.selectSourceFirst')); }
    updateSummary();
  }

  /* ─── ETL 任务编辑：预检局部刷新，不整页重载、不改变滚动位置 ─── */
  function bindEtlPrecheck() {
    var form = document.getElementById('etl-task-form');
    var target = document.getElementById('etl-precheck-result');
    var modalBody = document.getElementById('etl-precheck-modal-body');
    if (!form || (!target && !modalBody)
        || form.getAttribute('data-precheck-bound') === '1') { return; }
    form.setAttribute('data-precheck-bound', '1');
    // SubmitEvent.submitter is missing in older Chromium/360 shells; remember the click
    // briefly so those browsers still run precheck instead of falling into the save action.
    var precheckBtn = document.querySelector('[data-role="etl-precheck"]');
    if (precheckBtn) {
      precheckBtn.addEventListener('click', function () {
        form.setAttribute('data-precheck-click', '1');
        window.setTimeout(function () { form.removeAttribute('data-precheck-click'); }, 0);
      });
    }
    form.addEventListener('submit', function (e) {
      var submitter = e.submitter;
      var isPrecheck = submitter
          ? submitter.getAttribute('data-role') === 'etl-precheck'
          : form.getAttribute('data-precheck-click') === '1';
      form.removeAttribute('data-precheck-click');
      if (!isPrecheck) { return; }
      if (e.defaultPrevented) { return; }
      e.preventDefault();
      if (form.getAttribute('data-precheck-pending') === '1') { return; }
      form.setAttribute('data-precheck-pending', '1');
      var activeBtn = submitter || precheckBtn;
      var action = (activeBtn && activeBtn.getAttribute('formaction'))
              || form.getAttribute('action');
      var body = new FormData(form);
      var wasDisabled = activeBtn ? activeBtn.disabled : false;
      if (activeBtn) {
        activeBtn.disabled = true;
        activeBtn.setAttribute('aria-busy', 'true');
      }
      function restore() {
        form.removeAttribute('data-precheck-pending');
        if (activeBtn) {
          activeBtn.disabled = wasDisabled;
          activeBtn.removeAttribute('aria-busy');
        }
      }
      fetch(action, {
        method: 'POST',
        body: body,
        credentials: 'same-origin',
        headers: { 'Accept': 'text/html' }
      }).then(function (response) {
        if (!response.ok) { throw new Error('HTTP ' + response.status); }
        return response.text();
      }).then(function (html) {
        var freshDoc = new DOMParser().parseFromString(html, 'text/html');
        var fresh = freshDoc.getElementById('etl-precheck-result');
        if (!fresh) {
          // Session expired / unexpected page: fall back to a normal navigation.
          window.location.reload();
          return;
        }
        restore();
        if (modalBody) {
          modalBody.innerHTML = fresh.innerHTML;
          setModalOpen('etl-precheck-modal', true);
        } else if (target) {
          // No modal (older markup): keep the original inline refresh.
          target.innerHTML = fresh.innerHTML;
        }
        if (window.JyncShowFlashAlerts) { window.JyncShowFlashAlerts(freshDoc); }
      }).catch(function () {
        restore();
        if (JyncDialog && JyncDialog.alert) {
          JyncDialog.alert(t('precheck.error'), 'danger');
        }
      });
    });
  }

  /* ─── 注册到 window.Jync，供后续拆分文件与 app-init.js 引用 ─── */
  Jync.bindEtlPrecheck = bindEtlPrecheck;
  Jync.bindRowCount = bindRowCount;
  Jync.bindPrecheck = bindPrecheck;
  Jync.bindTablePreview = bindTablePreview;
  Jync.bindPreviewSide = bindPreviewSide;
  Jync.bindPreviewCheckTab = bindPreviewCheckTab;
  Jync.setPreviewTabActive = setPreviewTabActive;
  Jync.loadPreview = loadPreview;
  Jync.loadPreviewCheck = loadPreviewCheck;
  Jync.renderPreviewCheck = renderPreviewCheck;
  Jync.renderPreview = renderPreview;
  Jync.copyPreviewCell = copyPreviewCell;
  Jync.bindPreviewCellCopy = bindPreviewCellCopy;
  Jync.bindBatchCheck = bindBatchCheck;
  Jync.bindSourceSqlFile = bindSourceSqlFile;
  Jync.bindTargetTablePicker = bindTargetTablePicker;
  Jync.bindEtlSourceKind = bindEtlSourceKind;
  Jync.bindEtlWriteMode = bindEtlWriteMode;
  Jync.bindEtlVariablesModal = bindEtlVariablesModal;
  Jync.bindBatchWriteMode = bindBatchWriteMode;
  Jync.bindBatchTablePicker = bindBatchTablePicker;
})();
