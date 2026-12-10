/* ETL 工作流画布编辑器。
 *
 * 只做三件事：拖（从左侧任务列表拖入、在画布内拖动节点）、连（输出点→输入点）、
 * 存（整图 JSON POST 到 /etl/workflows/save）。平移缩放只改 #wf-world 的 transform，
 * 节点坐标始终是世界坐标，服务端存的就是它。环检测在服务端（保存时统一校验）。
 */
(function () {
  'use strict';

  var canvas = document.getElementById('wf-canvas');
  if (!canvas) return;
  var world = document.getElementById('wf-world');
  var svg = document.getElementById('wf-edges');
  var emptyHint = document.getElementById('wf-canvas-empty');
  var saveUrl = window.wfSaveUrl || '/etl/workflows/save';
  var workflowId = window.wfWorkflowId || '';

  var initial = {};
  try { initial = JSON.parse(window.wfInitial || '{}'); } catch (e) { initial = {}; }

  var NODE_W = 190;
  var nodes = [];   // {key, taskId, x, y}
  var edges = [];   // {from, to, condition}
  var edgeCondition = 'SUCCESS'; // type applied to the next edge / edited edge
  var seq = 0;
  var view = { x: 40, y: 30, z: 1 };
  var selected = null;      // {type:'node', key} | {type:'edge', index}
  var pendingFrom = null;   // node key whose output port is armed
  var linkPreview = null;   // temporary SVG path that follows the pointer
  var linkLast = null;      // last pointer position, replayed after an edge redraw
  var linkMoved = false;    // a real drag (not a click) from the output port
  var linkStart = null;     // pointer position when the output port was pressed
  var linkDragMove = null;
  var linkHoverMove = null;
  var linkUp = null;
  var taskNames = {};
  var taskKinds = {};

  var taskScheduled = {};
  var retryInput = document.getElementById('wf-node-retry');
  var configCard = document.getElementById('wf-node-config');
  var configCondition = document.getElementById('wf-config-condition');
  var configScript = document.getElementById('wf-config-script');
  var configNotify = document.getElementById('wf-config-notify');
  var exprInput = document.getElementById('wf-node-expr');
  var scriptConn = document.getElementById('wf-node-script-conn');
  var scriptSql = document.getElementById('wf-node-script-sql');
  var notifyMsg = document.getElementById('wf-node-notify-msg');
  var notifyUrl = document.getElementById('wf-node-notify-url');
  var notifyUrlClear = document.getElementById('wf-node-notify-url-clear');
  document.querySelectorAll('#wf-palette li').forEach(function (li) {
    taskNames[li.getAttribute('data-task-id')] = li.getAttribute('data-task-name');
    taskKinds[li.getAttribute('data-task-id')] = li.getAttribute('data-task-kind');
    taskScheduled[li.getAttribute('data-task-id')] =
      li.getAttribute('data-scheduled') === 'true';
  });

  (initial.nodes || []).forEach(function (node) {
    if (node.scheduled) taskScheduled[node.taskId] = true;
    nodes.push({
      key: node.key || ('n' + (++seq)),
      kind: node.kind || 'TASK',
      taskId: node.taskId != null ? String(node.taskId) : '',
      x: Number(node.x) || 0,
      y: Number(node.y) || 0,
      retry: normalizeRetry(node.retry),
      conditionExpr: node.conditionExpr || '',
      scriptConnectionId: node.scriptConnectionId != null
        ? String(node.scriptConnectionId) : '',
      scriptSql: node.scriptSql || '',
      notifyMessage: node.notifyMessage || '',
      // 服务端只说「有没有」，不给密文；undefined 的 notifyWebhookUrl 保存时原样保留。
      notifyWebhookSet: node.notifyWebhookSet === true
    });
  });
  edges = (initial.edges || []).map(function (edge) {
    return {
      from: edge.from,
      to: edge.to,
      condition: edge.condition || 'SUCCESS'
    };
  });

  var edgeLabels = {
    SUCCESS: (window.wfLabels && window.wfLabels.edgeSuccess) || 'Success',
    FAILURE: (window.wfLabels && window.wfLabels.edgeFailure) || 'Failure',
    ALWAYS: (window.wfLabels && window.wfLabels.edgeAlways) || 'Always'
  };

  /** Retry budget mirrored from the server's clamp (0..10). */
  function normalizeRetry(value) {
    var n = parseInt(value, 10);
    if (isNaN(n) || n < 0) { return 0; }
    return n > 10 ? 10 : n;
  }

  /** Localized label of a built-in node kind; TASK falls back to its task name. */
  function kindLabel(kind) {
    var labels = window.wfLabels || {};
    if (kind === 'CONDITION') return labels.condition || 'Condition';
    if (kind === 'SCRIPT') return labels.script || 'Script';
    if (kind === 'NOTIFY') return labels.notify || 'Notify';
    return labels.task || 'ETL';
  }

  function nameOf(node) {
    if (node.kind && node.kind !== 'TASK') {
      return kindLabel(node.kind);
    }
    return taskNames[node.taskId] || ('#' + node.taskId);
  }

  function applyView() {
    world.style.transform = 'translate(' + view.x + 'px,' + view.y + 'px) scale(' + view.z + ')';
    // Zooming while a link is armed changes the world-to-screen mapping; recompute the
    // preview from the last pointer position so it stays anchored to the output port.
    if (pendingFrom && linkLast) updatePreview(linkLast.x, linkLast.y);
  }

  function nodeEl(key) {
    return world.querySelector('.wf-node[data-key="' + key + '"]');
  }

  function edgePath(from, to) {
    var a = nodeEl(from.key);
    var b = nodeEl(to.key);
    if (!a || !b) return '';
    var x1 = from.x + NODE_W;
    var y1 = from.y + a.offsetHeight / 2;
    var x2 = to.x;
    var y2 = to.y + b.offsetHeight / 2;
    var dx = Math.max(40, Math.abs(x2 - x1) / 2);
    return 'M ' + x1 + ' ' + y1 + ' C ' + (x1 + dx) + ' ' + y1 + ', '
      + (x2 - dx) + ' ' + y2 + ', ' + x2 + ' ' + y2;
  }

  function drawEdges() {
    svg.innerHTML = '';
    linkPreview = null;
    ensureArrowDefs();
    edges.forEach(function (edge, index) {
      var from = nodes.filter(function (n) { return n.key === edge.from; })[0];
      var to = nodes.filter(function (n) { return n.key === edge.to; })[0];
      if (!from || !to) return;
      var condition = edge.condition || 'SUCCESS';
      var group = document.createElementNS('http://www.w3.org/2000/svg', 'g');
      group.setAttribute('class', 'wf-edge-g'
        + (selected && selected.type === 'edge' && selected.index === index
          ? ' is-selected' : ''));
      var d = edgePath(from, to);
      var hit = document.createElementNS('http://www.w3.org/2000/svg', 'path');
      hit.setAttribute('class', 'wf-edge-hit');
      hit.setAttribute('d', d);
      var line = document.createElementNS('http://www.w3.org/2000/svg', 'path');
      line.setAttribute('class', 'wf-edge cond-' + condition);
      line.setAttribute('d', d);
      // The arrowhead points at the target, so the direction of every dependency is clear.
      line.setAttribute('marker-end', 'url(#wf-arrow-' + condition.toLowerCase() + ')');
      hit.addEventListener('mousedown', function (event) {
        event.stopPropagation();
        // Selecting an edge is another operation: a half-started link must not keep
        // following the pointer (and re-arming hover on the next release).
        disarm();
        select({ type: 'edge', index: index });
      });
      group.appendChild(hit);
      group.appendChild(line);
      if (condition !== 'SUCCESS') {
        var fromEl = nodeEl(from.key);
        var toEl = nodeEl(to.key);
        var x1 = from.x + NODE_W;
        var y1 = from.y + (fromEl ? fromEl.offsetHeight : 60) / 2;
        var x2 = to.x;
        var y2 = to.y + (toEl ? toEl.offsetHeight : 60) / 2;
        var label = document.createElementNS('http://www.w3.org/2000/svg', 'text');
        label.setAttribute('class', 'wf-edge-label'
          + (condition === 'ALWAYS' ? ' always' : ''));
        label.setAttribute('x', (x1 + x2) / 2);
        label.setAttribute('y', (y1 + y2) / 2 - 7);
        label.setAttribute('text-anchor', 'middle');
        label.textContent = edgeLabels[condition];
        group.appendChild(label);
      }
      svg.appendChild(group);
    });
    if (pendingFrom) {
      // A node drag or a selection can redraw the layer while a link is armed. Recreate the
      // temporary line last (so it sits above the committed edges) and replay the last
      // pointer position; it must not blink out until the next mousemove.
      ensurePreview();
      if (linkLast) updatePreview(linkLast.x, linkLast.y);
    }
  }

  function syncEdgeToolbar() {
    var active = edgeCondition;
    if (selected && selected.type === 'edge' && edges[selected.index]) {
      active = edges[selected.index].condition || 'SUCCESS';
    }
    document.querySelectorAll('#wf-edge-conditions .seg-btn').forEach(function (btn) {
      btn.classList.toggle('is-active',
        btn.getAttribute('data-condition') === active);
    });
  }

  function renderNodes() {
    world.querySelectorAll('.wf-node').forEach(function (el) { el.remove(); });
    nodes.forEach(function (node) {
      var el = document.createElement('div');
      el.className = 'wf-node';
      el.setAttribute('data-key', node.key);
      el.style.left = node.x + 'px';
      el.style.top = node.y + 'px';
      var kind = document.createElement('span');
      kind.className = 'badge ' + (node.kind === 'CONDITION' ? 'badge-warn'
        : node.kind === 'SCRIPT' ? 'badge-mute'
        : node.kind === 'NOTIFY' ? 'badge-info' : 'badge-brand');
      kind.textContent = node.kind && node.kind !== 'TASK'
        ? kindLabel(node.kind) : (taskKinds[node.taskId] || 'ETL');
      if (node.kind === 'TASK' || !node.kind) {
        if (taskScheduled[node.taskId]) {
          var sched = document.createElement('span');
          sched.className = 'badge badge-warn';
          sched.style.marginLeft = '6px';
          sched.textContent = (window.wfLabels && window.wfLabels.scheduled) || '!';
          kind.appendChild(sched);
        }
      }
      // A condition is deterministic; a retry budget there would do nothing.
      if (node.retry > 0 && node.kind !== 'CONDITION') {
        var retryBadge = document.createElement('span');
        retryBadge.className = 'badge badge-info';
        retryBadge.style.marginLeft = '6px';
        retryBadge.textContent = '\u21bb' + node.retry;
        retryBadge.title = (window.wfLabels && window.wfLabels.retryHint) || '';
        kind.appendChild(retryBadge);
      }
      var title = document.createElement('div');
      title.className = 'wf-node-title';
      title.textContent = nameOf(node);
      title.title = nameOf(node);
      var inPort = document.createElement('span');
      inPort.className = 'wf-port in';
      var outPort = document.createElement('span');
      outPort.className = 'wf-port out';
      el.appendChild(kind);
      el.appendChild(title);
      el.appendChild(inPort);
      el.appendChild(outPort);
      world.appendChild(el);
      bindNode(el, node, inPort, outPort);
    });
    if (emptyHint) emptyHint.style.display = nodes.length ? 'none' : 'flex';
  }

  function render() {
    renderNodes();
    drawEdges();
  }

  function selectedNode() {
    return selected && selected.type === 'node'
      ? nodes.filter(function (n) { return n.key === selected.key; })[0] : null;
  }

  /** Show only the settings block of the selected built-in node. */
  function showNodeConfig(node) {
    if (!configCard) return;
    var builtin = node && node.kind && node.kind !== 'TASK';
    var wasHidden = configCard.hidden;
    configCard.hidden = !builtin;
    if (!builtin) return;
    if (wasHidden) {
      // The settings card sits at the bottom of the left column; with a long task palette
      // it can be below the fold when it appears, which reads as "nothing happened".
      configCard.scrollIntoView({ block: 'nearest', behavior: 'smooth' });
    }
    configCondition.hidden = node.kind !== 'CONDITION';
    configScript.hidden = node.kind !== 'SCRIPT';
    configNotify.hidden = node.kind !== 'NOTIFY';
    exprInput.value = node.conditionExpr || '';
    scriptConn.value = node.scriptConnectionId || '';
    scriptSql.value = node.scriptSql || '';
    notifyMsg.value = node.notifyMessage || '';
    syncNotifyUrl(node);
  }

  /**
   * The stored webhook is never sent to the browser: an untouched field keeps it (payload
   * null), typing replaces it, and ✕ clears it. The placeholder tells the two states apart.
   */
  var notifyUrlBlankPlaceholder = notifyUrl ? notifyUrl.placeholder : '';

  function syncNotifyUrl(node) {
    if (!notifyUrl) return;
    var stored = !!(node && node.notifyWebhookSet && node.notifyWebhookUrl === undefined);
    notifyUrl.value = node && node.notifyWebhookUrl !== undefined
      ? node.notifyWebhookUrl : '';
    notifyUrl.placeholder = stored
      ? ((window.wfLabels && window.wfLabels.webhookSetPlaceholder) || '')
      : notifyUrlBlankPlaceholder;
    notifyUrlClear.hidden = !stored;
  }

  function select(value) {
    selected = value;
    world.querySelectorAll('.wf-node').forEach(function (el) {
      el.classList.toggle('is-selected',
        !!value && value.type === 'node' && el.getAttribute('data-key') === value.key);
    });
    // The toolbar's retry box follows the selected node; no node means no budget to edit.
    if (retryInput) {
      var picked = value && value.type === 'node'
        ? nodes.filter(function (n) { return n.key === value.key; })[0] : null;
      // A condition is deterministic: hide the input and explain instead of showing a
      // disabled "0" that looks like a bug.
      var isCondition = !!picked && picked.kind === 'CONDITION';
      var retryWrap = document.getElementById('wf-retry-wrap');
      var retryHint = document.getElementById('wf-retry-hint');
      if (retryWrap) retryWrap.hidden = !picked || isCondition;
      if (retryHint) retryHint.hidden = !isCondition;
      retryInput.disabled = !picked || isCondition;
      retryInput.value = picked ? String(picked.retry || 0) : '0';
    }
    showNodeConfig(value && value.type === 'node' ? selectedNode() : null);
    drawEdges();
    syncEdgeToolbar();
  }

  function bindNode(el, node, inPort, outPort) {
    el.addEventListener('mousedown', function (event) {
      if (event.target === inPort || event.target === outPort) return;
      event.stopPropagation();
      // Clicking a node body (to select or drag it) cancels a half-started link; clicking
      // an input port is handled above and must keep the link alive until mouseup.
      disarm();
      select({ type: 'node', key: node.key });
      var startX = event.clientX;
      var startY = event.clientY;
      var originX = node.x;
      var originY = node.y;
      function move(ev) {
        node.x = Math.round((originX + (ev.clientX - startX) / view.z) / 10) * 10;
        node.y = Math.round((originY + (ev.clientY - startY) / view.z) / 10) * 10;
        el.style.left = node.x + 'px';
        el.style.top = node.y + 'px';
        drawEdges();
      }
      function up() {
        document.removeEventListener('mousemove', move);
        document.removeEventListener('mouseup', up);
      }
      document.addEventListener('mousemove', move);
      document.addEventListener('mouseup', up);
    });
    outPort.addEventListener('mousedown', function (event) {
      startLink(node, outPort, event);
    });
    inPort.addEventListener('mouseup', function (event) {
      event.stopPropagation();
      if (!pendingFrom) return;
      if (pendingFrom === node.key) {
        // Dropping on the source's own input: a self-edge is invalid; cancel the link.
        disarm();
        return;
      }
      var from = pendingFrom;
      var duplicate = edges.some(function (edge) {
        return edge.from === from && edge.to === node.key;
      });
      if (!duplicate) {
        edges.push({ from: from, to: node.key, condition: edgeCondition });
      }
      disarm();
      drawEdges();
      syncEdgeToolbar();
    });
  }

  function disarm() {
    pendingFrom = null;
    linkLast = null;
    linkMoved = false;
    linkStart = null;
    if (linkDragMove) {
      document.removeEventListener('mousemove', linkDragMove);
      linkDragMove = null;
    }
    if (linkHoverMove) {
      document.removeEventListener('mousemove', linkHoverMove);
      linkHoverMove = null;
    }
    if (linkUp) {
      // The input-port handler stops propagation, so the document-level release listener
      // would otherwise survive and fire again inside the next link's drag.
      document.removeEventListener('mouseup', linkUp);
      linkUp = null;
    }
    removePreview();
    world.querySelectorAll('.wf-port.is-armed').forEach(function (port) {
      port.classList.remove('is-armed');
    });
    world.querySelectorAll('.wf-port.in.is-target').forEach(function (port) {
      port.classList.remove('is-target');
    });
  }

  /** Starts a link from one output port: a dashed line follows the pointer immediately. */
  function startLink(node, port, event) {
    event.preventDefault();
    event.stopPropagation();
    disarm();
    pendingFrom = node.key;
    port.classList.add('is-armed');
    linkMoved = false;
    linkStart = { x: event.clientX, y: event.clientY };
    updatePreview(event.clientX, event.clientY);

    function drag(ev) {
      if (Math.abs(ev.clientX - linkStart.x) > 4
          || Math.abs(ev.clientY - linkStart.y) > 4) {
        linkMoved = true;
      }
      updatePreview(ev.clientX, ev.clientY);
    }
    function up(ev) {
      document.removeEventListener('mousemove', drag);
      document.removeEventListener('mouseup', up);
      linkDragMove = null;
      linkUp = null;
      if (!pendingFrom) {
        // The input-port handler already completed the edge and disarmed.
        return;
      }
      if (linkMoved) {
        // Dragged out and released over empty canvas: cancel the link.
        disarm();
        return;
      }
      // A plain click keeps the output armed; the line keeps following the pointer until
      // the next click on an input port (which connects) or anywhere else (which cancels).
      // Drop a previous hover listener first: releases that stopPropagation elsewhere can
      // reach this handler twice for one armed link, and a stale listener would pile up.
      if (linkHoverMove) {
        document.removeEventListener('mousemove', linkHoverMove);
      }
      linkHoverMove = function (hoverEv) {
        updatePreview(hoverEv.clientX, hoverEv.clientY);
      };
      document.addEventListener('mousemove', linkHoverMove);
    }
    linkDragMove = drag;
    linkUp = up;
    document.addEventListener('mousemove', drag);
    document.addEventListener('mouseup', up);
  }

  function ensureArrowDefs() {
    var svgNs = 'http://www.w3.org/2000/svg';
    var defs = document.createElementNS(svgNs, 'defs');
    ['success', 'failure', 'always', 'preview'].forEach(function (kind) {
      var marker = document.createElementNS(svgNs, 'marker');
      marker.setAttribute('id', 'wf-arrow-' + kind);
      marker.setAttribute('viewBox', '0 0 10 10');
      marker.setAttribute('refX', '10');
      marker.setAttribute('refY', '5');
      marker.setAttribute('markerWidth', '9');
      marker.setAttribute('markerHeight', '9');
      marker.setAttribute('markerUnits', 'userSpaceOnUse');
      marker.setAttribute('orient', 'auto');
      var tip = document.createElementNS(svgNs, 'path');
      tip.setAttribute('d', 'M 0 0 L 10 5 L 0 10 Z');
      tip.setAttribute('class', 'wf-arrow-' + kind);
      marker.appendChild(tip);
      defs.appendChild(marker);
    });
    svg.appendChild(defs);
  }

  function ensurePreview() {
    if (linkPreview) return;
    linkPreview = document.createElementNS('http://www.w3.org/2000/svg', 'path');
    linkPreview.setAttribute('class', 'wf-edge wf-edge-preview');
    linkPreview.setAttribute('marker-end', 'url(#wf-arrow-preview)');
    svg.appendChild(linkPreview);
  }

  function removePreview() {
    if (linkPreview && linkPreview.parentNode) {
      linkPreview.parentNode.removeChild(linkPreview);
    }
    linkPreview = null;
  }

  function updatePreview(clientX, clientY) {
    var from = nodes.filter(function (n) { return n.key === pendingFrom; })[0];
    if (!from) {
      removePreview();
      return;
    }
    linkLast = { x: clientX, y: clientY };
    var fromEl = nodeEl(from.key);
    var x1 = from.x + NODE_W;
    var y1 = from.y + (fromEl ? fromEl.offsetHeight : 58) / 2;
    var rect = canvas.getBoundingClientRect();
    var x2 = (clientX - rect.left - view.x) / view.z;
    var y2 = (clientY - rect.top - view.y) / view.z;
    var dx = Math.max(40, Math.abs(x2 - x1) / 2);
    ensurePreview();
    linkPreview.setAttribute('d', 'M ' + x1 + ' ' + y1 + ' C ' + (x1 + dx) + ' ' + y1
      + ', ' + (x2 - dx) + ' ' + y2 + ', ' + x2 + ' ' + y2);
    // Highlight the input port under the pointer so it is obvious where the link will land.
    var hovered = document.elementFromPoint(clientX, clientY);
    var target = hovered && hovered.closest ? hovered.closest('.wf-port.in') : null;
    world.querySelectorAll('.wf-port.in.is-target').forEach(function (p) {
      if (p !== target) p.classList.remove('is-target');
    });
    if (target) target.classList.add('is-target');
  }

  // 画布空白处按下拖动即平移；滚轮围绕指针缩放。
  canvas.addEventListener('mousedown', function (event) {
    if (event.target !== canvas && event.target !== world && event.target !== svg) {
      select(null);
      return;
    }
    disarm();
    select(null);
    var startX = event.clientX;
    var startY = event.clientY;
    var originX = view.x;
    var originY = view.y;
    function move(ev) {
      view.x = originX + (ev.clientX - startX);
      view.y = originY + (ev.clientY - startY);
      applyView();
    }
    function up() {
      document.removeEventListener('mousemove', move);
      document.removeEventListener('mouseup', up);
    }
    document.addEventListener('mousemove', move);
    document.addEventListener('mouseup', up);
  });

  canvas.addEventListener('wheel', function (event) {
    event.preventDefault();
    zoomAt(event.deltaY < 0 ? 1.1 : 0.9, event.clientX, event.clientY);
  }, { passive: false });

  function zoomAt(factor, clientX, clientY) {
    var rect = canvas.getBoundingClientRect();
    var px = clientX - rect.left;
    var py = clientY - rect.top;
    var next = Math.min(2, Math.max(0.4, view.z * factor));
    view.x = px - (px - view.x) * (next / view.z);
    view.y = py - (py - view.y) * (next / view.z);
    view.z = next;
    applyView();
  }

  function centerZoom(factor) {
    var rect = canvas.getBoundingClientRect();
    zoomAt(factor, rect.left + rect.width / 2, rect.top + rect.height / 2);
  }

  document.getElementById('wf-zoom-in').addEventListener('click', function () {
    centerZoom(1.15);
  });
  document.getElementById('wf-zoom-out').addEventListener('click', function () {
    centerZoom(0.87);
  });
  document.getElementById('wf-zoom-reset').addEventListener('click', function () {
    view = { x: 40, y: 30, z: 1 };
    applyView();
  });

  // 节点失败重试次数：作用于当前选中的节点，范围 0–10，与服务端保存时的收敛一致。
  if (retryInput) {
    retryInput.addEventListener('change', function () {
      if (!selected || selected.type !== 'node') { return; }
      var node = nodes.filter(function (n) { return n.key === selected.key; })[0];
      if (!node) { return; }
      node.retry = normalizeRetry(retryInput.value);
      retryInput.value = String(node.retry);
      var keep = selected;
      renderNodes();
      select(keep);
    });
  }

  // 内置节点的设置写回当前选中的节点对象；保存时随整图 JSON 提交。
  if (exprInput) {
    exprInput.addEventListener('input', function () {
      var node = selectedNode();
      if (node && node.kind === 'CONDITION') node.conditionExpr = exprInput.value;
    });
    scriptConn.addEventListener('change', function () {
      var node = selectedNode();
      if (node && node.kind === 'SCRIPT') node.scriptConnectionId = scriptConn.value;
    });
    scriptSql.addEventListener('input', function () {
      var node = selectedNode();
      if (node && node.kind === 'SCRIPT') node.scriptSql = scriptSql.value;
    });
    notifyMsg.addEventListener('input', function () {
      var node = selectedNode();
      if (node && node.kind === 'NOTIFY') node.notifyMessage = notifyMsg.value;
    });
    notifyUrl.addEventListener('input', function () {
      var node = selectedNode();
      if (node && node.kind === 'NOTIFY') {
        // 一旦动过输入框，值就以输入为准（清空文本 = 清除已存地址）；没动过保持
        // undefined，保存时服务端沿用已存密文。
        node.notifyWebhookUrl = notifyUrl.value;
        syncNotifyUrl(node);
      }
    });
    notifyUrlClear.addEventListener('click', function () {
      var node = selectedNode();
      if (node && node.kind === 'NOTIFY') {
        node.notifyWebhookUrl = '';
        node.notifyWebhookSet = false;
        syncNotifyUrl(node);
      }
    });
  }

  // 连线类型：没有选中连线时设置“下一条连线”的类型；选中连线时直接修改它。
  document.querySelectorAll('#wf-edge-conditions .seg-btn').forEach(function (btn) {
    btn.addEventListener('click', function () {
      var value = btn.getAttribute('data-condition');
      if (selected && selected.type === 'edge' && edges[selected.index]) {
        edges[selected.index].condition = value;
        drawEdges();
      } else {
        edgeCondition = value;
      }
      syncEdgeToolbar();
    });
  });

  /**
   * 按依赖分层重排：入度为 0 的节点在第 0 层，其余节点层号 = max(前驱层号)+1，
   * 同层按原来的纵向顺序排。成环的节点（保存时才会被服务端拒绝）追加到最后一层，
   * 布局本身不会死循环。坐标随后照常保存。
   */
  function autoLayout() {
    if (!nodes.length) return;
    var indeg = {};
    var layerOf = {};
    var i;
    for (i = 0; i < nodes.length; i++) {
      indeg[nodes[i].key] = 0;
      layerOf[nodes[i].key] = 0;
    }
    for (i = 0; i < edges.length; i++) {
      if (indeg[edges[i].to] !== undefined && indeg[edges[i].from] !== undefined) {
        indeg[edges[i].to] += 1;
      }
    }
    var queue = [];
    for (i = 0; i < nodes.length; i++) {
      if (indeg[nodes[i].key] === 0) queue.push(nodes[i].key);
    }
    var visited = 0;
    for (i = 0; i < queue.length; i++) {
      var key = queue[i];
      visited++;
      for (var e = 0; e < edges.length; e++) {
        if (edges[e].from !== key || indeg[edges[e].to] === undefined) continue;
        if (layerOf[edges[e].to] < layerOf[key] + 1) {
          layerOf[edges[e].to] = layerOf[key] + 1;
        }
        indeg[edges[e].to] -= 1;
        if (indeg[edges[e].to] === 0) queue.push(edges[e].to);
      }
    }
    // 环上剩下的节点：单独排到已有最大层之后，一列一个。
    var maxLayer = 0;
    for (i = 0; i < nodes.length; i++) {
      if (layerOf[nodes[i].key] > maxLayer) maxLayer = layerOf[nodes[i].key];
    }
    for (i = 0; i < nodes.length; i++) {
      if (visited < nodes.length && indeg[nodes[i].key] > 0) {
        maxLayer += 1;
        layerOf[nodes[i].key] = maxLayer;
      }
    }
    var byLayer = {};
    for (i = 0; i < nodes.length; i++) {
      var layer = layerOf[nodes[i].key];
      if (!byLayer[layer]) byLayer[layer] = [];
      byLayer[layer].push(nodes[i]);
    }
    Object.keys(byLayer).forEach(function (l) {
      byLayer[l].sort(function (a, b) { return (a.y - b.y) || (a.x - b.x); });
      for (var r = 0; r < byLayer[l].length; r++) {
        byLayer[l][r].x = 40 + Number(l) * (NODE_W + 80);
        byLayer[l][r].y = 40 + r * 110;
      }
    });
    render();
  }

  /**
   * 复制选中的内置节点。任务节点被拒绝：同一任务在一个工作流里只能出现一次，
   * 复制出来的节点保存时必然报错，不如在这里就说清楚。自定义 Webhook 是密文、
   * 前端拿不到，副本不携带，回退到告警通道。
   */
  function toast(message, kind) {
    if (window.JyncUI && window.JyncUI.toast && message) {
      window.JyncUI.toast(message, kind || 'warn');
    }
  }
  function label(name) {
    return (window.wfLabels && window.wfLabels[name]) || '';
  }

  function duplicateSelected() {
    // 静默无反应会让用户以为按钮坏了：没选中节点（或选中的是连线）都说一声。
    if (!selected || selected.type !== 'node') {
      toast(label('noSelectionNode'));
      return;
    }
    var src = selectedNode();
    if (!src) return;
    if (!src.kind || src.kind === 'TASK') {
      toast(label('duplicateTaskRefused'));
      return;
    }
    disarm();
    seq += 1;
    var copy = {
      key: 'n' + Date.now() + '_' + seq,
      kind: src.kind,
      taskId: '',
      x: src.x + 40,
      y: src.y + 40,
      retry: src.retry || 0,
      conditionExpr: src.conditionExpr || '',
      scriptConnectionId: src.scriptConnectionId || '',
      scriptSql: src.scriptSql || '',
      notifyMessage: src.notifyMessage || ''
    };
    nodes.push(copy);
    render();
    select({ type: 'node', key: copy.key });
    // 密文不下发浏览器，副本拿不到自定义 Webhook：不说一声用户会以为带过来了。
    if (src.notifyWebhookSet) {
      toast(label('duplicateWebhookNotCopied'));
    }
  }

  document.getElementById('wf-auto-layout').addEventListener('click', autoLayout);
  document.getElementById('wf-duplicate-selected').addEventListener('click', duplicateSelected);
  document.getElementById('wf-delete-selected').addEventListener('click', deleteSelected);
  document.addEventListener('keydown', function (event) {
    if (event.key === 'Escape') {
      disarm();
      return;
    }
    if ((event.key === 'Delete' || event.key === 'Backspace')
        && event.target.tagName !== 'INPUT' && event.target.tagName !== 'TEXTAREA') {
      deleteSelected();
    }
  });

  function deleteSelected() {
    if (!selected) {
      toast(label('noSelection'));
      return;
    }
    // A link started from the node about to disappear must not stay armed: the next
    // input-port release would otherwise push an edge whose source no longer exists.
    disarm();
    if (selected.type === 'node') {
      var key = selected.key;
      nodes = nodes.filter(function (node) { return node.key !== key; });
      edges = edges.filter(function (edge) {
        return edge.from !== key && edge.to !== key;
      });
      render();
    } else {
      edges.splice(selected.index, 1);
      drawEdges();
    }
    select(null);
  }

  // 左侧任务列表：搜索过滤 + HTML5 拖拽到画布。
  var paletteSearch = document.getElementById('wf-palette-search');
  paletteSearch.addEventListener('input', function () {
    var needle = paletteSearch.value.trim().toLowerCase();
    document.querySelectorAll('#wf-palette li').forEach(function (li) {
      var name = (li.getAttribute('data-task-name') || '').toLowerCase();
      li.style.display = !needle || name.indexOf(needle) >= 0 ? '' : 'none';
    });
  });
  document.querySelectorAll('#wf-palette li').forEach(function (li) {
    li.addEventListener('dragstart', function (event) {
      event.dataTransfer.setData('text/wf-task', li.getAttribute('data-task-id'));
    });
  });
  document.querySelectorAll('#wf-kind-palette li').forEach(function (li) {
    li.addEventListener('dragstart', function (event) {
      event.dataTransfer.setData('text/wf-kind', li.getAttribute('data-kind'));
    });
  });
  canvas.addEventListener('dragover', function (event) {
    event.preventDefault();
  });
  canvas.addEventListener('drop', function (event) {
    var taskId = event.dataTransfer.getData('text/wf-task');
    var builtinKind = event.dataTransfer.getData('text/wf-kind');
    if (!taskId && !builtinKind) return;
    event.preventDefault();
    // Dropping a new node is a fresh operation: an armed link must not survive the
    // re-render (its armed port element is rebuilt, so the state would be invisible).
    disarm();
    var rect = canvas.getBoundingClientRect();
    var x = Math.round(((event.clientX - rect.left - view.x) / view.z) / 10) * 10;
    var y = Math.round(((event.clientY - rect.top - view.y) / view.z) / 10) * 10;
    seq += 1;
    if (builtinKind) {
      nodes.push({
        key: 'n' + Date.now() + '_' + seq,
        kind: builtinKind,
        taskId: '',
        x: x,
        y: y,
        retry: 0,
        // A dropped condition starts with the most common check; blank would fail save.
        conditionExpr: builtinKind === 'CONDITION' ? 'rowsWritten > 0' : '',
        scriptConnectionId: '',
        scriptSql: '',
        notifyMessage: ''
      });
    } else {
      nodes.push({
        key: 'n' + Date.now() + '_' + seq,
        kind: 'TASK',
        taskId: taskId,
        x: x,
        y: y,
        retry: 0,
        conditionExpr: '',
        scriptConnectionId: '',
        scriptSql: '',
        notifyMessage: ''
      });
    }
    render();
  });

  document.getElementById('wf-save').addEventListener('click', function () {
    var name = document.getElementById('wf-name').value.trim();
    if (!name) {
      if (window.JyncUI && window.JyncUI.toast) {
        window.JyncUI.toast(document.getElementById('wf-name')
          .getAttribute('data-required-message') || 'name', 'warn');
      }
      return;
    }
    var clearSchedules = document.getElementById('wf-clear-schedules').checked;
    var scheduledCount = nodes.filter(function (node) {
      return (!node.kind || node.kind === 'TASK') && taskScheduled[node.taskId];
    }).length;
    if (scheduledCount > 0 && !clearSchedules) {
      var warnEl = document.getElementById('wf-sched-warn');
      var warn = warnEl ? warnEl.textContent.replace('__COUNT__', String(scheduledCount)) : '';
      if (!window.confirm(warn)) return;
    }
    var payload = {
      id: workflowId ? Number(workflowId) : null,
      name: name,
      description: document.getElementById('wf-description').value,
      cronExpression: document.getElementById('wf-cron').value,
      enabled: document.getElementById('wf-enabled').checked,
      clearNodeSchedules: clearSchedules,
      nodes: nodes.map(function (node) {
        var kind = node.kind || 'TASK';
        var out = { key: node.key, kind: kind, x: node.x, y: node.y, retry: node.retry || 0 };
        if (kind === 'TASK') {
          out.taskId = Number(node.taskId);
        } else if (kind === 'CONDITION') {
          out.conditionExpr = node.conditionExpr || '';
        } else if (kind === 'SCRIPT') {
          out.scriptConnectionId = node.scriptConnectionId
            ? Number(node.scriptConnectionId) : null;
          out.scriptSql = node.scriptSql || '';
        } else if (kind === 'NOTIFY') {
          out.notifyMessage = node.notifyMessage || '';
          // null = 保留服务端已存密文；'' = 清除；文本 = 重新设置。
          out.notifyWebhookUrl = node.notifyWebhookUrl === undefined
            ? null : node.notifyWebhookUrl;
        }
        return out;
      }),
      edges: edges.map(function (edge) {
        return {
          from: edge.from,
          to: edge.to,
          condition: edge.condition || 'SUCCESS'
        };
      })
    };
    var token = document.querySelector('meta[name="_csrf"]');
    var header = document.querySelector('meta[name="_csrf_header"]');
    var headers = { 'Content-Type': 'application/json' };
    if (token && header) headers[header.content] = token.content;
    fetch(saveUrl, {
      method: 'POST',
      headers: headers,
      body: JSON.stringify(payload)
    }).then(function (response) {
      return response.json().then(function (body) {
        if (!response.ok) {
          var message = body && body.error ? body.error : ('HTTP ' + response.status);
          if (window.JyncUI && window.JyncUI.toast) window.JyncUI.toast(message, 'warn');
          return;
        }
        window.location.href = saveUrl.substring(0, saveUrl.length - '/save'.length)
          + '/' + body.id + '/edit';
      });
    });
  });

  applyView();
  syncEdgeToolbar();
  render();
})();
