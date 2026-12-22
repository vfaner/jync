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
  var iconSpriteMeta = document.querySelector('meta[name="icon-sprite"]');
  var iconSprite = iconSpriteMeta && iconSpriteMeta.content ? iconSpriteMeta.content : '';
  function iconRef(name) {
    return (iconSprite ? iconSprite + '#' : '#') + name;
  }

  var initial = {};
  try { initial = JSON.parse(window.wfInitial || '{}'); } catch (e) { initial = {}; }

  var NODE_W = 190;
  var nodes = [];   // {key, taskId, x, y}
  var edges = [];   // {from, to, condition}
  var edgeCondition = 'SUCCESS'; // type applied to the next edge / edited edge
  var seq = 0;
  var view = { x: 40, y: 30, z: 1 };
  var selected = null;      // {type:'node', key} | {type:'nodes', keys} | {type:'edge', index}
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
  var taskSourceIds = {};
  var dirty = false;
  var mutationSeq = 0;
  var dirtyBadge = document.getElementById('wf-dirty-badge');
  var undoBtn = document.getElementById('wf-undo');
  var redoBtn = document.getElementById('wf-redo');
  var cycleWarn = document.getElementById('wf-cycle-warn');
  var searchInput = document.getElementById('wf-node-search');
  var searchStatus = document.getElementById('wf-search-status');
  var minimap = document.getElementById('wf-minimap');
  var minimapSvg = document.getElementById('wf-minimap-svg');
  var fullscreenBtn = document.getElementById('wf-fullscreen');
  var fullscreenLabel = document.getElementById('wf-fullscreen-label');
  var fullscreenSaveBtn = document.getElementById('wf-fullscreen-save');
  var focusMode = false;

  var taskScheduled = {};
  var retryInput = document.getElementById('wf-node-retry');
  var configRetry = document.getElementById('wf-config-retry');
  var configPoll = document.getElementById('wf-config-poll');
  var configSetVar = document.getElementById('wf-config-setvar');
  var varNameInput = document.getElementById('wf-node-var-name');
  var varValueInput = document.getElementById('wf-node-var-value');
  var bypassedInput = document.getElementById('wf-node-bypassed');
  var pollExprInput = document.getElementById('wf-node-poll-expr');
  var pollExprStatus = document.getElementById('wf-poll-expr-status');
  var pollIntervalInput = document.getElementById('wf-node-wait-interval');
  var pollTimeoutInput = document.getElementById('wf-node-wait-timeout');
  var notifyChannel = document.getElementById('wf-node-notify-channel');
  var notifyWebhookFields = document.getElementById('wf-notify-webhook-fields');
  var configCard = document.getElementById('wf-node-config');
  var configClose = document.getElementById('wf-node-config-close');
  var configDone = document.getElementById('wf-node-config-done');
  var editSelectedBtn = document.getElementById('wf-edit-selected');
  var nodeMenu = document.getElementById('wf-node-menu');
  var nodeMenuEdit = document.getElementById('wf-node-menu-edit');
  var nodeMenuDuplicate = document.getElementById('wf-node-menu-duplicate');
  var nodeMenuDelete = document.getElementById('wf-node-menu-delete');
  var edgeConfigCard = document.getElementById('wf-edge-config');
  var edgeConfigClose = document.getElementById('wf-edge-config-close');
  var edgeConfigDone = document.getElementById('wf-edge-config-done');
  var edgeConfigDelete = document.getElementById('wf-edge-config-delete');
  var edgeMenu = document.getElementById('wf-edge-menu');
  var edgeMenuDelete = document.getElementById('wf-edge-menu-delete');
  var edgeConfigIndex = -1;
  var edgeMenuIndex = -1;
  var configCondition = document.getElementById('wf-config-condition');
  var configScript = document.getElementById('wf-config-script');
  var configHttp = document.getElementById('wf-config-http');
  var configNotify = document.getElementById('wf-config-notify');
  var exprInput = document.getElementById('wf-node-expr');
  var nodeNameInput = document.getElementById('wf-node-name');
  var scriptConn = document.getElementById('wf-node-script-conn');
  var scriptSql = document.getElementById('wf-node-script-sql');
  var scriptSourceWarning = document.getElementById('wf-script-source-warning');
  var scriptHint = document.getElementById('wf-script-hint');
  var queryHint = document.getElementById('wf-query-hint');
  var configQueryOutput = document.getElementById('wf-config-query-output');
  var queryOutputInput = document.getElementById('wf-node-query-output');
  var configWait = document.getElementById('wf-config-wait');
  var waitSecondsInput = document.getElementById('wf-node-wait-seconds');
  var httpExpectStatus = document.getElementById('wf-node-http-expect-status');
  var httpExtractName = document.getElementById('wf-node-http-extract-name');
  var httpExtractPath = document.getElementById('wf-node-http-extract-path');
  var httpAssertPath = document.getElementById('wf-node-http-assert-path');
  var httpAssertValue = document.getElementById('wf-node-http-assert-value');
  var httpTestBtn = document.getElementById('wf-http-test');
  var httpTestResult = document.getElementById('wf-http-test-result');
  var notifyFormat = document.getElementById('wf-node-notify-format');
  var exprStatus = document.getElementById('wf-node-expr-status');
  var scriptConnPicker = null;
  var httpMethod = document.getElementById('wf-node-http-method');
  var httpUrl = document.getElementById('wf-node-http-url');
  var httpHeaders = document.getElementById('wf-node-http-headers');
  var httpHeadersClear = document.getElementById('wf-node-http-headers-clear');
  var httpBody = document.getElementById('wf-node-http-body');
  var notifyMsg = document.getElementById('wf-node-notify-msg');
  var notifyUrl = document.getElementById('wf-node-notify-url');
  var notifyUrlClear = document.getElementById('wf-node-notify-url-clear');
  var addNodeBtn = document.getElementById('wf-add-node');
  var addPopover = document.getElementById('wf-add-popover');
  var addCloseBtn = document.getElementById('wf-add-close');
  var addSearch = document.getElementById('wf-add-search');
  var addKindsBox = document.getElementById('wf-add-kinds');
  var addTasksBox = document.getElementById('wf-add-tasks');
  var addKindSection = document.getElementById('wf-add-kind-section');
  var addTaskSection = document.getElementById('wf-add-task-section');
  var addEmpty = document.getElementById('wf-add-empty');
  var addTaskEmpty = document.getElementById('wf-add-task-empty');
  var clipboardNodes = null;
  document.querySelectorAll('#wf-palette li').forEach(function (li) {
    taskNames[li.getAttribute('data-task-id')] = li.getAttribute('data-task-name');
    taskKinds[li.getAttribute('data-task-id')] = li.getAttribute('data-task-kind');
    taskSourceIds[li.getAttribute('data-task-id')] = li.getAttribute('data-source-id') || '';
    taskScheduled[li.getAttribute('data-task-id')] =
      li.getAttribute('data-scheduled') === 'true';
  });

  (initial.nodes || []).forEach(function (node) {
    if (node.scheduled) taskScheduled[node.taskId] = true;
    nodes.push({
      key: node.key || ('n' + (++seq)),
      kind: node.kind || 'TASK',
      name: node.name || '',
      taskId: node.taskId != null ? String(node.taskId) : '',
      x: Number(node.x) || 0,
      y: Number(node.y) || 0,
      retry: normalizeRetry(node.retry),
      conditionExpr: node.conditionExpr || '',
      scriptConnectionId: node.scriptConnectionId != null
        ? String(node.scriptConnectionId) : '',
      scriptSql: node.scriptSql || '',
      queryOutputName: node.queryOutputName || 'value',
      delaySeconds: node.delaySeconds != null ? String(node.delaySeconds) : '5',
      timeoutSeconds: node.timeoutSeconds != null ? String(node.timeoutSeconds) : '300',
      variableName: node.variableName || '',
      variableValue: node.variableValue || '',
      bypassed: node.bypassed === true,
      httpMethod: node.httpMethod || 'POST',
      httpUrl: node.httpUrl || '',
      httpBody: node.httpBody || '',
      httpExpectStatus: node.httpExpectStatus || '',
      httpExtractName: node.httpExtractName || '',
      httpExtractPath: node.httpExtractPath || '',
      httpAssertPath: node.httpAssertPath || '',
      httpAssertValue: node.httpAssertValue || '',
      httpHeadersSet: node.httpHeadersSet === true,
      notifyMessage: node.notifyMessage || '',
      notifyFormat: node.notifyFormat || 'AUTO',
      notifyChannel: node.notifyChannel || 'WEBHOOK',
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

  /** Marks the editor as having unsaved changes; the badge and beforeunload use it. */
  function markDirty() {
    mutationSeq++;
    if (dirty) return;
    dirty = true;
    if (dirtyBadge) dirtyBadge.hidden = false;
  }

  function clearDirty() {
    dirty = false;
    if (dirtyBadge) dirtyBadge.hidden = true;
  }

  /** Undo/redo snapshots hold the graph (nodes + edges); canvas pan/zoom is not history. */
  var history = [];
  var historyPos = -1;
  var historyTimer = null;
  var savedSnapshot = null;

  function snapshotGraph() {
    return JSON.stringify({ nodes: nodes, edges: edges });
  }

  function updateHistoryButtons() {
    if (undoBtn) undoBtn.disabled = historyPos <= 0;
    if (redoBtn) redoBtn.disabled = historyPos < 0 || historyPos >= history.length - 1;
  }

  function commitHistory() {
    if (historyTimer) { clearTimeout(historyTimer); historyTimer = null; }
    var snap = snapshotGraph();
    if (historyPos >= 0 && history[historyPos] === snap) {
      updateHistoryButtons();
      return;
    }
    history = history.slice(0, historyPos + 1);
    history.push(snap);
    historyPos = history.length - 1;
    if (history.length > 50) {
      history.shift();
      historyPos -= 1;
    }
    updateHistoryButtons();
  }

  function scheduleHistory() {
    if (historyTimer) clearTimeout(historyTimer);
    historyTimer = setTimeout(function () { historyTimer = null; commitHistory(); }, 350);
  }

  function restoreHistory(index) {
    if (index < 0 || index >= history.length) return;
    if (historyTimer) { clearTimeout(historyTimer); historyTimer = null; }
    historyPos = index;
    var parsed = JSON.parse(history[index]);
    nodes = parsed.nodes || [];
    edges = parsed.edges || [];
    selected = null;
    pendingFrom = null;
    disarm();
    closeNodeConfig();
    closeEdgeConfig();
    hideNodeMenu();
    hideEdgeMenu();
    render();
    syncEdgeToolbar();
    updateHistoryButtons();
    mutationSeq++;
    if (savedSnapshot !== null && history[index] === savedSnapshot) {
      clearDirty();
    } else {
      markDirty();
    }
  }

  function undo() {
    // Flush a debounced edit first: it belongs before the state we are undoing back to,
    // and redo should be able to restore it instead of silently dropping it.
    if (historyTimer) commitHistory();
    if (historyPos > 0) restoreHistory(historyPos - 1);
  }

  function redo() {
    // A pending edit is a new branch: commitHistory truncates the old redo stack, so redo
    // cannot restore a stale future over what the user just typed.
    if (historyTimer) commitHistory();
    if (historyPos < history.length - 1) restoreHistory(historyPos + 1);
  }

  function postHeaders() {
    var headers = { 'Content-Type': 'application/json' };
    var token = document.querySelector('meta[name="_csrf"]');
    var header = document.querySelector('meta[name="_csrf_header"]');
    if (token && header) headers[header.content] = token.content;
    return headers;
  }

  /** Localized label of a built-in node kind; TASK falls back to its task name. */
  function kindLabel(kind) {
    var labels = window.wfLabels || {};
    if (kind === 'CONDITION') return labels.condition || 'Condition';
    if (kind === 'SCRIPT') return labels.script || 'Script';
    if (kind === 'QUERY') return labels.query || 'Query';
    if (kind === 'WAIT') return labels.wait || 'Wait';
    if (kind === 'WAIT_UNTIL') return labels.waitUntil || 'Wait until';
    if (kind === 'SET_VAR') return labels.setVar || 'Set variable';
    if (kind === 'HTTP') return labels.http || 'API / HTTP';
    if (kind === 'NOTIFY') return labels.notify || 'Notify';
    return labels.task || 'ETL';
  }

  /** Localized target kind badge for TASK nodes (JDBC database vs Kafka). */
  function taskKindLabel(kind) {
    var labels = window.wfLabels || {};
    if (String(kind || '').toUpperCase() === 'KAFKA') {
      return labels.taskKindKafka || 'Kafka';
    }
    return labels.taskKindJdbc || 'JDBC';
  }

  function defaultNameOf(node) {
    if (node.kind && node.kind !== 'TASK') {
      return kindLabel(node.kind);
    }
    return taskNames[node.taskId] || ('#' + node.taskId);
  }

  function nameOf(node) {
    var custom = node.name && String(node.name).trim();
    return custom || defaultNameOf(node);
  }

  function nodeTitle(node) {
    var custom = node.name && String(node.name).trim();
    return custom ? custom + ' · ' + defaultNameOf(node) : nameOf(node);
  }

  function updateNodeTitle(node) {
    var el = nodeEl(node.key);
    if (!el) return;
    var title = el.querySelector('.wf-node-title');
    if (!title) return;
    title.textContent = nameOf(node);
    title.title = nodeTitle(node);
  }

  function applyCanvasGrid() {
    var size = 22 * view.z;
    if (size < 10) {
      canvas.classList.add('wf-dots-off');
      return;
    }
    canvas.classList.remove('wf-dots-off');
    canvas.style.setProperty('--wf-dot-size', size.toFixed(2) + 'px');
    canvas.style.setProperty('--wf-dot-x',
      (((view.x % size) + size) % size).toFixed(2) + 'px');
    canvas.style.setProperty('--wf-dot-y',
      (((view.y % size) + size) % size).toFixed(2) + 'px');
  }

  function applyView() {
    world.style.transform = 'translate(' + view.x + 'px,' + view.y + 'px) scale(' + view.z + ')';
    applyCanvasGrid();
    // Zooming while a link is armed changes the world-to-screen mapping; recompute the
    // preview from the last pointer position so it stays anchored to the output port.
    if (pendingFrom && linkLast) updatePreview(linkLast.x, linkLast.y);
    scheduleMinimap();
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
    var byKey = {};
    nodes.forEach(function (n) { byKey[n.key] = n; });
    edges.forEach(function (edge, index) {
      var from = byKey[edge.from];
      var to = byKey[edge.to];
      if (!from || !to) return;
      var condition = edge.condition || 'SUCCESS';
      var group = document.createElementNS('http://www.w3.org/2000/svg', 'g');
      group.setAttribute('data-edge-index', String(index));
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
        // following the pointer (and re-arming hover on the next release). Do not redraw
        // the SVG here: replacing the hit path between clicks would prevent dblclick.
        disarm();
        select({ type: 'edge', index: index }, true);
      });
      hit.addEventListener('dblclick', function (event) {
        event.preventDefault();
        event.stopPropagation();
        disarm();
        select({ type: 'edge', index: index }, true);
        openEdgeConfig(index);
      });
      hit.addEventListener('contextmenu', function (event) {
        event.preventDefault();
        event.stopPropagation();
        disarm();
        select({ type: 'edge', index: index }, true);
        showEdgeMenu(event.clientX, event.clientY, index);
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
    updateCycleWarning();
    scheduleMinimap();
  }

  /**
   * During node dragging only endpoint coordinates change: update the existing SVG
   * paths/labels instead of rebuilding every edge DOM node on each mousemove. This keeps
   * large graphs responsive on low-end machines.
   */
  function refreshEdgeGeometry() {
    scheduleMinimap();
    if (!edges.length) return;
    var groups = svg.querySelectorAll('.wf-edge-g');
    if (!groups.length) {
      drawEdges();
      return;
    }
    var byKey = {};
    var heights = {};
    nodes.forEach(function (node) {
      byKey[node.key] = node;
      var el = nodeEl(node.key);
      heights[node.key] = el ? el.offsetHeight : 58;
    });
    groups.forEach(function (group) {
      var index = parseInt(group.getAttribute('data-edge-index'), 10);
      var edge = edges[index];
      if (!edge) return;
      var from = byKey[edge.from];
      var to = byKey[edge.to];
      if (!from || !to) return;
      var x1 = from.x + NODE_W;
      var y1 = from.y + heights[from.key] / 2;
      var x2 = to.x;
      var y2 = to.y + heights[to.key] / 2;
      var dx = Math.max(40, Math.abs(x2 - x1) / 2);
      var d = 'M ' + x1 + ' ' + y1 + ' C ' + (x1 + dx) + ' ' + y1 + ', '
        + (x2 - dx) + ' ' + y2 + ', ' + x2 + ' ' + y2;
      var paths = group.getElementsByTagName('path');
      for (var p = 0; p < paths.length; p++) {
        if (paths[p].getAttribute('d') !== d) paths[p].setAttribute('d', d);
      }
      if ((edge.condition || 'SUCCESS') !== 'SUCCESS') {
        var labelEl = group.getElementsByTagName('text')[0];
        if (labelEl) {
          labelEl.setAttribute('x', (x1 + x2) / 2);
          labelEl.setAttribute('y', (y1 + y2) / 2 - 7);
        }
      }
    });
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
    var selectedKeys = selectedNodeKeys();
    var selectedMap = {};
    selectedKeys.forEach(function (key) { selectedMap[key] = true; });
    nodes.forEach(function (node) {
      var el = document.createElement('div');
      el.className = 'wf-node' + (selectedMap[node.key] ? ' is-selected' : '');
      el.setAttribute('data-key', node.key);
      el.style.left = node.x + 'px';
      el.style.top = node.y + 'px';
      var kind = document.createElement('span');
      kind.className = 'badge ' + (node.kind === 'CONDITION' ? 'badge-warn'
        : node.kind === 'SCRIPT' || node.kind === 'QUERY' ? 'badge-mute'
        : node.kind === 'WAIT' || node.kind === 'WAIT_UNTIL'
          || node.kind === 'NOTIFY' || node.kind === 'HTTP' || node.kind === 'SET_VAR'
          ? 'badge-info' : 'badge-brand');
      kind.textContent = node.kind && node.kind !== 'TASK'
        ? kindLabel(node.kind) : taskKindLabel(taskKinds[node.taskId]);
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
      if (node.retry > 0 && node.kind !== 'CONDITION' && node.kind !== 'WAIT'
          && node.kind !== 'WAIT_UNTIL' && node.kind !== 'SET_VAR') {
        var retryBadge = document.createElement('span');
        retryBadge.className = 'badge badge-info';
        retryBadge.style.marginLeft = '6px';
        retryBadge.textContent = '\u21bb' + node.retry;
        retryBadge.title = (window.wfLabels && window.wfLabels.retryHint) || '';
        kind.appendChild(retryBadge);
      }
      if (node.bypassed) {
        var byp = document.createElement('span');
        byp.className = 'badge badge-warn';
        byp.style.marginLeft = '6px';
        byp.textContent = label('bypassed') || 'Bypassed';
        byp.title = label('bypassHint') || '';
        kind.appendChild(byp);
        el.classList.add('is-bypassed');
      }
      var title = document.createElement('div');
      title.className = 'wf-node-title';
      title.textContent = nameOf(node);
      title.title = nodeTitle(node);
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
    if (searchInput && searchInput.value.trim()) {
      applySearch();
    }
    var current = selectedNode();
    if (current && current.kind === 'SCRIPT') {
      updateScriptWarning(current);
    }
  }

  function nodeByKey(key) {
    for (var i = 0; i < nodes.length; i++) {
      if (nodes[i].key === key) return nodes[i];
    }
    return null;
  }

  function selectionNodeKeys(value) {
    var v = value === undefined ? selected : value;
    if (!v) return [];
    if (v.type === 'node') return [v.key];
    if (v.type === 'nodes') return (v.keys || []).slice();
    return [];
  }

  function selectedNodeKeys() {
    return selectionNodeKeys(selected);
  }

  function selectedNodes() {
    return selectedNodeKeys().map(nodeByKey).filter(function (n) { return !!n; });
  }

  function isNodeSelected(key) {
    return selectedNodeKeys().indexOf(key) >= 0;
  }

  function selectNodes(keys) {
    var seen = {};
    var unique = [];
    (keys || []).forEach(function (key) {
      if (!seen[key] && nodeByKey(key)) {
        seen[key] = true;
        unique.push(key);
      }
    });
    if (!unique.length) select(null);
    else if (unique.length === 1) select({ type: 'node', key: unique[0] });
    else select({ type: 'nodes', keys: unique });
  }

  function selectedNode() {
    return selected && selected.type === 'node' ? nodeByKey(selected.key) : null;
  }

  /** Upgrade the script connection select into the same searchable grouped picker as
   *  the database-type chooser. Source and target connections become collapsible groups. */
  function enhanceScriptConnPicker(select) {
    if (!select) return null;
    var optgroups = select.querySelectorAll('optgroup');
    if (!optgroups.length) return null;

    var wrap = document.createElement('div');
    wrap.className = 'type-picker';
    var trigger = document.createElement('button');
    trigger.type = 'button';
    trigger.className = 'input type-picker-trigger';
    trigger.setAttribute('aria-haspopup', 'listbox');
    trigger.setAttribute('aria-expanded', 'false');
    var valueSpan = document.createElement('span');
    valueSpan.className = 'type-picker-value';
    var caret = document.createElement('span');
    caret.className = 'type-picker-caret';
    caret.setAttribute('aria-hidden', 'true');
    caret.textContent = '▾';
    trigger.appendChild(valueSpan);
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

    var groups = [];
    var entries = [];
    var placeholderOption = null;
    Array.prototype.forEach.call(select.options, function (option) {
      if (!option.parentNode || option.parentNode.tagName !== 'OPTGROUP') {
        if (option.value === '') placeholderOption = option;
      }
    });

    function addOption(parent, option, group) {
      var button = document.createElement('button');
      button.type = 'button';
      button.className = 'type-picker-option';
      button.setAttribute('role', 'option');
      button.textContent = option.text;
      var entry = { button: button, option: option, text: option.text, group: group };
      button.addEventListener('click', function () { choose(entry); });
      parent.appendChild(button);
      group.entries.push(entry);
      entries.push(entry);
    }

    var clearGroup = { entries: [], open: true };
    if (placeholderOption) {
      var clear = document.createElement('button');
      clear.type = 'button';
      clear.className = 'type-picker-option';
      clear.setAttribute('role', 'option');
      clear.textContent = placeholderOption.text;
      var clearEntry = { button: clear, option: placeholderOption, text: placeholderOption.text,
        group: clearGroup };
      clear.addEventListener('click', function () { choose(clearEntry); });
      list.appendChild(clear);
      clearGroup.entries.push(clearEntry);
      entries.push(clearEntry);
    }

    optgroups.forEach(function (optgroup) {
      var root = document.createElement('div');
      root.className = 'type-picker-group';
      var head = document.createElement('button');
      head.type = 'button';
      head.className = 'type-picker-group-head';
      head.setAttribute('aria-expanded', 'true');
      head.textContent = optgroup.label;
      var items = document.createElement('div');
      items.className = 'type-picker-items';
      items.hidden = false;
      var group = { root: root, head: head, items: items, open: true,
        label: optgroup.label, entries: [] };
      Array.prototype.forEach.call(optgroup.querySelectorAll('option'), function (option) {
        addOption(items, option, group);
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

    if (!entries.length) return null;

    function currentEntry() {
      for (var i = 0; i < entries.length; i++) {
        if (entries[i].option.value === select.value) return entries[i];
      }
      return null;
    }

    function paint() {
      var current = currentEntry();
      valueSpan.textContent = current ? current.text
        : (placeholderOption ? placeholderOption.text : '');
      entries.forEach(function (entry) {
        entry.button.setAttribute('aria-selected', entry === current ? 'true' : 'false');
      });
    }

    function filter() {
      var raw = search.value.trim().toLowerCase();
      var terms = raw ? raw.split(/\s+/) : [];
      var visible = 0;
      function matches(entry, group) {
        if (!terms.length) return true;
        var hay = (entry.text + ' ' + (group && group.label ? group.label : '')).toLowerCase();
        return terms.every(function (term) { return hay.indexOf(term) >= 0; });
      }
      clearGroup.entries.forEach(function (entry) {
        var hit = matches(entry, null);
        entry.button.hidden = !hit;
        if (hit) visible++;
      });
      groups.forEach(function (group) {
        var matched = 0;
        group.entries.forEach(function (entry) {
          var hit = matches(entry, group);
          entry.button.hidden = !hit;
          if (hit) matched++;
        });
        group.root.hidden = matched === 0;
        group.items.hidden = terms.length ? matched === 0 : !group.open;
        group.head.setAttribute('aria-expanded',
          (terms.length ? matched > 0 : group.open) ? 'true' : 'false');
        visible += matched;
      });
      empty.hidden = visible > 0;
    }

    function setOpen(open) {
      panel.hidden = !open;
      trigger.setAttribute('aria-expanded', open ? 'true' : 'false');
      if (open) {
        search.value = '';
        groups.forEach(function (group) {
          group.open = true;
          group.items.hidden = false;
          group.head.setAttribute('aria-expanded', 'true');
        });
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
        // Close only the picker; do not bubble to the document handler, which would also
        // close the enclosing node-settings modal.
        ev.stopPropagation();
        setOpen(false);
        trigger.focus();
      }
    });
    document.addEventListener('click', function (ev) {
      if (!panel.hidden && !wrap.contains(ev.target)) setOpen(false);
    });

    wrap.appendChild(trigger);
    wrap.appendChild(panel);
    select.parentNode.insertBefore(wrap, select);
    wrap.appendChild(select);
    select.hidden = true;
    select.setAttribute('aria-hidden', 'true');
    paint();
    return {
      refresh: paint,
      ensureValue: function (value, text) {
        if (!value) return;
        for (var i = 0; i < entries.length; i++) {
          if (entries[i].option.value === value) return;
        }
        var option = document.createElement('option');
        option.value = value;
        option.textContent = text;
        option.setAttribute('data-unavailable', 'true');
        select.appendChild(option);
        var button = document.createElement('button');
        button.type = 'button';
        button.className = 'type-picker-option';
        button.setAttribute('role', 'option');
        button.textContent = text;
        var entry = { button: button, option: option, text: text, group: clearGroup };
        button.addEventListener('click', function () { choose(entry); });
        clearGroup.entries.push(entry);
        entries.push(entry);
        list.appendChild(button);
      }
    };
  }

  /** True when the selected script connection is used as a source by any ETL node. */
  function scriptTargetsWorkflowSource(connectionId) {
    if (!connectionId) return false;
    return nodes.some(function (n) {
      return n.kind === 'TASK' && taskSourceIds[String(n.taskId)] === String(connectionId);
    });
  }

  function updateScriptWarning(node) {
    if (!scriptSourceWarning) return;
    scriptSourceWarning.hidden = !(node && node.kind === 'SCRIPT'
      && scriptTargetsWorkflowSource(scriptConn ? scriptConn.value : node.scriptConnectionId));
  }

  /** Fill the settings form for one node; all nodes can be renamed. */
  function fillNodeConfig(node) {
    if (!configCard || !node) return;
    if (nodeNameInput) nodeNameInput.value = node.name || '';
    if (bypassedInput) bypassedInput.checked = !!node.bypassed;
    if (configRetry) {
      var fixedRetry = node.kind === 'CONDITION' || node.kind === 'WAIT'
        || node.kind === 'WAIT_UNTIL' || node.kind === 'SET_VAR';
      configRetry.hidden = fixedRetry;
      if (retryInput) {
        retryInput.disabled = fixedRetry;
        retryInput.value = String(node.retry || 0);
      }
    }
    configCondition.hidden = node.kind !== 'CONDITION';
    var sqlNode = node.kind === 'SCRIPT' || node.kind === 'QUERY'
      || node.kind === 'WAIT_UNTIL';
    configScript.hidden = !sqlNode;
    configQueryOutput.hidden = node.kind !== 'QUERY';
    if (scriptHint) scriptHint.hidden = node.kind !== 'SCRIPT';
    if (queryHint) queryHint.hidden = node.kind !== 'QUERY';
    if (configWait) configWait.hidden = node.kind !== 'WAIT';
    if (configPoll) configPoll.hidden = node.kind !== 'WAIT_UNTIL';
    if (pollExprInput) pollExprInput.value = node.conditionExpr || '';
    if (pollIntervalInput) pollIntervalInput.value = node.delaySeconds || '5';
    if (pollTimeoutInput) pollTimeoutInput.value = node.timeoutSeconds || '300';
    if (configSetVar) configSetVar.hidden = node.kind !== 'SET_VAR';
    if (varNameInput) varNameInput.value = node.variableName || '';
    if (varValueInput) varValueInput.value = node.variableValue || '';
    configHttp.hidden = node.kind !== 'HTTP';
    configNotify.hidden = node.kind !== 'NOTIFY';
    exprInput.value = node.conditionExpr || '';
    var exprValue = node.conditionExpr || '';
    if (exprStatus) exprStatus.hidden = true;
    if (pollExprStatus) pollExprStatus.hidden = true;
    if (node.kind === 'CONDITION' && exprValue.trim()) validateConditionLive(exprValue.trim());
    if (node.kind === 'WAIT_UNTIL' && exprValue.trim()) validatePollLive(exprValue.trim());
    var scriptConnectionValue = node.scriptConnectionId == null
      ? '' : String(node.scriptConnectionId);
    if (scriptConnectionValue) {
      var hasConnectionOption = false;
      Array.prototype.forEach.call(scriptConn.options, function (option) {
        if (option.value === scriptConnectionValue) hasConnectionOption = true;
      });
      if (!hasConnectionOption) {
        var unavailableLabel = label('connectionUnavailable')
          .replace('{0}', scriptConnectionValue);
        if (scriptConnPicker && scriptConnPicker.ensureValue) {
          scriptConnPicker.ensureValue(scriptConnectionValue, unavailableLabel);
        } else {
          var fallbackOption = document.createElement('option');
          fallbackOption.value = scriptConnectionValue;
          fallbackOption.textContent = unavailableLabel;
          scriptConn.appendChild(fallbackOption);
        }
      }
    }
    scriptConn.value = scriptConnectionValue;
    if (scriptConnPicker) scriptConnPicker.refresh();
    scriptSql.value = node.scriptSql || '';
    if (queryOutputInput) queryOutputInput.value = node.queryOutputName || 'value';
    if (waitSecondsInput) waitSecondsInput.value = node.delaySeconds || '5';
    updateScriptWarning(node);
    if (httpMethod) httpMethod.value = node.httpMethod || 'POST';
    if (httpUrl) httpUrl.value = node.httpUrl || '';
    if (httpHeaders) httpHeaders.value = node.httpHeaders !== undefined ? node.httpHeaders : '';
    if (httpExpectStatus) httpExpectStatus.value = node.httpExpectStatus || '';
    if (httpExtractName) httpExtractName.value = node.httpExtractName || '';
    if (httpExtractPath) httpExtractPath.value = node.httpExtractPath || '';
    if (httpAssertPath) httpAssertPath.value = node.httpAssertPath || '';
    if (httpAssertValue) httpAssertValue.value = node.httpAssertValue || '';
    if (httpBody) httpBody.value = node.httpBody || '';
    if (httpTestResult) {
      httpTestResult.textContent = '';
      httpTestResult.className = 'small muted';
    }
    syncHttpHeaders(node);
    notifyMsg.value = node.notifyMessage || '';
    if (notifyFormat) notifyFormat.value = node.notifyFormat || 'AUTO';
    if (notifyChannel) notifyChannel.value = node.notifyChannel || 'WEBHOOK';
    if (notifyWebhookFields) {
      notifyWebhookFields.hidden = notifyChannel && notifyChannel.value === 'EMAIL';
    }
    syncNotifyUrl(node);
  }

  function isConfigOpen() {
    return !!configCard && configCard.classList.contains('open');
  }

  /** Routes workflow config dialogs through the shared modal/focus manager. */
  function setWorkflowModal(modal, open) {
    if (!modal) return;
    if (window.Jync && window.Jync.setModalOpen) {
      window.Jync.setModalOpen(modal.id, open);
    } else {
      modal.classList.toggle('open', open);
      modal.setAttribute('aria-hidden', open ? 'false' : 'true');
    }
    document.body.classList.toggle('wf-config-open', open);
  }

  /** Settings open in a fixed modal so a tall form never pushes the canvas down. */
  function openNodeConfig(node) {
    if (!node || !configCard) return;
    if (isEdgeConfigOpen()) closeEdgeConfig();
    if (!selected || selected.type !== 'node' || selected.key !== node.key) {
      select({ type: 'node', key: node.key });
    }
    fillNodeConfig(node);
    setWorkflowModal(configCard, true);
    if (nodeNameInput) {
      try { nodeNameInput.focus({ preventScroll: true }); } catch (e) { nodeNameInput.focus(); }
    }
  }

  function closeNodeConfig() {
    if (!configCard || !isConfigOpen()) return;
    setWorkflowModal(configCard, false);
  }

  function hideNodeMenu() {
    if (nodeMenu) nodeMenu.hidden = true;
  }

  function showNodeMenu(x, y) {
    if (!nodeMenu) return;
    hideEdgeMenu();
    nodeMenu.hidden = false;
    var rect = nodeMenu.getBoundingClientRect();
    var left = Math.max(8, Math.min(x, window.innerWidth - rect.width - 8));
    var top = Math.max(8, Math.min(y, window.innerHeight - rect.height - 8));
    nodeMenu.style.left = left + 'px';
    nodeMenu.style.top = top + 'px';
  }

  function isEdgeConfigOpen() {
    return !!edgeConfigCard && edgeConfigCard.classList.contains('open');
  }

  function syncEdgeConfig() {
    var condition = edgeConfigIndex >= 0 && edges[edgeConfigIndex]
      ? (edges[edgeConfigIndex].condition || 'SUCCESS') : 'SUCCESS';
    document.querySelectorAll('#wf-edge-config-conditions .seg-btn').forEach(function (btn) {
      btn.classList.toggle('is-active', btn.getAttribute('data-condition') === condition);
    });
  }

  function openEdgeConfig(index) {
    if (!edgeConfigCard || !edges[index]) return;
    if (isConfigOpen()) closeNodeConfig();
    edgeConfigIndex = index;
    select({ type: 'edge', index: index });
    syncEdgeConfig();
    setWorkflowModal(edgeConfigCard, true);
  }

  function closeEdgeConfig() {
    if (!edgeConfigCard || !isEdgeConfigOpen()) return;
    setWorkflowModal(edgeConfigCard, false);
    edgeConfigIndex = -1;
  }

  function hideEdgeMenu() {
    if (edgeMenu) edgeMenu.hidden = true;
    edgeMenuIndex = -1;
  }

  function syncEdgeMenu() {
    if (!edgeMenu) return;
    var condition = edgeMenuIndex >= 0 && edges[edgeMenuIndex]
      ? (edges[edgeMenuIndex].condition || 'SUCCESS') : 'SUCCESS';
    edgeMenu.querySelectorAll('[data-condition]').forEach(function (btn) {
      var active = btn.getAttribute('data-condition') === condition;
      btn.classList.toggle('is-active', active);
      btn.setAttribute('aria-checked', active ? 'true' : 'false');
    });
  }

  function showEdgeMenu(x, y, index) {
    if (!edgeMenu || !edges[index]) return;
    hideNodeMenu();
    edgeMenuIndex = index;
    syncEdgeMenu();
    edgeMenu.hidden = false;
    var rect = edgeMenu.getBoundingClientRect();
    var left = Math.max(8, Math.min(x, window.innerWidth - rect.width - 8));
    var top = Math.max(8, Math.min(y, window.innerHeight - rect.height - 8));
    edgeMenu.style.left = left + 'px';
    edgeMenu.style.top = top + 'px';
  }

  function setEdgeCondition(index, condition) {
    if (!edges[index]) return;
    if (edges[index].condition !== condition) {
      edges[index].condition = condition;
      markDirty();
      commitHistory();
    }
    drawEdges();
    syncEdgeToolbar();
    if (isEdgeConfigOpen()) syncEdgeConfig();
  }

  function deleteEdgeAt(index) {
    if (index < 0 || !edges[index]) return;
    edges.splice(index, 1);
    markDirty();
    commitHistory();
    closeEdgeConfig();
    hideEdgeMenu();
    select(null);
  }

  /**
   * The stored webhook is never sent to the browser: an untouched field keeps it (payload
   * null), typing replaces it, and ✕ clears it. The placeholder tells the two states apart.
   */
  var notifyUrlBlankPlaceholder = notifyUrl ? notifyUrl.placeholder : '';

  function syncHttpHeaders(node) {
    if (!httpHeaders) return;
    var stored = !!(node && node.httpHeadersSet && node.httpHeaders === undefined);
    httpHeaders.placeholder = stored
      ? label('httpHeadersSetPlaceholder') : label('httpHeadersPlaceholder');
    if (httpHeadersClear) httpHeadersClear.hidden = !stored;
  }

  function syncNotifyUrl(node, keepValue) {
    if (!notifyUrl) return;
    var stored = !!(node && node.notifyWebhookSet && node.notifyWebhookUrl === undefined);
    if (!keepValue) {
      notifyUrl.value = node && node.notifyWebhookUrl !== undefined
        ? node.notifyWebhookUrl : '';
    }
    notifyUrl.placeholder = stored
      ? ((window.wfLabels && window.wfLabels.webhookSetPlaceholder) || '')
      : notifyUrlBlankPlaceholder;
    notifyUrlClear.hidden = !stored;
  }

  function select(value, skipEdgeRedraw) {
    selected = value;
    var keys = selectionNodeKeys(value);
    world.querySelectorAll('.wf-node').forEach(function (el) {
      el.classList.toggle('is-selected',
        keys.indexOf(el.getAttribute('data-key')) >= 0);
    });
    svg.querySelectorAll('.wf-edge-g').forEach(function (group) {
      var idx = parseInt(group.getAttribute('data-edge-index'), 10);
      group.classList.toggle('is-selected',
        !!value && value.type === 'edge' && idx === value.index);
    });
    if (isConfigOpen()) {
      var pickedNode = value && value.type === 'node' ? selectedNode() : null;
      if (pickedNode) fillNodeConfig(pickedNode);
      else closeNodeConfig();
    }
    if (isEdgeConfigOpen()
        && !(value && value.type === 'edge' && value.index === edgeConfigIndex)) {
      closeEdgeConfig();
    }
    if (!skipEdgeRedraw) drawEdges();
    syncEdgeToolbar();
  }

  function bindNode(el, node, inPort, outPort) {
    el.addEventListener('dblclick', function (event) {
      if (event.target === inPort || event.target === outPort) return;
      event.preventDefault();
      event.stopPropagation();
      hideNodeMenu();
      disarm();
      select({ type: 'node', key: node.key });
      openNodeConfig(node);
    });
    el.addEventListener('contextmenu', function (event) {
      if (event.target === inPort || event.target === outPort) return;
      event.preventDefault();
      event.stopPropagation();
      disarm();
      if (!isNodeSelected(node.key)) {
        select({ type: 'node', key: node.key });
      }
      showNodeMenu(event.clientX, event.clientY);
    });
    el.addEventListener('mousedown', function (event) {
      if (event.target === inPort || event.target === outPort) return;
      if (event.button !== 0) { event.stopPropagation(); return; }
      event.stopPropagation();
      // Clicking a node body (to select or drag it) cancels a half-started link; clicking
      // an input port is handled above and must keep the link alive until mouseup.
      disarm();
      if (event.shiftKey || event.ctrlKey || event.metaKey) {
        event.preventDefault();
        var toggled = selectedNodeKeys();
        var at = toggled.indexOf(node.key);
        if (at >= 0) toggled.splice(at, 1);
        else toggled.push(node.key);
        selectNodes(toggled);
        return;
      }
      if (!isNodeSelected(node.key)) {
        select({ type: 'node', key: node.key });
      }
      var dragKeys = selectedNodeKeys();
      var origins = {};
      dragKeys.forEach(function (key) {
        var item = nodeByKey(key);
        if (item) origins[key] = { x: item.x, y: item.y, el: nodeEl(key) };
      });
      var startX = event.clientX;
      var startY = event.clientY;
      var moved = false;
      function move(ev) {
        var dx = Math.round((ev.clientX - startX) / view.z / 10) * 10;
        var dy = Math.round((ev.clientY - startY) / view.z / 10) * 10;
        var changed = false;
        dragKeys.forEach(function (key) {
          var item = nodeByKey(key);
          var origin = origins[key];
          if (!item || !origin) return;
          var nextX = origin.x + dx;
          var nextY = origin.y + dy;
          if (item.x === nextX && item.y === nextY) return;
          item.x = nextX;
          item.y = nextY;
          if (origin.el) {
            origin.el.style.left = nextX + 'px';
            origin.el.style.top = nextY + 'px';
          }
          changed = true;
        });
        if (changed) {
          moved = true;
          markDirty();
          refreshEdgeGeometry();
        }
      }
      function up() {
        document.removeEventListener('mousemove', move);
        document.removeEventListener('mouseup', up);
        if (moved) commitHistory();
      }
      document.addEventListener('mousemove', move);
      document.addEventListener('mouseup', up);
    });
    outPort.addEventListener('mousedown', function (event) {
      startLink(node, outPort, event);
    });
    // Clicking an input port (to finish a click-armed link or just by accident) must not
    // bubble to the canvas pan handler and clear the selection before mouseup connects.
    inPort.addEventListener('mousedown', function (event) {
      event.stopPropagation();
    });
    inPort.addEventListener('mouseup', function (event) {
      event.stopPropagation();
      if (event.button !== 0 || !pendingFrom) return;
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
        markDirty();
        commitHistory();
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
    if (event.button !== 0) {
      event.stopPropagation();
      return;
    }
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
    var from = nodeByKey(pendingFrom);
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

  /** Shift+drag on empty canvas draws a marquee and selects intersecting nodes. */
  function startMarquee(event) {
    event.preventDefault();
    disarm();
    var rect = canvas.getBoundingClientRect();
    var startX = event.clientX;
    var startY = event.clientY;
    var additive = event.ctrlKey || event.metaKey;
    var baseKeys = additive ? selectedNodeKeys() : [];
    var box = document.createElement('div');
    box.className = 'wf-marquee';
    canvas.appendChild(box);
    var moved = false;
    function update(ev) {
      var left = Math.min(startX, ev.clientX) - rect.left;
      var top = Math.min(startY, ev.clientY) - rect.top;
      var width = Math.abs(ev.clientX - startX);
      var height = Math.abs(ev.clientY - startY);
      box.style.left = left + 'px';
      box.style.top = top + 'px';
      box.style.width = width + 'px';
      box.style.height = height + 'px';
      if (width > 3 || height > 3) moved = true;
    }
    function up(ev) {
      document.removeEventListener('mousemove', update);
      document.removeEventListener('mouseup', up);
      if (box.parentNode) box.parentNode.removeChild(box);
      if (!moved) {
        if (!additive) select(null);
        return;
      }
      var leftWorld = (Math.min(startX, ev.clientX) - rect.left - view.x) / view.z;
      var topWorld = (Math.min(startY, ev.clientY) - rect.top - view.y) / view.z;
      var rightWorld = (Math.max(startX, ev.clientX) - rect.left - view.x) / view.z;
      var bottomWorld = (Math.max(startY, ev.clientY) - rect.top - view.y) / view.z;
      var keys = baseKeys.slice();
      nodes.forEach(function (item) {
        var el = nodeEl(item.key);
        var h = el ? el.offsetHeight : 64;
        if (item.x < rightWorld && item.x + NODE_W > leftWorld
            && item.y < bottomWorld && item.y + h > topWorld
            && keys.indexOf(item.key) < 0) {
          keys.push(item.key);
        }
      });
      selectNodes(keys);
    }
    document.addEventListener('mousemove', update);
    document.addEventListener('mouseup', up);
    update(event);
  }

  // 画布空白处拖动平移；Shift+拖动空白处框选多个节点；滚轮围绕指针缩放。
  canvas.addEventListener('mousedown', function (event) {
    if (event.target !== canvas && event.target !== world && event.target !== svg) {
      if (!event.shiftKey) select(null);
      return;
    }
    if (event.button === 0 && event.shiftKey) {
      startMarquee(event);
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

  /* 全屏画布：先加 CSS 视口全屏类（弹窗/菜单层级仍在画布之上），再尝试把
     documentElement 切到浏览器原生全屏（覆盖整个屏幕）。原生全屏失败或浏览器不支持时
     自动停留在 CSS 全屏；目标必须是 documentElement 而不是画布卡，否则挂在 body 下的
     节点设置弹窗会被全屏子树遮住。 */
  function nativeFullscreenElement() {
    return document.fullscreenElement || document.webkitFullscreenElement || null;
  }

  function syncFullscreenButton() {
    if (!fullscreenBtn) return;
    fullscreenBtn.setAttribute('aria-pressed', focusMode ? 'true' : 'false');
    fullscreenBtn.title = focusMode
      ? (label('fullscreenExitHint') || '')
      : (label('fullscreenHint') || '');
    if (fullscreenLabel) {
      fullscreenLabel.textContent = focusMode
        ? (label('fullscreenExit') || 'Exit fullscreen')
        : (label('fullscreen') || 'Fullscreen');
    }
    var use = fullscreenBtn.querySelector('use');
    if (use) {
      use.setAttribute('href', iconRef(focusMode
          ? 'arrows-angle-contract' : 'arrows-angle-expand'));
    }
  }

  function refreshCanvasLayout() {
    function run() {
      applyView();
      renderMinimap();
    }
    if (typeof window.requestAnimationFrame === 'function') {
      window.requestAnimationFrame(run);
    } else {
      run();
    }
  }

  function enterFocusMode() {
    if (focusMode) return;
    focusMode = true;
    document.body.classList.add('wf-canvas-fullscreen');
    syncFullscreenButton();
    refreshCanvasLayout();
    var root = document.documentElement;
    var request = root.requestFullscreen || root.webkitRequestFullscreen;
    if (request) {
      try {
        var result = request.call(root);
        if (result && typeof result.catch === 'function') result.catch(function () {});
      } catch (e) {
        // Browser refused or unsupported: keep the CSS viewport overlay.
      }
    }
  }

  function exitFocusMode() {
    if (!focusMode) return;
    closeAddPopover();
    focusMode = false;
    document.body.classList.remove('wf-canvas-fullscreen');
    syncFullscreenButton();
    refreshCanvasLayout();
  }

  function leaveNativeFullscreen() {
    if (!nativeFullscreenElement()) return;
    var exit = document.exitFullscreen || document.webkitExitFullscreen;
    if (!exit) return;
    try {
      var result = exit.call(document);
      if (result && typeof result.catch === 'function') result.catch(function () {});
    } catch (e) {
      // Already left native fullscreen.
    }
  }

  function toggleFocusMode() {
    if (focusMode) {
      exitFocusMode();
      leaveNativeFullscreen();
    } else {
      enterFocusMode();
    }
  }

  function handleFullscreenChange() {
    // Esc or the OS leaves native fullscreen first; drop the CSS overlay to match.
    if (focusMode && !nativeFullscreenElement()) exitFocusMode();
  }
  document.addEventListener('fullscreenchange', handleFullscreenChange);
  document.addEventListener('webkitfullscreenchange', handleFullscreenChange);
  if (fullscreenBtn) fullscreenBtn.addEventListener('click', toggleFocusMode);

  document.getElementById('wf-zoom-reset').addEventListener('click', function () {
    view = { x: 40, y: 30, z: 1 };
    applyView();
  });

  /** Scales and centers the view so every node is visible (used by the toolbar and auto layout). */
  function fitView() {
    if (!nodes.length) {
      view = { x: 40, y: 30, z: 1 };
      applyView();
      return;
    }
    var minX = Infinity, minY = Infinity, maxX = -Infinity, maxY = -Infinity;
    nodes.forEach(function (node) {
      var el = nodeEl(node.key);
      var h = el ? el.offsetHeight : 58;
      minX = Math.min(minX, node.x);
      minY = Math.min(minY, node.y);
      maxX = Math.max(maxX, node.x + NODE_W);
      maxY = Math.max(maxY, node.y + h);
    });
    var rect = canvas.getBoundingClientRect();
    if (!rect.width || !rect.height) return;
    var pad = 40;
    var w = Math.max(1, maxX - minX);
    var h = Math.max(1, maxY - minY);
    var z = Math.min(1.3, Math.max(0.4,
      Math.min((rect.width - pad * 2) / w, (rect.height - pad * 2) / h)));
    view.z = z;
    view.x = (rect.width - w * z) / 2 - minX * z;
    view.y = (rect.height - h * z) / 2 - minY * z;
    applyView();
  }

  /** Simple Kahn check; the server still owns the authoritative validation. */
  function graphHasCycle() {
    var indeg = {};
    var adj = {};
    var i;
    for (i = 0; i < nodes.length; i++) {
      indeg[nodes[i].key] = 0;
      adj[nodes[i].key] = [];
    }
    for (i = 0; i < edges.length; i++) {
      var from = edges[i].from, to = edges[i].to;
      if (indeg[from] === undefined || indeg[to] === undefined) continue;
      adj[from].push(to);
      indeg[to] += 1;
    }
    var queue = [];
    Object.keys(indeg).forEach(function (k) { if (indeg[k] === 0) queue.push(k); });
    var visited = 0;
    for (i = 0; i < queue.length; i++) {
      visited++;
      adj[queue[i]].forEach(function (next) {
        indeg[next] -= 1;
        if (indeg[next] === 0) queue.push(next);
      });
    }
    return visited !== nodes.length;
  }

  function updateCycleWarning() {
    if (!cycleWarn) return;
    cycleWarn.hidden = !graphHasCycle();
  }

  function applySearch() {
    if (!searchInput) return;
    var q = searchInput.value.trim().toLowerCase();
    var hits = [];
    var byKey = {};
    nodes.forEach(function (n) { byKey[n.key] = n; });
    world.querySelectorAll('.wf-node').forEach(function (el) {
      var key = el.getAttribute('data-key');
      var node = byKey[key];
      var hay = node ? (nameOf(node) + ' ' + defaultNameOf(node) + ' '
        + (node.kind || 'TASK')).toLowerCase() : '';
      var hit = !!q && hay.indexOf(q) >= 0;
      el.classList.toggle('is-search-hit', hit);
      if (hit && node) hits.push(node);
    });
    if (searchStatus) {
      searchStatus.hidden = !q;
      if (q) {
        searchStatus.textContent = hits.length
          ? String(hits.length)
          : (label('searchNoMatch') || '—');
      }
    }
    return hits;
  }

  function centerNode(node) {
    if (!node) return;
    var el = nodeEl(node.key);
    var h = el ? el.offsetHeight : 58;
    var rect = canvas.getBoundingClientRect();
    view.x = rect.width / 2 - (node.x + NODE_W / 2) * view.z;
    view.y = rect.height / 2 - (node.y + h / 2) * view.z;
    applyView();
  }

  var minimapFrame = 0;
  function scheduleMinimap() {
    if (!minimapSvg || minimapFrame) return;
    if (typeof window.requestAnimationFrame !== 'function') {
      renderMinimap();
      return;
    }
    minimapFrame = window.requestAnimationFrame(function () {
      minimapFrame = 0;
      renderMinimap();
    });
  }

  function renderMinimap() {
    if (!minimapSvg) return;
    var rect = canvas.getBoundingClientRect();
    if (!rect.width || !rect.height) return;
    var vx = -view.x / view.z;
    var vy = -view.y / view.z;
    var vw = rect.width / view.z;
    var vh = rect.height / view.z;
    var minX = vx, minY = vy, maxX = vx + vw, maxY = vy + vh;
    var heights = {};
    nodes.forEach(function (node) {
      var el = nodeEl(node.key);
      var h = el ? el.offsetHeight : 58;
      heights[node.key] = h;
      minX = Math.min(minX, node.x);
      minY = Math.min(minY, node.y);
      maxX = Math.max(maxX, node.x + NODE_W);
      maxY = Math.max(maxY, node.y + h);
    });
    var pad = 40;
    minX -= pad; minY -= pad; maxX += pad; maxY += pad;
    var W = 160, H = 100;
    var scale = Math.min(W / Math.max(1, maxX - minX), H / Math.max(1, maxY - minY));
    var ox = (W - (maxX - minX) * scale) / 2;
    var oy = (H - (maxY - minY) * scale) / 2;
    minimapSvg.__map = { minX: minX, minY: minY, scale: scale, ox: ox, oy: oy };
    var ns = 'http://www.w3.org/2000/svg';
    minimapSvg.innerHTML = '';
    var vp = document.createElementNS(ns, 'rect');
    vp.setAttribute('class', 'wf-minimap-viewport');
    vp.setAttribute('x', (ox + (vx - minX) * scale).toFixed(1));
    vp.setAttribute('y', (oy + (vy - minY) * scale).toFixed(1));
    vp.setAttribute('width', Math.max(4, vw * scale).toFixed(1));
    vp.setAttribute('height', Math.max(4, vh * scale).toFixed(1));
    minimapSvg.appendChild(vp);
    var selectedKeys = selectedNodeKeys();
    nodes.forEach(function (node) {
      var h = heights[node.key] || 58;
      var r = document.createElementNS(ns, 'rect');
      r.setAttribute('class', 'wf-minimap-node'
        + (selectedKeys.indexOf(node.key) >= 0 ? ' is-selected' : ''));
      r.setAttribute('x', (ox + (node.x - minX) * scale).toFixed(1));
      r.setAttribute('y', (oy + (node.y - minY) * scale).toFixed(1));
      r.setAttribute('width', Math.max(3, NODE_W * scale).toFixed(1));
      r.setAttribute('height', Math.max(2, h * scale).toFixed(1));
      minimapSvg.appendChild(r);
    });
  }

  // Live syntax check for condition and WAIT_UNTIL expressions (server parser is authoritative).
  var exprValidateTimer = null;
  function validateExprLive(expr, statusEl, kind, inputEl) {
    if (!statusEl) return;
    if (!expr || !expr.trim()) {
      statusEl.hidden = true;
      return;
    }
    if (exprValidateTimer) clearTimeout(exprValidateTimer);
    exprValidateTimer = setTimeout(function () {
      exprValidateTimer = null;
      fetch(window.wfConditionCheckUrl || '/etl/workflows/condition-check', {
        method: 'POST', headers: postHeaders(), body: JSON.stringify({ expr: expr })
      }).then(function (r) { return r.json(); }).then(function (b) {
        var node = selectedNode();
        if (!node || node.kind !== kind || !inputEl || inputEl.value.trim() !== expr) return;
        statusEl.hidden = false;
        statusEl.className = 'help ' + (b && b.ok ? 'wf-ok' : 'wf-bad');
        statusEl.textContent = (b && b.ok) ? label('condValid')
          : ((b && b.error) || label('condInvalid'));
      }).catch(function () { /* offline check is only a hint */ });
    }, 350);
  }
  function validateConditionLive(expr) {
    validateExprLive(expr, exprStatus, 'CONDITION', exprInput);
  }
  function validatePollLive(expr) {
    validateExprLive(expr, pollExprStatus, 'WAIT_UNTIL', pollExprInput);
  }

  // 节点失败重试次数在节点设置弹窗内修改，范围 0–10，与服务端保存时的收敛一致。
  if (retryInput) {
    retryInput.addEventListener('change', function () {
      var node = selectedNode();
      if (!node) { return; }
      if (node.kind === 'CONDITION' || node.kind === 'WAIT' || node.kind === 'WAIT_UNTIL'
          || node.kind === 'SET_VAR') {
        retryInput.value = '0';
        return;
      }
      var nextRetry = normalizeRetry(retryInput.value);
      if (node.retry !== nextRetry) {
        node.retry = nextRetry;
        markDirty();
        commitHistory();
      }
      retryInput.value = String(node.retry);
      var keep = selectedNodeKeys();
      renderNodes();
      keep.forEach(function (key) {
        var el = nodeEl(key);
        if (el) el.classList.add('is-selected');
      });
      if (searchInput && searchInput.value.trim()) applySearch();
      drawEdges();
      syncEdgeToolbar();
    });
  }

  // 节点设置写回当前选中的节点对象；保存时随整图 JSON 提交。
  function touched() {
    markDirty();
    scheduleHistory();
  }
  if (nodeNameInput) {
    nodeNameInput.addEventListener('input', function () {
      var node = selectedNode();
      if (!node) return;
      node.name = nodeNameInput.value;
      updateNodeTitle(node);
      if (searchInput && searchInput.value.trim()) applySearch();
      touched();
    });
  }
  if (exprInput) {
    exprInput.addEventListener('input', function () {
      var node = selectedNode();
      if (node && node.kind === 'CONDITION') {
        node.conditionExpr = exprInput.value;
        touched();
        validateConditionLive(exprInput.value.trim());
      }
    });
  }
  if (scriptConn) {
    scriptConn.addEventListener('change', function () {
      var node = selectedNode();
      if (node && (node.kind === 'SCRIPT' || node.kind === 'QUERY'
          || node.kind === 'WAIT_UNTIL')) {
        node.scriptConnectionId = scriptConn.value;
        updateScriptWarning(node);
        markDirty();
        commitHistory();
      }
    });
  }
  if (scriptSql) {
    scriptSql.addEventListener('input', function () {
      var node = selectedNode();
      if (node && (node.kind === 'SCRIPT' || node.kind === 'QUERY'
          || node.kind === 'WAIT_UNTIL')) {
        node.scriptSql = scriptSql.value;
        touched();
      }
    });
  }
    if (varNameInput) {
      varNameInput.addEventListener('input', function () {
        var node = selectedNode();
        if (node && node.kind === 'SET_VAR') {
          node.variableName = varNameInput.value;
          touched();
        }
      });
    }
    if (varValueInput) {
      varValueInput.addEventListener('input', function () {
        var node = selectedNode();
        if (node && node.kind === 'SET_VAR') {
          node.variableValue = varValueInput.value;
          touched();
        }
      });
    }
    if (queryOutputInput) {
      queryOutputInput.addEventListener('input', function () {
        var node = selectedNode();
        if (node && node.kind === 'QUERY') {
          node.queryOutputName = queryOutputInput.value;
          touched();
        }
      });
    }
    if (waitSecondsInput) {
      waitSecondsInput.addEventListener('input', function () {
        var node = selectedNode();
        if (node && node.kind === 'WAIT') {
          node.delaySeconds = waitSecondsInput.value;
          touched();
        }
      });
    }
    if (bypassedInput) {
      bypassedInput.addEventListener('change', function () {
        var node = selectedNode();
        if (!node) return;
        node.bypassed = bypassedInput.checked;
        markDirty();
        commitHistory();
        renderNodes();
        var keep = selectedNodeKeys();
        keep.forEach(function (key) {
          var el = nodeEl(key);
          if (el) el.classList.add('is-selected');
        });
        if (searchInput && searchInput.value.trim()) applySearch();
        drawEdges();
        syncEdgeToolbar();
      });
    }
    if (pollExprInput) {
      pollExprInput.addEventListener('input', function () {
        var node = selectedNode();
        if (node && node.kind === 'WAIT_UNTIL') {
          node.conditionExpr = pollExprInput.value;
          touched();
          validatePollLive(pollExprInput.value.trim());
        }
      });
    }
    if (pollIntervalInput) {
      pollIntervalInput.addEventListener('input', function () {
        var node = selectedNode();
        if (node && node.kind === 'WAIT_UNTIL') {
          node.delaySeconds = pollIntervalInput.value;
          touched();
        }
      });
    }
    if (pollTimeoutInput) {
      pollTimeoutInput.addEventListener('input', function () {
        var node = selectedNode();
        if (node && node.kind === 'WAIT_UNTIL') {
          node.timeoutSeconds = pollTimeoutInput.value;
          touched();
        }
      });
    }
    if (notifyChannel) {
      notifyChannel.addEventListener('change', function () {
        var node = selectedNode();
        if (node && node.kind === 'NOTIFY') {
          node.notifyChannel = notifyChannel.value;
          if (notifyWebhookFields) {
            notifyWebhookFields.hidden = notifyChannel.value === 'EMAIL';
          }
          markDirty();
          commitHistory();
        }
      });
    }
    if (httpMethod) {
      httpMethod.addEventListener('change', function () {
        var node = selectedNode();
        if (node && node.kind === 'HTTP') {
          node.httpMethod = httpMethod.value;
          markDirty();
          commitHistory();
        }
      });
      httpUrl.addEventListener('input', function () {
        var node = selectedNode();
        if (node && node.kind === 'HTTP') {
          node.httpUrl = httpUrl.value;
          touched();
        }
      });
      httpBody.addEventListener('input', function () {
        var node = selectedNode();
        if (node && node.kind === 'HTTP') {
          node.httpBody = httpBody.value;
          touched();
        }
      });
      httpHeaders.addEventListener('input', function () {
        var node = selectedNode();
        if (node && node.kind === 'HTTP') {
          node.httpHeaders = httpHeaders.value;
          syncHttpHeaders(node);
          touched();
        }
      });
      httpHeadersClear.addEventListener('click', function () {
        var node = selectedNode();
        if (node && node.kind === 'HTTP') {
          node.httpHeaders = '';
          node.httpHeadersSet = false;
          syncHttpHeaders(node);
          markDirty();
          commitHistory();
        }
      });
      [[httpExpectStatus, 'httpExpectStatus'], [httpExtractName, 'httpExtractName'],
       [httpExtractPath, 'httpExtractPath'], [httpAssertPath, 'httpAssertPath'],
       [httpAssertValue, 'httpAssertValue']].forEach(function (pair) {
        if (!pair[0]) return;
        pair[0].addEventListener('input', function () {
          var node = selectedNode();
          if (node && node.kind === 'HTTP') {
            node[pair[1]] = pair[0].value;
            touched();
          }
        });
      });
      if (httpTestBtn) {
        httpTestBtn.addEventListener('click', function () {
          var node = selectedNode();
          if (!node || node.kind !== 'HTTP') return;
          var payload = {
            kind: 'HTTP',
            httpMethod: httpMethod.value,
            httpUrl: httpUrl.value,
            httpHeaders: httpHeaders.value,
            httpBody: httpBody.value,
            httpExpectStatus: httpExpectStatus ? httpExpectStatus.value : '',
            httpExtractName: httpExtractName ? httpExtractName.value : '',
            httpExtractPath: httpExtractPath ? httpExtractPath.value : '',
            httpAssertPath: httpAssertPath ? httpAssertPath.value : '',
            httpAssertValue: httpAssertValue ? httpAssertValue.value : ''
          };
          if (!httpHeaders.value.trim() && node.httpHeadersSet
              && node.httpHeaders === undefined) {
            toast(label('httpTestStoredHeaders') || 'Stored headers are not sent in a test');
          }
          var labelOld = httpTestBtn.textContent;
          var testKey = node.key;
          function stillCurrent() {
            var current = selectedNode();
            return isConfigOpen() && current && current.key === testKey
              && current.kind === 'HTTP';
          }
          httpTestBtn.disabled = true;
          httpTestBtn.textContent = label('httpTesting') || '…';
          if (httpTestResult) {
            httpTestResult.className = 'small muted';
            httpTestResult.textContent = label('httpTesting') || '…';
          }
          fetch(window.wfHttpTestUrl || '/etl/workflows/http-test', {
            method: 'POST', headers: postHeaders(), body: JSON.stringify(payload)
          }).then(function (r) {
            return r.json().then(function (b) { return { status: r.status, body: b }; });
          }).then(function (res) {
            if (!stillCurrent()) return;
            var b = res.body || {};
            if (!b.ok) {
              if (httpTestResult) {
                httpTestResult.className = 'small wf-bad';
                httpTestResult.textContent = '✗ ' + (b.error || ('HTTP ' + res.status));
              }
              return;
            }
            var vars = b.outputVars || {};
            var varNames = Object.keys(vars);
            var okTemplate = label('httpTestOk') || 'Test succeeded · HTTP {0} · {1} ms';
            var text = '✓ ' + okTemplate
                .replace('{0}', String(b.status)).replace('{1}', String(b.elapsedMs));
            if (varNames.length) {
              var varsTemplate = label('httpTestVars') || 'Extracted variables: {0}';
              text += ' · ' + varsTemplate.replace('{0}',
                  varNames.map(function (k) { return k + '=' + vars[k]; }).join(', '));
            }
            if (httpTestResult) {
              httpTestResult.className = 'small wf-ok';
              httpTestResult.textContent = text;
            }
          }).catch(function (err) {
            if (stillCurrent() && httpTestResult) {
              httpTestResult.className = 'small wf-bad';
              httpTestResult.textContent = '✗ ' + String(err && err.message ? err.message : err);
            }
          }).then(function () {
            httpTestBtn.disabled = false;
            httpTestBtn.textContent = labelOld;
          });
        });
      }
    }
  if (notifyMsg) {
    notifyMsg.addEventListener('input', function () {
      var node = selectedNode();
      if (node && node.kind === 'NOTIFY') {
        node.notifyMessage = notifyMsg.value;
        touched();
      }
    });
  }
  if (notifyUrl) {
    notifyUrl.addEventListener('input', function () {
      var node = selectedNode();
      if (node && node.kind === 'NOTIFY') {
        // 一旦动过输入框，值就以输入为准（清空文本 = 清除已存地址）；没动过保持
        // undefined，保存时服务端沿用已存密文。keepValue=true：不要回写输入框，
        // 否则光标会被重置到末尾。
        node.notifyWebhookUrl = notifyUrl.value;
        syncNotifyUrl(node, true);
        touched();
      }
    });
  }
  if (notifyUrlClear) {
    notifyUrlClear.addEventListener('click', function () {
      var node = selectedNode();
      if (node && node.kind === 'NOTIFY') {
        node.notifyWebhookUrl = '';
        node.notifyWebhookSet = false;
        syncNotifyUrl(node);
        markDirty();
        commitHistory();
      }
    });
  }
  if (notifyFormat) {
    notifyFormat.addEventListener('change', function () {
      var node = selectedNode();
      if (node && node.kind === 'NOTIFY') {
        node.notifyFormat = notifyFormat.value;
        markDirty();
        commitHistory();
      }
    });
  }
  if (editSelectedBtn) {
    editSelectedBtn.addEventListener('click', function () {
      var list = selectedNodes();
      if (!list.length) { toast(label('noSelectionNode') || 'Select a node first'); return; }
      if (list.length > 1) { toast(label('selectSingleNode') || 'Select a single node to edit'); return; }
      openNodeConfig(list[0]);
    });
  }
  if (configClose) configClose.addEventListener('click', closeNodeConfig);
  if (configDone) configDone.addEventListener('click', closeNodeConfig);
  if (configCard) {
    configCard.addEventListener('mousedown', function (event) {
      if (event.target === configCard
          || (event.target && event.target.hasAttribute
              && event.target.hasAttribute('data-wf-config-close'))) {
        closeNodeConfig();
      }
    });
  }
  if (nodeMenu) {
    nodeMenu.addEventListener('mousedown', function (event) { event.stopPropagation(); });
    if (nodeMenuEdit) {
      nodeMenuEdit.addEventListener('click', function () {
        hideNodeMenu();
        var list = selectedNodes();
        if (list.length === 1) openNodeConfig(list[0]);
        else if (list.length > 1) toast(label('selectSingleNode') || 'Select a single node to edit');
      });
    }
    if (nodeMenuDuplicate) {
      nodeMenuDuplicate.addEventListener('click', function () {
        hideNodeMenu();
        duplicateSelected();
      });
    }
    if (nodeMenuDelete) {
      nodeMenuDelete.addEventListener('click', function () {
        hideNodeMenu();
        deleteSelected();
      });
    }
  }
  if (edgeConfigClose) edgeConfigClose.addEventListener('click', closeEdgeConfig);
  if (edgeConfigDone) edgeConfigDone.addEventListener('click', closeEdgeConfig);
  if (edgeConfigDelete) {
    edgeConfigDelete.addEventListener('click', function () {
      deleteEdgeAt(edgeConfigIndex);
    });
  }
  if (edgeConfigCard) {
    edgeConfigCard.addEventListener('mousedown', function (event) {
      if (event.target === edgeConfigCard
          || (event.target && event.target.hasAttribute
              && event.target.hasAttribute('data-wf-edge-close'))) {
        closeEdgeConfig();
      }
    });
    document.querySelectorAll('#wf-edge-config-conditions .seg-btn').forEach(function (btn) {
      btn.addEventListener('click', function () {
        if (edgeConfigIndex >= 0) {
          setEdgeCondition(edgeConfigIndex, btn.getAttribute('data-condition'));
        }
      });
    });
  }
  if (edgeMenu) {
    edgeMenu.addEventListener('mousedown', function (event) { event.stopPropagation(); });
    edgeMenu.querySelectorAll('[data-condition]').forEach(function (btn) {
      btn.addEventListener('click', function () {
        var index = edgeMenuIndex;
        hideEdgeMenu();
        if (index >= 0) setEdgeCondition(index, btn.getAttribute('data-condition'));
      });
    });
    if (edgeMenuDelete) {
      edgeMenuDelete.addEventListener('click', function () {
        var index = edgeMenuIndex;
        hideEdgeMenu();
        deleteEdgeAt(index);
      });
    }
  }
  document.addEventListener('mousedown', function (event) {
    if (nodeMenu && !nodeMenu.hidden && !nodeMenu.contains(event.target)) hideNodeMenu();
    if (edgeMenu && !edgeMenu.hidden && !edgeMenu.contains(event.target)) hideEdgeMenu();
    if (addPopover && !addPopover.hidden && !addPopover.contains(event.target)
        && (!addNodeBtn || !addNodeBtn.contains(event.target))) {
      closeAddPopover();
    }
  }, true);
  document.addEventListener('contextmenu', function (event) {
    if (nodeMenu && !nodeMenu.hidden && !nodeMenu.contains(event.target)) hideNodeMenu();
    if (edgeMenu && !edgeMenu.hidden && !edgeMenu.contains(event.target)) hideEdgeMenu();
    if (addPopover && !addPopover.hidden && !addPopover.contains(event.target)) {
      closeAddPopover();
    }
  }, true);

  // 连线类型：没有选中连线时设置“下一条连线”的类型；选中连线时直接修改它。
  document.querySelectorAll('#wf-edge-conditions .seg-btn').forEach(function (btn) {
    btn.addEventListener('click', function () {
      var value = btn.getAttribute('data-condition');
      if (selected && selected.type === 'edge' && edges[selected.index]) {
        if (edges[selected.index].condition !== value) {
          edges[selected.index].condition = value;
          markDirty();
          commitHistory();
        }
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
    fitView();
    markDirty();
    commitHistory();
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

  /** Copy the custom name with a unique suffix (server rejects duplicate names). */
  function copyNodeName(src) {
    var base = (src.name || '').trim();
    if (!base) return '';
    var max = 64;
    var suffix = ' ' + (label('copySuffix') || 'copy');
    var candidate = (base + suffix).slice(0, max);
    var used = {};
    nodes.forEach(function (n) {
      if (n.name && String(n.name).trim()) used[String(n.name).trim().toLowerCase()] = true;
    });
    if (!used[candidate.toLowerCase()]) return candidate;
    for (var i = 2; i < 1000; i++) {
      var tail = ' ' + i;
      var trimmed = base.slice(0, Math.max(0, max - tail.length)) + tail;
      if (!used[trimmed.toLowerCase()]) return trimmed;
    }
    return candidate;
  }

  /** Snapshot the visible settings of a built-in node for duplication/paste. */
  function snapshotInternalNode(src) {
    var snap = {
      kind: src.kind,
      name: src.name || '',
      retry: src.retry || 0,
      conditionExpr: src.conditionExpr || '',
      scriptConnectionId: src.scriptConnectionId || '',
      scriptSql: src.scriptSql || '',
      queryOutputName: src.queryOutputName || 'value',
      delaySeconds: src.delaySeconds || '5',
      timeoutSeconds: src.timeoutSeconds || '300',
      variableName: src.variableName || '',
      variableValue: src.variableValue || '',
      bypassed: !!src.bypassed,
      httpMethod: src.httpMethod || 'POST',
      httpUrl: src.httpUrl || '',
      httpBody: src.httpBody || '',
      httpExpectStatus: src.httpExpectStatus || '',
      httpExtractName: src.httpExtractName || '',
      httpExtractPath: src.httpExtractPath || '',
      httpAssertPath: src.httpAssertPath || '',
      httpAssertValue: src.httpAssertValue || '',
      notifyMessage: src.notifyMessage || '',
      notifyFormat: src.notifyFormat || 'AUTO',
      notifyChannel: src.notifyChannel || 'WEBHOOK',
      // Only kept so a paste can warn that server-held secrets were not copied.
      httpHeadersSet: src.httpHeadersSet === true,
      notifyWebhookSet: src.notifyWebhookSet === true
    };
    // Text the user just typed (not stored ciphertext) is part of the visible node
    // settings and belongs on the copy too; only server-held secrets stay behind.
    if (src.httpHeaders !== undefined) snap.httpHeaders = src.httpHeaders;
    if (src.notifyWebhookUrl !== undefined) snap.notifyWebhookUrl = src.notifyWebhookUrl;
    return snap;
  }

  function cloneInternalNode(src, x, y) {
    var copy = snapshotInternalNode(src);
    seq += 1;
    var out = {
      key: 'n' + Date.now() + '_' + seq,
      kind: copy.kind,
      name: copyNodeName(src),
      taskId: '',
      x: x,
      y: y,
      retry: copy.retry,
      conditionExpr: copy.conditionExpr,
      scriptConnectionId: copy.scriptConnectionId,
      scriptSql: copy.scriptSql,
      queryOutputName: copy.queryOutputName,
      delaySeconds: copy.delaySeconds,
      timeoutSeconds: copy.timeoutSeconds,
      variableName: copy.variableName,
      variableValue: copy.variableValue,
      bypassed: copy.bypassed,
      httpMethod: copy.httpMethod,
      httpUrl: copy.httpUrl,
      httpBody: copy.httpBody,
      httpExpectStatus: copy.httpExpectStatus,
      httpExtractName: copy.httpExtractName,
      httpExtractPath: copy.httpExtractPath,
      httpAssertPath: copy.httpAssertPath,
      httpAssertValue: copy.httpAssertValue,
      httpHeadersSet: false,
      notifyMessage: copy.notifyMessage,
      notifyFormat: copy.notifyFormat,
      notifyChannel: copy.notifyChannel,
      notifyWebhookSet: false
    };
    if (copy.httpHeaders !== undefined) out.httpHeaders = copy.httpHeaders;
    if (copy.notifyWebhookUrl !== undefined) out.notifyWebhookUrl = copy.notifyWebhookUrl;
    return out;
  }

  function warnOmittedSecrets(sources) {
    // 密文不下发浏览器，副本拿不到自定义 Webhook/请求头：不说一声用户会以为带过来了。
    var webhookOmitted = false;
    var headersOmitted = false;
    sources.forEach(function (src) {
      if (src.notifyWebhookSet && src.notifyWebhookUrl === undefined) webhookOmitted = true;
      if (src.httpHeadersSet && src.httpHeaders === undefined) headersOmitted = true;
    });
    if (webhookOmitted) toast(label('duplicateWebhookNotCopied'));
    if (headersOmitted) toast(label('duplicateHttpHeadersNotCopied'));
  }

  function splitCopies(list) {
    var internal = [];
    var hadTask = false;
    list.forEach(function (node) {
      if (!node.kind || node.kind === 'TASK') hadTask = true;
      else internal.push(node);
    });
    return { internal: internal, hadTask: hadTask };
  }

  function duplicateSelected() {
    // 静默无反应会让用户以为按钮坏了：没选中节点（或选中的是连线）都说一声。
    var all = selectedNodes();
    if (!all.length) {
      toast(label('noSelectionNode'));
      return;
    }
    var split = splitCopies(all);
    if (!split.internal.length) {
      toast(label('duplicateTaskRefused'));
      return;
    }
    var copies = split.internal.map(function (src) {
      return cloneInternalNode(src, src.x + 40, src.y + 40);
    });
    disarm();
    copies.forEach(function (copy) { nodes.push(copy); });
    markDirty();
    commitHistory();
    render();
    selectNodes(copies.map(function (copy) { return copy.key; }));
    if (split.hadTask) toast(label('copyTaskSkipped'));
    warnOmittedSecrets(split.internal);
  }

  /** Ctrl/Cmd+C: snapshot the selected built-in nodes into the in-page clipboard. */
  function copySelectedNodes() {
    var all = selectedNodes();
    if (!all.length) return false;
    var split = splitCopies(all);
    if (!split.internal.length) {
      toast(label('duplicateTaskRefused'));
      return true;
    }
    var minX = Infinity;
    var minY = Infinity;
    split.internal.forEach(function (node) {
      minX = Math.min(minX, node.x);
      minY = Math.min(minY, node.y);
    });
    clipboardNodes = split.internal.map(function (node) {
      return {
        snap: snapshotInternalNode(node),
        dx: node.x - minX,
        dy: node.y - minY
      };
    });
    if (split.hadTask) toast(label('copyTaskSkipped'));
    else toast(label('nodeCopied') || 'Node copied', 'ok');
    return true;
  }

  /** Ctrl/Cmd+V: paste the in-page clipboard group near the current viewport center. */
  function pasteNodes() {
    if (!clipboardNodes || !clipboardNodes.length) return false;
    closeAddPopover();
    var rect = canvas.getBoundingClientRect();
    var cx = rect.width ? (rect.width / 2 - view.x) / view.z : 40;
    var cy = rect.height ? (rect.height / 2 - view.y) / view.z : 40;
    var groupW = 0;
    var groupH = 0;
    clipboardNodes.forEach(function (item) {
      groupW = Math.max(groupW, item.dx + NODE_W);
      groupH = Math.max(groupH, item.dy + 64);
    });
    function groupOverlaps(x, y) {
      return clipboardNodes.some(function (item) {
        return placementOverlaps(x + item.dx, y + item.dy);
      });
    }
    var baseX = Math.round((cx - groupW / 2) / 10) * 10;
    var baseY = Math.round((cy - groupH / 2) / 10) * 10;
    for (var tries = 0; tries < 60 && groupOverlaps(baseX, baseY); tries++) {
      baseX += 24;
      baseY += 24;
    }
    disarm();
    var copies = [];
    clipboardNodes.forEach(function (item) {
      var copy = cloneInternalNode(item.snap, baseX + item.dx, baseY + item.dy);
      nodes.push(copy);
      copies.push(copy);
    });
    markDirty();
    commitHistory();
    render();
    selectNodes(copies.map(function (copy) { return copy.key; }));
    warnOmittedSecrets(clipboardNodes.map(function (item) { return item.snap; }));
    return true;
  }

  /** Default shape of a newly created built-in node (drag-drop and toolbar picker). */
  function createBuiltinNode(kind, x, y) {
    seq += 1;
    return {
      key: 'n' + Date.now() + '_' + seq,
      kind: kind,
      name: '',
      taskId: '',
      x: x,
      y: y,
      retry: 0,
      // A new condition starts with the most common check; blank would fail save.
      conditionExpr: kind === 'CONDITION' ? 'rowsWritten > 0'
        : (kind === 'WAIT_UNTIL' ? 'var.value != ""' : ''),
      scriptConnectionId: '',
      scriptSql: '',
      queryOutputName: 'value',
      delaySeconds: (kind === 'WAIT' || kind === 'WAIT_UNTIL') ? '5' : '',
      timeoutSeconds: kind === 'WAIT_UNTIL' ? '300' : '',
      variableName: '',
      variableValue: '',
      bypassed: false,
      httpMethod: 'POST',
      httpUrl: '',
      httpBody: '',
      httpExpectStatus: '',
      httpExtractName: '',
      httpExtractPath: '',
      httpAssertPath: '',
      httpAssertValue: '',
      httpHeadersSet: false,
      notifyMessage: '',
      notifyFormat: 'AUTO',
      notifyChannel: 'WEBHOOK',
      notifyWebhookSet: false
    };
  }

  function createTaskNode(taskId, x, y) {
    seq += 1;
    return {
      key: 'n' + Date.now() + '_' + seq,
      kind: 'TASK',
      name: '',
      taskId: taskId,
      x: x,
      y: y,
      retry: 0,
      conditionExpr: '',
      scriptConnectionId: '',
      scriptSql: '',
      queryOutputName: 'value',
      delaySeconds: '',
      timeoutSeconds: '',
      variableName: '',
      variableValue: '',
      bypassed: false,
      httpMethod: 'POST',
      httpUrl: '',
      httpBody: '',
      httpExpectStatus: '',
      httpExtractName: '',
      httpExtractPath: '',
      httpAssertPath: '',
      httpAssertValue: '',
      httpHeadersSet: false,
      notifyMessage: '',
      notifyFormat: 'AUTO',
      notifyChannel: 'WEBHOOK',
      notifyWebhookSet: false
    };
  }

  /** Shared tail for every "new node" path: disarm, mutate, record history, render. */
  function insertNode(node) {
    // A new node is a fresh operation: an armed link must not survive the re-render
    // (its armed port element is rebuilt, so the state would be invisible).
    disarm();
    nodes.push(node);
    markDirty();
    commitHistory();
    render();
  }

  function nodeHeight(node) {
    var el = nodeEl(node.key);
    return el ? el.offsetHeight : 64;
  }

  function placementOverlaps(x, y) {
    var gap = 12;
    for (var i = 0; i < nodes.length; i++) {
      var n = nodes[i];
      if (x < n.x + NODE_W + gap && x + NODE_W + gap > n.x
          && y < n.y + nodeHeight(n) + gap && y + 64 + gap > n.y) {
        return true;
      }
    }
    return false;
  }

  /** World coordinates at the current viewport center, shifted until it is free. */
  function viewportCenterPosition() {
    var rect = canvas.getBoundingClientRect();
    var cx = rect.width ? (rect.width / 2 - view.x) / view.z : 40;
    var cy = rect.height ? (rect.height / 2 - view.y) / view.z : 40;
    var x = Math.round((cx - NODE_W / 2) / 10) * 10;
    var y = Math.round((cy - 30) / 10) * 10;
    for (var i = 0; i < 60 && placementOverlaps(x, y); i++) {
      x += 24;
      y += 24;
    }
    return { x: x, y: y };
  }

  function addNodeAtCenter(kind, taskId) {
    if (taskId) {
      var already = nodes.some(function (n) {
        return (!n.kind || n.kind === 'TASK') && String(n.taskId) === String(taskId);
      });
      if (already) {
        toast(label('duplicateTaskExists'));
        return false;
      }
    }
    var pos = viewportCenterPosition();
    var node = kind ? createBuiltinNode(kind, pos.x, pos.y)
      : createTaskNode(taskId, pos.x, pos.y);
    insertNode(node);
    select({ type: 'node', key: node.key });
    return true;
  }

  function buildAddPopover() {
    if (!addPopover) return;
    if (addKindsBox) {
      addKindsBox.innerHTML = '';
      document.querySelectorAll('#wf-kind-palette li').forEach(function (li) {
        var kind = li.getAttribute('data-kind');
        if (!kind) return;
        var btn = document.createElement('button');
        btn.type = 'button';
        btn.className = 'wf-add-option';
        btn.setAttribute('data-kind', kind);
        var title = li.getAttribute('title') || '';
        btn.setAttribute('data-default-title', title);
        btn.title = title;
        var badge = li.querySelector('.badge');
        if (badge) btn.appendChild(badge.cloneNode(true));
        var desc = li.querySelector('.wf-palette-desc');
        var descEl = document.createElement('span');
        descEl.className = 'wf-palette-desc';
        descEl.textContent = desc ? desc.textContent.trim() : '';
        btn.appendChild(descEl);
        btn.setAttribute('data-search',
          ((li.textContent || '') + ' ' + title + ' ' + kind).toLowerCase());
        btn.addEventListener('click', function () {
          closeAddPopover();
          addNodeAtCenter(kind, '');
        });
        addKindsBox.appendChild(btn);
      });
    }
    if (addTasksBox) {
      addTasksBox.innerHTML = '';
      document.querySelectorAll('#wf-palette li').forEach(function (li) {
        var taskId = li.getAttribute('data-task-id');
        if (!taskId) return;
        var name = li.getAttribute('data-task-name') || '';
        var btn = document.createElement('button');
        btn.type = 'button';
        btn.className = 'wf-add-option';
        btn.setAttribute('data-task-id', taskId);
        var title = li.getAttribute('title') || name;
        btn.setAttribute('data-default-title', title);
        btn.title = title;
        var badge = li.querySelector('.badge');
        if (badge) btn.appendChild(badge.cloneNode(true));
        var nameEl = document.createElement('span');
        nameEl.className = 'wf-add-option-name';
        nameEl.textContent = name;
        btn.appendChild(nameEl);
        if (li.getAttribute('data-scheduled') === 'true') {
          var sched = document.createElement('span');
          sched.className = 'badge badge-warn';
          sched.textContent = label('scheduled') || '!';
          btn.appendChild(sched);
        }
        btn.setAttribute('data-search',
          ((li.textContent || '') + ' ' + name).toLowerCase());
        btn.addEventListener('click', function () {
          if (btn.disabled) return;
          closeAddPopover();
          addNodeAtCenter('', taskId);
        });
        addTasksBox.appendChild(btn);
      });
    }
  }

  function refreshAddPopover() {
    if (addTasksBox) {
      addTasksBox.querySelectorAll('.wf-add-option').forEach(function (btn) {
        var taskId = btn.getAttribute('data-task-id');
        var used = nodes.some(function (n) {
          return (!n.kind || n.kind === 'TASK') && String(n.taskId) === String(taskId);
        });
        btn.disabled = used;
        btn.title = used
          ? (label('duplicateTaskExists') || btn.getAttribute('data-default-title') || '')
          : (btn.getAttribute('data-default-title') || '');
      });
    }
    filterAddPopover();
  }

  function filterAddPopover() {
    if (!addPopover) return;
    var query = addSearch ? addSearch.value.trim().toLowerCase() : '';
    var kindVisible = 0;
    var taskVisible = 0;
    var hasTasks = false;
    if (addKindsBox) {
      addKindsBox.querySelectorAll('.wf-add-option').forEach(function (btn) {
        var match = !query || (btn.getAttribute('data-search') || '').indexOf(query) >= 0;
        btn.hidden = !match;
        if (match) kindVisible += 1;
      });
    }
    if (addTasksBox) {
      var taskBtns = addTasksBox.querySelectorAll('.wf-add-option');
      hasTasks = taskBtns.length > 0;
      taskBtns.forEach(function (btn) {
        var match = !query || (btn.getAttribute('data-search') || '').indexOf(query) >= 0;
        btn.hidden = !match;
        if (match) taskVisible += 1;
      });
    }
    if (addKindSection) addKindSection.hidden = kindVisible === 0;
    if (addTaskSection) addTaskSection.hidden = query ? taskVisible === 0 : false;
    if (addTaskEmpty) addTaskEmpty.hidden = hasTasks || !!query;
    if (addEmpty) addEmpty.hidden = !(query && kindVisible === 0 && taskVisible === 0);
  }

  function positionAddPopover() {
    if (!addPopover || !addNodeBtn || addPopover.hidden) return;
    var btnRect = addNodeBtn.getBoundingClientRect();
    var popRect = addPopover.getBoundingClientRect();
    var margin = 8;
    var left = Math.min(Math.max(margin, btnRect.left),
      Math.max(margin, window.innerWidth - popRect.width - margin));
    var top = btnRect.bottom + 6;
    if (top + popRect.height > window.innerHeight - margin) {
      top = Math.max(margin, btnRect.top - popRect.height - 6);
    }
    addPopover.style.left = left + 'px';
    addPopover.style.top = top + 'px';
  }

  function openAddPopover() {
    if (!addPopover) return;
    hideNodeMenu();
    hideEdgeMenu();
    if (addSearch) addSearch.value = '';
    addPopover.hidden = false;
    if (addNodeBtn) addNodeBtn.setAttribute('aria-expanded', 'true');
    refreshAddPopover();
    positionAddPopover();
    if (addSearch) {
      try { addSearch.focus({ preventScroll: true }); } catch (e) { addSearch.focus(); }
    }
  }

  function closeAddPopover() {
    if (!addPopover || addPopover.hidden) return;
    addPopover.hidden = true;
    if (addNodeBtn) addNodeBtn.setAttribute('aria-expanded', 'false');
  }

  function toggleAddPopover() {
    if (addPopover && !addPopover.hidden) closeAddPopover();
    else openAddPopover();
  }

  document.getElementById('wf-auto-layout').addEventListener('click', autoLayout);
  document.getElementById('wf-delete-selected').addEventListener('click', deleteSelected);
  if (addNodeBtn) addNodeBtn.addEventListener('click', toggleAddPopover);
  if (addCloseBtn) addCloseBtn.addEventListener('click', closeAddPopover);
  if (addSearch) addSearch.addEventListener('input', filterAddPopover);
  document.addEventListener('keydown', function (event) {
    if (event.key === 'Escape') {
      if (addPopover && !addPopover.hidden) { closeAddPopover(); return; }
      if (isConfigOpen()) { closeNodeConfig(); return; }
      if (isEdgeConfigOpen()) { closeEdgeConfig(); return; }
      if (searchInput && document.activeElement === searchInput && searchInput.value) {
        searchInput.value = '';
        applySearch();
        return;
      }
      hideNodeMenu();
      hideEdgeMenu();
      disarm();
      if (focusMode) { toggleFocusMode(); return; }
      if (selected) select(null);
      return;
    }
    if (isConfigOpen() || isEdgeConfigOpen()) return;
    var target = event.target || {};
    var tag = target.tagName || '';
    var typing = tag === 'INPUT' || tag === 'TEXTAREA' || tag === 'SELECT'
      || target.isContentEditable;
    if (typing) return;
    if ((event.ctrlKey || event.metaKey) && !event.altKey) {
      var key = String(event.key || '').toLowerCase();
      if (key === 'a') {
        if (nodes.length) {
          event.preventDefault();
          selectNodes(nodes.map(function (n) { return n.key; }));
        }
        return;
      }
      if (key === 'c') {
        if (copySelectedNodes()) event.preventDefault();
        return;
      }
      if (key === 'v') {
        if (pasteNodes()) event.preventDefault();
        return;
      }
    }
    var onControl = tag === 'BUTTON' || tag === 'A'
      || (target.closest && !!target.closest('button, a, [role="menuitem"], [role="menu"]'));
    if ((event.key === 'Delete' || event.key === 'Backspace')
        && !event.ctrlKey && !event.metaKey && !event.altKey && !onControl) {
      deleteSelected();
    }
  });

  function deleteSelected() {
    if (!selected) {
      toast(label('noSelection'));
      return;
    }
    var keys = selectedNodeKeys();
    // A link started from a node about to disappear must not stay armed: the next
    // input-port release would otherwise push an edge whose source no longer exists.
    disarm();
    if (keys.length) {
      var removed = {};
      keys.forEach(function (key) { removed[key] = true; });
      nodes = nodes.filter(function (node) { return !removed[node.key]; });
      edges = edges.filter(function (edge) {
        return !removed[edge.from] && !removed[edge.to];
      });
      markDirty();
      commitHistory();
      render();
    } else if (selected.type === 'edge' && edges[selected.index]) {
      edges.splice(selected.index, 1);
      markDirty();
      commitHistory();
    } else {
      toast(label('noSelection'));
      return;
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
    if (taskId) {
      var already = nodes.some(function (n) {
        return (!n.kind || n.kind === 'TASK') && String(n.taskId) === String(taskId);
      });
      if (already) {
        toast(label('duplicateTaskExists'));
        return;
      }
    }
    var rect = canvas.getBoundingClientRect();
    var x = Math.round(((event.clientX - rect.left - view.x) / view.z) / 10) * 10;
    var y = Math.round(((event.clientY - rect.top - view.y) / view.z) / 10) * 10;
    insertNode(builtinKind ? createBuiltinNode(builtinKind, x, y)
      : createTaskNode(taskId, x, y));
  });

  var saveBtn = document.getElementById('wf-save');
  var saveInFlight = false;
  if (fullscreenSaveBtn) {
    fullscreenSaveBtn.addEventListener('click', function () {
      if (!saveBtn.disabled) saveBtn.click();
    });
  }
  // Ctrl/Cmd+S saves without using the browser's "save page" dialog.
  document.addEventListener('keydown', function (event) {
    if (event.defaultPrevented || !(event.ctrlKey || event.metaKey)
        || event.altKey || event.shiftKey) {
      return;
    }
    if (String(event.key || '').toLowerCase() !== 's') return;
    event.preventDefault();
    if (!saveBtn.disabled) saveBtn.click();
  });

  function numberOrNull(value) {
    if (value === '' || value == null) return null;
    var n = parseInt(value, 10);
    return isNaN(n) ? null : n;
  }

  function uiText(key) {
    if (window.JyncUI && window.JyncUI.t) {
      var translated = window.JyncUI.t(key);
      if (translated && translated !== key) { return translated; }
    }
    return key;
  }

  function showSaveError(message) {
    if (window.JyncUI && window.JyncUI.dialog && window.JyncUI.dialog.alert) {
      window.JyncUI.dialog.alert(message, 'danger');
    } else {
      toast(message, 'danger');
    }
  }

  function submitWorkflowSave(clearSchedules) {
    if (saveInFlight) { return; }
    saveInFlight = true;
    var originalHtml = saveBtn.innerHTML;
    saveBtn.disabled = true;
    saveBtn.setAttribute('aria-busy', 'true');
    saveBtn.textContent = uiText('common.loading');

    function restore() {
      saveInFlight = false;
      saveBtn.disabled = false;
      saveBtn.removeAttribute('aria-busy');
      saveBtn.innerHTML = originalHtml;
    }

    var saveSeq = mutationSeq;
    var submittedSnapshot = snapshotGraph();
    var payload = {
      id: workflowId ? Number(workflowId) : null,
      name: document.getElementById('wf-name').value.trim(),
      description: document.getElementById('wf-description').value,
      cronExpression: document.getElementById('wf-cron').value,
      enabled: document.getElementById('wf-enabled').checked,
      concurrencyPolicy: (document.getElementById('wf-concurrency') || {}).value || 'SKIP',
      clearNodeSchedules: clearSchedules,
      nodes: nodes.map(function (node) {
        var kind = node.kind || 'TASK';
        var out = { key: node.key, kind: kind, name: (node.name || '').trim(),
          x: node.x, y: node.y, retry: node.retry || 0,
          bypassed: node.bypassed === true };
        if (kind === 'TASK') {
          out.taskId = Number(node.taskId);
        } else if (kind === 'CONDITION') {
          out.conditionExpr = node.conditionExpr || '';
        } else if (kind === 'SCRIPT' || kind === 'QUERY' || kind === 'WAIT_UNTIL') {
          out.scriptConnectionId = node.scriptConnectionId
            ? Number(node.scriptConnectionId) : null;
          out.scriptSql = node.scriptSql || '';
          if (kind === 'QUERY') out.queryOutputName = node.queryOutputName || 'value';
          if (kind === 'WAIT_UNTIL') {
            out.conditionExpr = node.conditionExpr || '';
            out.delaySeconds = numberOrNull(node.delaySeconds);
            out.timeoutSeconds = numberOrNull(node.timeoutSeconds);
          }
        } else if (kind === 'WAIT') {
          out.delaySeconds = numberOrNull(node.delaySeconds);
        } else if (kind === 'SET_VAR') {
          out.variableName = node.variableName || '';
          out.variableValue = node.variableValue || '';
        } else if (kind === 'HTTP') {
          out.httpMethod = node.httpMethod || 'POST';
          out.httpUrl = node.httpUrl || '';
          out.httpBody = node.httpBody || '';
          out.httpHeaders = node.httpHeaders === undefined ? null : node.httpHeaders;
          out.httpExpectStatus = node.httpExpectStatus || '';
          out.httpExtractName = node.httpExtractName || '';
          out.httpExtractPath = node.httpExtractPath || '';
          out.httpAssertPath = node.httpAssertPath || '';
          out.httpAssertValue = node.httpAssertValue || '';
        } else if (kind === 'NOTIFY') {
          out.notifyMessage = node.notifyMessage || '';
          out.notifyFormat = node.notifyFormat || 'AUTO';
          out.notifyChannel = node.notifyChannel || 'WEBHOOK';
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
    fetch(saveUrl, {
      method: 'POST',
      headers: postHeaders(),
      body: JSON.stringify(payload)
    }).then(function (response) {
      return response.text().then(function (text) {
        var body = null;
        try { body = text ? JSON.parse(text) : null; } catch (e) { body = null; }
        if (!response.ok) {
          restore();
          showSaveError((body && body.error) ? body.error : uiText('error.unexpected'));
          return;
        }
        if (!body || body.id == null) {
          // 会话过期时 fetch 会跟到登录页（HTML），空 body 不是成功。
          restore();
          showSaveError(uiText('error.unexpected'));
          return;
        }
        workflowId = String(body.id);
        savedSnapshot = submittedSnapshot;
        var editUrl = saveUrl.substring(0, saveUrl.length - '/save'.length)
          + '/' + body.id + '/edit';
        if (mutationSeq !== saveSeq) {
          restore();
          try { window.history.replaceState(null, '', editUrl); } catch (ignored) { /* keep */ }
          toast(label('savedWhileEditing')
              || 'Saved an earlier state; newer edits are still unsaved.', 'warn');
          return;
        }
        clearDirty();
        window.location.href = editUrl;
      });
    }).catch(function (err) {
      restore();
      var message = err instanceof TypeError ? uiText('error.network')
          : uiText('error.unexpected');
      showSaveError(message);
    });
  }

  saveBtn.addEventListener('click', function () {
    var name = document.getElementById('wf-name').value.trim();
    if (!name) {
      toast(document.getElementById('wf-name')
        .getAttribute('data-required-message') || 'name', 'warn');
      return;
    }
    var clearSchedules = document.getElementById('wf-clear-schedules').checked;
    var scheduledCount = nodes.filter(function (node) {
      return (!node.kind || node.kind === 'TASK') && taskScheduled[node.taskId];
    }).length;
    if (scheduledCount > 0 && !clearSchedules) {
      var warnEl = document.getElementById('wf-sched-warn');
      var warn = warnEl ? warnEl.textContent.replace('__COUNT__', String(scheduledCount)) : '';
      if (!warn) {
        submitWorkflowSave(clearSchedules);
        return;
      }
      if (window.JyncUI && window.JyncUI.dialog && window.JyncUI.dialog.confirm) {
        window.JyncUI.dialog.confirm(warn, function () {
          submitWorkflowSave(clearSchedules);
        });
      } else if (window.confirm(warn)) {
        submitWorkflowSave(clearSchedules);
      }
      return;
    }
    submitWorkflowSave(clearSchedules);
  });

  ['wf-name', 'wf-description', 'wf-cron', 'wf-enabled', 'wf-clear-schedules',
    'wf-concurrency'].forEach(function (id) {
    var el = document.getElementById(id);
    if (!el) return;
    el.addEventListener('input', markDirty);
    el.addEventListener('change', markDirty);
  });
  window.addEventListener('beforeunload', function (event) {
    if (!dirty) return undefined;
    event.preventDefault();
    event.returnValue = label('unsavedWarn') || '';
    return event.returnValue;
  });

  var fitViewBtn = document.getElementById('wf-fit-view');
  if (fitViewBtn) fitViewBtn.addEventListener('click', fitView);
  if (undoBtn) undoBtn.addEventListener('click', undo);
  if (redoBtn) redoBtn.addEventListener('click', redo);
  if (searchInput) {
    searchInput.addEventListener('input', applySearch);
    searchInput.addEventListener('keydown', function (event) {
      if (event.key !== 'Enter') return;
      event.preventDefault();
      var hits = applySearch();
      if (hits && hits.length) {
        var first = hits[0];
        centerNode(first);
        select({ type: 'node', key: first.key });
      }
    });
  }
  if (minimap && minimapSvg) {
    minimap.addEventListener('mousedown', function (event) {
      event.stopPropagation();
      function jump(ev) {
        var map = minimapSvg.__map;
        if (!map) return;
        var r = minimapSvg.getBoundingClientRect();
        var x = ((ev.clientX - r.left) / Math.max(1, r.width)) * 160;
        var y = ((ev.clientY - r.top) / Math.max(1, r.height)) * 100;
        var worldX = (x - map.ox) / map.scale + map.minX;
        var worldY = (y - map.oy) / map.scale + map.minY;
        var rect = canvas.getBoundingClientRect();
        view.x = rect.width / 2 - worldX * view.z;
        view.y = rect.height / 2 - worldY * view.z;
        applyView();
      }
      jump(event);
      function move(ev) { jump(ev); }
      function up() {
        document.removeEventListener('mousemove', move);
        document.removeEventListener('mouseup', up);
      }
      document.addEventListener('mousemove', move);
      document.addEventListener('mouseup', up);
    });
  }
  document.addEventListener('keydown', function (event) {
    if (isConfigOpen() || isEdgeConfigOpen()) return;
    var target = event.target || {};
    var tag = target.tagName || '';
    if (tag === 'INPUT' || tag === 'TEXTAREA' || tag === 'SELECT'
        || target.isContentEditable) {
      return;
    }
    if (!(event.ctrlKey || event.metaKey)) return;
    var key = String(event.key || '').toLowerCase();
    if (key === 'z') {
      event.preventDefault();
      if (event.shiftKey) redo(); else undo();
    } else if (key === 'y') {
      event.preventDefault();
      redo();
    }
  });
  window.addEventListener('resize', function () {
    scheduleMinimap();
    if (addPopover && !addPopover.hidden) positionAddPopover();
  });
  buildAddPopover();
  scriptConnPicker = enhanceScriptConnPicker(scriptConn);
  applyView();
  syncEdgeToolbar();
  render();
  commitHistory();
  savedSnapshot = history[0] || null;
  updateCycleWarning();
  renderMinimap();
})();
