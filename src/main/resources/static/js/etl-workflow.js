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
      taskId: node.taskId,
      x: Number(node.x) || 0,
      y: Number(node.y) || 0,
      retry: normalizeRetry(node.retry)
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

  function nameOf(node) {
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
      kind.className = 'badge badge-brand';
      kind.textContent = taskKinds[node.taskId] || 'ETL';
      if (taskScheduled[node.taskId]) {
        var sched = document.createElement('span');
        sched.className = 'badge badge-warn';
        sched.style.marginLeft = '6px';
        sched.textContent = (window.wfLabels && window.wfLabels.scheduled) || '!';
        kind.appendChild(sched);
      }
      if (node.retry > 0) {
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
      retryInput.disabled = !picked;
      retryInput.value = picked ? String(picked.retry || 0) : '0';
    }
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
    if (!selected) return;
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
  canvas.addEventListener('dragover', function (event) {
    event.preventDefault();
  });
  canvas.addEventListener('drop', function (event) {
    var taskId = event.dataTransfer.getData('text/wf-task');
    if (!taskId) return;
    event.preventDefault();
    // Dropping a new task is a fresh operation: an armed link must not survive the
    // re-render (its armed port element is rebuilt, so the state would be invisible).
    disarm();
    var rect = canvas.getBoundingClientRect();
    var x = Math.round(((event.clientX - rect.left - view.x) / view.z) / 10) * 10;
    var y = Math.round(((event.clientY - rect.top - view.y) / view.z) / 10) * 10;
    seq += 1;
    nodes.push({ key: 'n' + Date.now() + '_' + seq, taskId: taskId, x: x, y: y, retry: 0 });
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
      return taskScheduled[node.taskId];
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
        return { key: node.key, taskId: Number(node.taskId), x: node.x, y: node.y,
                 retry: node.retry || 0 };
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
