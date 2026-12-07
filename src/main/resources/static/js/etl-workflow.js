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
  var taskNames = {};
  var taskKinds = {};

  var taskScheduled = {};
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
      y: Number(node.y) || 0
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

  function nameOf(node) {
    return taskNames[node.taskId] || ('#' + node.taskId);
  }

  function applyView() {
    world.style.transform = 'translate(' + view.x + 'px,' + view.y + 'px) scale(' + view.z + ')';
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
      hit.addEventListener('mousedown', function (event) {
        event.stopPropagation();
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
    drawEdges();
    syncEdgeToolbar();
  }

  function bindNode(el, node, inPort, outPort) {
    el.addEventListener('mousedown', function (event) {
      if (event.target === inPort || event.target === outPort) return;
      event.stopPropagation();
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
      event.stopPropagation();
      disarm();
      pendingFrom = node.key;
      outPort.classList.add('is-armed');
    });
    inPort.addEventListener('mouseup', function (event) {
      event.stopPropagation();
      if (!pendingFrom || pendingFrom === node.key) return;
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
    world.querySelectorAll('.wf-port.is-armed').forEach(function (port) {
      port.classList.remove('is-armed');
    });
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
    if ((event.key === 'Delete' || event.key === 'Backspace')
        && event.target.tagName !== 'INPUT' && event.target.tagName !== 'TEXTAREA') {
      deleteSelected();
    }
  });

  function deleteSelected() {
    if (!selected) return;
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
    var rect = canvas.getBoundingClientRect();
    var x = Math.round(((event.clientX - rect.left - view.x) / view.z) / 10) * 10;
    var y = Math.round(((event.clientY - rect.top - view.y) / view.z) / 10) * 10;
    seq += 1;
    nodes.push({ key: 'n' + Date.now() + '_' + seq, taskId: taskId, x: x, y: y });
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
        return { key: node.key, taskId: Number(node.taskId), x: node.x, y: node.y };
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
