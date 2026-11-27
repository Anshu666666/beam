// ==========================================================================
// Beam — High-Throughput Concurrent Byte-Range Streaming Engine (app.js)
// Anime.js Motion Paths, Windows XP Byte Packet Streaming, 2D Completion Grid
// ==========================================================================

document.addEventListener('DOMContentLoaded', () => {
  console.log('[beam] DOM fully loaded. Initializing Beam engine...');

  const prefersReducedMotion = window.matchMedia('(prefers-reduced-motion: reduce)').matches;
  const scrollBehavior = prefersReducedMotion ? 'auto' : 'smooth';

  // 1. Elements
  const themeLightBtn = document.getElementById('theme-light-btn');
  const themeDarkBtn = document.getElementById('theme-dark-btn');

  const urlInput = document.getElementById('url-input');
  const workersSlider = document.getElementById('workers-slider');
  const workersVal = document.getElementById('workers-val');
  const chunksSlider = document.getElementById('chunks-slider');
  const chunksVal = document.getElementById('chunks-val');
  const speedLimitSelect = document.getElementById('speed-limit-select');
  const speedLimitBadge = document.getElementById('speed-limit-badge');
  const startBtn = document.getElementById('start-btn');
  const presetBtns = document.querySelectorAll('.preset-pill');

  // Telemetry
  const stageStatusBadge = document.getElementById('stage-status-badge');
  const stageFilename = document.getElementById('stage-filename');
  const masterPercent = document.getElementById('master-percent');
  const masterBytes = document.getElementById('master-bytes');
  const masterSpeed = document.getElementById('master-speed');
  const masterEta = document.getElementById('master-eta');
  const masterFill = document.getElementById('master-fill');

  // Destination Folder & Arena
  const destFolder = document.getElementById('dest-folder');
  const folderFilenameDisplay = document.getElementById('folder-filename-display');
  const folderBytesDisplay = document.getElementById('folder-bytes-display');
  const destFolderTarget = document.getElementById('dest-folder-target');
  const verificationSeal = document.getElementById('verification-seal');
  const packetsIngestedCount = document.getElementById('packets-ingested-count');
  const integrityStatus = document.getElementById('integrity-status');

  // Conduits & Workers Rack
  const conduitsContainer = document.getElementById('conduits-container');
  const conduitsSvg = document.getElementById('conduits-svg');
  const bytePacketsPlane = document.getElementById('byte-packets-plane');
  const workerEntitiesRack = document.getElementById('worker-entities-rack');
  const workersCountBadge = document.getElementById('workers-count-badge');

  // 2D Chunk Completion Matrix
  const matrixGrid = document.getElementById('matrix-grid-viewport');
  const matrixCompletedCount = document.getElementById('matrix-completed-count');
  const matrixCoveragePct = document.getElementById('matrix-coverage-pct');

  // Trace Window
  const traceWindow = document.getElementById('trace-window');
  const clearTraceBtn = document.getElementById('clear-trace-btn');

  // Internal Engine State
  let activeEventSource = null;
  let isDownloading = false;
  let totalPacketsIngested = 0;
  let packetSpawnerInterval = null;
  let completedChunksSet = new Set();
  let currentTotalChunks = 16;

  // 2. Safe Conduit Calculation & Rendering
  function renderConduits(count) {
    if (!conduitsSvg || !conduitsContainer || !destFolderTarget) return;

    conduitsSvg.innerHTML = '';
    const containerRect = conduitsContainer.getBoundingClientRect();
    const targetRect = destFolderTarget.getBoundingClientRect();

    if (containerRect.width === 0) {
      setTimeout(() => renderConduits(count), 100);
      return;
    }

    const x2 = targetRect.left - containerRect.left + targetRect.width / 2;
    const y2 = targetRect.top - containerRect.top + targetRect.height / 2;

    for (let i = 0; i < count; i++) {
      const emitterEl = document.getElementById(`worker-emitter-${i}`);
      if (!emitterEl) continue;

      const emitterRect = emitterEl.getBoundingClientRect();
      const x1 = emitterRect.left - containerRect.left + emitterRect.width / 2;
      const y1 = emitterRect.top - containerRect.top + emitterRect.height / 2;

      const dx = x1 - x2;
      const cp1x = x1 - dx * 0.55;
      const cp1y = y1;
      const cp2x = x2 + dx * 0.45;
      const cp2y = y2;

      const pathData = `M ${x1} ${y1} C ${cp1x} ${cp1y}, ${cp2x} ${cp2y}, ${x2} ${y2}`;

      const path = document.createElementNS('http://www.w3.org/2000/svg', 'path');
      path.setAttribute('id', `conduit-path-${i}`);
      path.setAttribute('class', 'conduit-track');
      path.setAttribute('d', pathData);
      conduitsSvg.appendChild(path);
    }
  }

  // 3. Theme Switcher (Default: Light Mode)
  function setTheme(theme) {
    console.log('[beam] Theme switched to:', theme);
    document.documentElement.setAttribute('data-theme', theme);
    try { localStorage.setItem('beam-theme', theme); } catch (e) {}

    if (themeLightBtn && themeDarkBtn) {
      if (theme === 'dark') {
        themeDarkBtn.classList.add('active');
        themeLightBtn.classList.remove('active');
      } else {
        themeLightBtn.classList.add('active');
        themeDarkBtn.classList.remove('active');
      }
    }

    if (workersSlider) {
      const count = parseInt(workersSlider.value, 10);
      renderConduits(count);
    }
  }

  if (themeLightBtn) themeLightBtn.addEventListener('click', () => setTheme('light'));
  if (themeDarkBtn) themeDarkBtn.addEventListener('click', () => setTheme('dark'));

  let savedTheme = 'light';
  try { savedTheme = localStorage.getItem('beam-theme') || 'light'; } catch (e) {}
  setTheme(savedTheme);

  // 4. 2D Visual Completion Grid Engine (BitTorrent / Defrag Style)
  let workerLastChunkMap = new Map();

  function initChunkMatrix(chunkCount) {
    if (!matrixGrid) return;
    currentTotalChunks = chunkCount;
    matrixGrid.innerHTML = '';
    completedChunksSet.clear();
    workerLastChunkMap.clear();

    // Dynamically calculate uniform square grid dimensions
    const cols = Math.ceil(Math.sqrt(chunkCount));
    matrixGrid.style.gridTemplateColumns = `repeat(${cols}, 1fr)`;
    matrixGrid.style.gridTemplateRows = `repeat(${cols}, 1fr)`;

    if (matrixCompletedCount) {
      matrixCompletedCount.textContent = `0 / ${chunkCount} Done`;
    }
    if (matrixCoveragePct) {
      matrixCoveragePct.textContent = '0.0%';
    }

    for (let i = 0; i < chunkCount; i++) {
      const cell = document.createElement('div');
      cell.className = 'chunk-cell';
      cell.id = `chunk-cell-${i}`;
      cell.textContent = i;
      cell.title = `Chunk #${i}: Pending partition`;
      matrixGrid.appendChild(cell);
    }
  }

  function updateChunkMatrix(workers, completedChunks = [], isFinished = false) {
    if (!matrixGrid) return;

    if (isFinished) {
      for (let i = 0; i < currentTotalChunks; i++) {
        completedChunksSet.add(i);
        const cell = document.getElementById(`chunk-cell-${i}`);
        if (cell) {
          cell.className = 'chunk-cell status-completed';
          cell.title = `Chunk #${i}: 100% Stitched & Verified`;
        }
      }
      if (matrixCompletedCount) {
        matrixCompletedCount.textContent = `${currentTotalChunks} / ${currentTotalChunks} Done`;
      }
      if (matrixCoveragePct) {
        matrixCoveragePct.textContent = '100.0%';
      }

      if (typeof anime !== 'undefined') {
        anime({
          targets: '.chunk-cell',
          scale: [1, 1.25, 1],
          delay: anime.stagger(15),
          duration: 350,
          easing: 'spring(1, 80, 10, 0)'
        });
      }
      return;
    }

    // 1. Mark backend-confirmed completed chunks
    if (completedChunks && Array.isArray(completedChunks)) {
      completedChunks.forEach((chunkId) => {
        if (chunkId < currentTotalChunks) {
          completedChunksSet.add(chunkId);
          const cell = document.getElementById(`chunk-cell-${chunkId}`);
          if (cell) {
            cell.className = 'chunk-cell status-completed';
            cell.title = `Chunk #${chunkId}: 100% Stitched`;
          }
        }
      });
    }

    // 2. Track worker transitions and active chunks
    if (workers && Array.isArray(workers)) {
      workers.forEach((w) => {
        const lastChunk = workerLastChunkMap.get(w.id);
        if (lastChunk !== undefined && w.currentChunk !== undefined && w.currentChunk !== lastChunk) {
          if (lastChunk < currentTotalChunks) {
            completedChunksSet.add(lastChunk);
            const prevCell = document.getElementById(`chunk-cell-${lastChunk}`);
            if (prevCell) {
              prevCell.className = 'chunk-cell status-completed';
              prevCell.title = `Chunk #${lastChunk}: 100% Stitched`;
            }
          }
        }
        if (w.currentChunk !== undefined) {
          workerLastChunkMap.set(w.id, w.currentChunk);
        }

        if (w.currentChunk !== undefined && w.currentChunk < currentTotalChunks) {
          const chunkId = w.currentChunk;
          const cell = document.getElementById(`chunk-cell-${chunkId}`);
          if (!cell) return;

          if (w.percent >= 100 || w.status === 'done') {
            completedChunksSet.add(chunkId);
            cell.className = 'chunk-cell status-completed';
            cell.title = `Chunk #${chunkId}: 100% Stitched`;
          } else if (!completedChunksSet.has(chunkId)) {
            cell.className = 'chunk-cell status-downloading';
            cell.title = `Chunk #${chunkId}: ${w.percent.toFixed(0)}% (Worker #${w.id})`;
          }
        }
      });
    }

    const count = completedChunksSet.size;
    const coverage = ((count / currentTotalChunks) * 100).toFixed(1);
    if (matrixCompletedCount) {
      matrixCompletedCount.textContent = `${count} / ${currentTotalChunks} Done`;
    }
    if (matrixCoveragePct) {
      matrixCoveragePct.textContent = `${coverage}%`;
    }
  }

  // 5. Worker Rack Initialization
  function initWorkerRack(count) {
    if (!workerEntitiesRack) return;
    workerEntitiesRack.innerHTML = '';

    for (let i = 0; i < count; i++) {
      const node = document.createElement('div');
      node.className = 'worker-node';
      node.id = `worker-node-${i}`;
      node.innerHTML = `
        <div class="worker-emitter-port" id="worker-emitter-${i}" title="Byte packet dispatch port"></div>
        <div class="worker-node-top">
          <div class="worker-id-group">
            <span class="worker-led" id="worker-led-${i}"></span>
            <span class="worker-name-label">Worker #${i}</span>
          </div>
          <span class="worker-status-badge" id="worker-status-${i}">IDLE</span>
        </div>
        <div class="worker-chunk-tag" id="worker-chunk-${i}">Standing by for byte interval...</div>
        <div class="worker-mini-track">
          <div class="worker-mini-fill" id="worker-fill-${i}"></div>
        </div>
        <div class="worker-node-bottom">
          <span id="worker-bytes-${i}">0 B</span>
          <span id="worker-pct-${i}">0.0%</span>
        </div>
      `;
      workerEntitiesRack.appendChild(node);
    }
  }

  // 6. Slider Handlers
  if (workersSlider) {
    workersSlider.addEventListener('input', (e) => {
      const val = parseInt(e.target.value, 10);
      if (workersVal) workersVal.textContent = val;
      console.log('[beam] Workers configured:', val);
      if (workersCountBadge) workersCountBadge.textContent = `${val} Workers Active`;
      if (!isDownloading) {
        initWorkerRack(val);
        setTimeout(() => renderConduits(val), 50);
      }
    });
  }

  if (chunksSlider) {
    chunksSlider.addEventListener('input', (e) => {
      const val = parseInt(e.target.value, 10);
      if (chunksVal) chunksVal.textContent = val;
      console.log('[beam] Chunks matrix configured:', val);
      if (!isDownloading) {
        initChunkMatrix(val);
      }
    });
  }

  if (speedLimitSelect) {
    const speedLimitIcons = { 1: 'turtle', 3: 'stopwatch', 5: 'clapperboard', 10: 'rocket', 0: 'lightning' };
    speedLimitSelect.addEventListener('change', (e) => {
      const val = parseInt(e.target.value, 10);
      const icon = speedLimitIcons[val] || 'lightning';
      if (speedLimitBadge) {
        speedLimitBadge.innerHTML = `<img src="/icons/kubai/${icon}.svg" alt="" class="ic speed-limit-ic">${val === 0 ? 'MAX' : `${val} MB/s`}`;
      }
      appendTrace(`[limiter] Bandwidth limit set: ${val === 0 ? 'Unlimited' : val + ' MB/s'}`, 'log-system');
    });
  }


  // 7. Demonstration Preset Selectors
  presetBtns.forEach((btn) => {
    btn.addEventListener('click', () => {
      presetBtns.forEach((b) => b.classList.remove('active'));
      btn.classList.add('active');

      let resolvedUrl = btn.dataset.url;
      if (resolvedUrl && resolvedUrl.startsWith('/')) {
        resolvedUrl = window.location.origin + resolvedUrl;
      }
      if (resolvedUrl && urlInput) urlInput.value = resolvedUrl;

      if (btn.dataset.workers && workersSlider) {
        workersSlider.value = btn.dataset.workers;
        if (workersVal) workersVal.textContent = btn.dataset.workers;
        if (workersCountBadge) workersCountBadge.textContent = `${btn.dataset.workers} Workers Active`;
      }
      if (btn.dataset.chunks && chunksSlider) {
        chunksSlider.value = btn.dataset.chunks;
        if (chunksVal) chunksVal.textContent = btn.dataset.chunks;
      }

      const wCount = parseInt(workersSlider.value, 10);
      const cCount = parseInt(chunksSlider.value, 10);
      const label = btn.querySelector('.preset-pill-tag') ? btn.querySelector('.preset-pill-tag').textContent : 'Preset';
      console.log('[beam] Preset button clicked:', label, '->', btn.dataset.url || '(action)');

      initWorkerRack(wCount);
      initChunkMatrix(cCount);
      setTimeout(() => renderConduits(wCount), 50);
      appendTrace(`[preset] Selected ${label}${btn.dataset.url ? ' -> ' + btn.dataset.url : ''} (Chunks: ${cCount})`, 'log-probe');
    });
  });

  // 8. Diagnostic Protocol Trace Window
  if (clearTraceBtn) {
    clearTraceBtn.addEventListener('click', () => {
      console.log('[beam] Diagnostic trace cleared.');
      if (traceWindow) {
        traceWindow.innerHTML = '<div class="trace-log-line log-system">[00:00:00] [system] Protocol trace buffer cleared.</div>';
      }
    });
  }

  function appendTrace(text, className = 'log-system') {
    if (!traceWindow) return;
    const line = document.createElement('div');
    line.className = `trace-log-line ${className}`;
    const timestamp = new Date().toLocaleTimeString();
    line.textContent = `[${timestamp}] ${text}`;
    traceWindow.appendChild(line);
    traceWindow.scrollTop = traceWindow.scrollHeight;
  }

  // 9. Anime.js Byte Packet Flight Animation Engine
  const packetSprites = ['01', '10', '<img src="/icons/kubai/package.svg" alt="" class="packet-sprite">', '<img src="/icons/kubai/file.svg" alt="" class="packet-sprite">', '00', '11'];

  function spawnBytePacket(workerId) {
    const pathSelector = `#conduit-path-${workerId}`;
    const pathEl = document.querySelector(pathSelector);
    if (!pathEl || typeof anime === 'undefined' || !bytePacketsPlane) return;

    try {
      const pathFunc = anime.path(pathSelector);
      const packet = document.createElement('div');
      const isData = Math.random() > 0.4;
      packet.className = `byte-packet ${isData ? 'type-data' : 'type-chunk'}`;
      packet.innerHTML = packetSprites[Math.floor(Math.random() * packetSprites.length)];
      bytePacketsPlane.appendChild(packet);

      const flightDuration = 650 + Math.random() * 350;

      anime({
        targets: packet,
        translateX: pathFunc('x'),
        translateY: pathFunc('y'),
        rotate: pathFunc('angle'),
        easing: 'cubicBezier(0.25, 0.1, 0.25, 1.0)',
        duration: flightDuration,
        complete: () => {
          packet.remove();
          triggerFolderIngestionBounce();
        }
      });
    } catch (err) {
      console.warn('Anime.js path motion error:', err);
    }
  }

  function triggerFolderIngestionBounce() {
    totalPacketsIngested++;
    if (packetsIngestedCount) {
      packetsIngestedCount.textContent = totalPacketsIngested.toLocaleString();
    }

    if (destFolder && typeof anime !== 'undefined') {
      anime({
        targets: destFolder,
        scale: [1, 1.04, 0.98, 1],
        rotate: [0, -1, 1, 0],
        duration: 160,
        easing: 'easeInOutQuad'
      });
    }
  }

  function startPacketStreamingEngine(workerCount) {
    if (packetSpawnerInterval) clearInterval(packetSpawnerInterval);
    if (prefersReducedMotion) return;

    packetSpawnerInterval = setInterval(() => {
      if (!isDownloading) return;

      for (let i = 0; i < workerCount; i++) {
        const workerNode = document.getElementById(`worker-node-${i}`);
        if (workerNode && workerNode.classList.contains('active-streaming')) {
          if (Math.random() > 0.2) {
            spawnBytePacket(i);
          }
        }
      }
    }, 120);
  }

  function stopPacketStreamingEngine() {
    if (packetSpawnerInterval) {
      clearInterval(packetSpawnerInterval);
      packetSpawnerInterval = null;
    }
  }

  // 10. Start Concurrent Download (SSE Stream Connection)
  if (startBtn) {
    startBtn.addEventListener('click', () => {
      console.log('[beam] START button clicked!');
      if (isDownloading) return;

      let rawUrl = urlInput ? urlInput.value.trim() : '';
      if (!rawUrl) {
        alert('Please enter a target URL.');
        return;
      }
      const url = rawUrl.startsWith('/') ? (window.location.origin + rawUrl) : rawUrl;
      if (!url) {
        alert('Please enter a target URL.');
        return;
      }

      const workers = workersSlider ? parseInt(workersSlider.value, 10) : 4;
      const chunks = chunksSlider ? parseInt(chunksSlider.value, 10) : 16;

      isDownloading = true;
      startBtn.disabled = true;
      totalPacketsIngested = 0;
      if (packetsIngestedCount) packetsIngestedCount.textContent = '0';
      if (integrityStatus) integrityStatus.textContent = 'Streaming...';
      if (verificationSeal) verificationSeal.classList.remove('revealed');
      if (masterFill) masterFill.style.width = '0%';
      if (masterPercent) masterPercent.innerHTML = '0.0<small>%</small>';
      if (masterSpeed) masterSpeed.textContent = '0 B/s';
      if (masterEta) masterEta.textContent = '--';

      if (stageStatusBadge) {
        stageStatusBadge.textContent = 'STREAMING';
        stageStatusBadge.className = 'badge-status-pill streaming';
      }

      initWorkerRack(workers);
      initChunkMatrix(chunks);
      renderConduits(workers);
      startPacketStreamingEngine(workers);

      const rateLimit = speedLimitSelect ? parseInt(speedLimitSelect.value, 10) : 0;
      const rateStr = rateLimit > 0 ? ` (Throttle: ${rateLimit} MB/s)` : ' (Unlimited Speed)';
      appendTrace(`[beam] Initiating stream: ${url} (Workers: ${workers}, Chunks: ${chunks})${rateStr}`, 'log-system');

      const sseUrl = `/api/download/stream?url=${encodeURIComponent(url)}&workers=${workers}&chunks=${chunks}&rate=${rateLimit}`;
      if (activeEventSource) {
        activeEventSource.close();
      }

      activeEventSource = new EventSource(sseUrl);

      activeEventSource.onmessage = (event) => {
        try {
          const data = JSON.parse(event.data);
          if (data.type === 'start' || data.type === 'complete' || data.type === 'error') {
            console.log('[beam] SSE Event [' + data.type + ']:', data);
          }
          handleStreamEvent(data, workers);
        } catch (err) {
          console.error('Failed to parse SSE event JSON:', err);
        }
      };

      activeEventSource.onerror = (err) => {
        console.warn('SSE stream closed or interrupted:', err);
        finishDownload(false, 'Stream disconnected');
      };
    });
  }

  // 11. Process Stream Events
  function handleStreamEvent(data, workerCount) {
    switch (data.type) {
      case 'start':
        if (stageFilename) stageFilename.textContent = data.filename || 'unknown';
        if (folderFilenameDisplay) folderFilenameDisplay.textContent = data.filename || 'destination.bin';
        appendTrace(`Target verified: ${data.filename} (${data.master?.totalFormatted || 'size pending'})`, 'log-probe');
        if (data.rangeSupported) {
          appendTrace('RFC 7233 Accept-Ranges: bytes confirmed. Slicing into concurrent intervals.', 'log-range');
        } else {
          appendTrace('Range NOT supported by server. Falling back to single-stream mode.', 'log-range');
        }
        break;

      case 'progress':
        if (data.master) {
          const m = data.master;
          if (masterPercent) masterPercent.innerHTML = `${m.percent.toFixed(1)}<small>%</small>`;
          if (masterFill) masterFill.style.width = `${m.percent}%`;
          if (masterBytes) masterBytes.textContent = `${m.downloadedFormatted} / ${m.totalFormatted}`;
          if (masterSpeed) masterSpeed.textContent = m.speedFormatted || '0 B/s';
          if (folderBytesDisplay) folderBytesDisplay.textContent = `${m.downloadedFormatted} absorbed`;

          if (masterEta) {
            if (m.etaSeconds > 0) {
              masterEta.textContent = `${m.etaSeconds}s`;
            } else {
              masterEta.textContent = m.percent >= 100 ? '0s' : '--';
            }
          }
        }

        updateChunkMatrix(data.workers, data.completedChunks, false);

        if (data.workers && Array.isArray(data.workers)) {
          data.workers.forEach((w) => {
            const node = document.getElementById(`worker-node-${w.id}`);
            const statusBadge = document.getElementById(`worker-status-${w.id}`);
            const led = document.getElementById(`worker-led-${w.id}`);
            const chunkTag = document.getElementById(`worker-chunk-${w.id}`);
            const fill = document.getElementById(`worker-fill-${w.id}`);
            const bytesLabel = document.getElementById(`worker-bytes-${w.id}`);
            const pctLabel = document.getElementById(`worker-pct-${w.id}`);
            const conduitPath = document.getElementById(`conduit-path-${w.id}`);

            if (!node) return;

            const isDone = w.status === 'idle' || w.percent >= 100;
            const isStreaming = w.status === 'downloading' || (!isDone && w.chunkDownloaded > 0);

            if (isStreaming) {
              node.className = 'worker-node active-streaming';
              if (statusBadge) {
                statusBadge.textContent = 'PULLING';
                statusBadge.className = 'worker-status-badge streaming';
              }
              if (led) led.className = 'worker-led led-active';
              if (conduitPath) conduitPath.className.baseVal = 'conduit-track active';
            } else if (isDone && w.chunkDownloaded > 0) {
              node.className = 'worker-node worker-complete';
              if (statusBadge) {
                statusBadge.textContent = 'DONE';
                statusBadge.className = 'worker-status-badge completed';
              }
              if (led) led.className = 'worker-led led-done';
              if (conduitPath) conduitPath.className.baseVal = 'conduit-track complete';
            } else {
              node.className = 'worker-node';
              if (statusBadge) {
                statusBadge.textContent = 'IDLE';
                statusBadge.className = 'worker-status-badge';
              }
              if (led) led.className = 'worker-led';
              if (conduitPath) conduitPath.className.baseVal = 'conduit-track';
            }

            if (chunkTag && w.currentChunk !== undefined && w.chunkSize) {
              chunkTag.textContent = `Chunk #${w.currentChunk} (${w.totalFormatted})`;
            }

            if (fill) fill.style.width = `${w.percent}%`;
            if (bytesLabel) bytesLabel.textContent = w.downloadedFormatted || '0 B';
            if (pctLabel) pctLabel.textContent = `${w.percent.toFixed(0)}%`;
          });
        }
        break;

      case 'complete':
        appendTrace(`[beam] Ingestion complete! Duration: ${data.duration}. Average speed: ${data.averageSpeed}`, 'log-success');
        updateChunkMatrix(data.workers, data.completedChunks, true);
        finishDownload(true);
        break;

      case 'error':
        const errDesc = data.error || data.message || 'Stream connection error';
        appendTrace(`[beam] Stream error: ${errDesc}`, 'log-error');
        finishDownload(false, errDesc);
        break;
    }
  }

  // 12. Teardown & Completion Handling
  function finishDownload(success, errMsg = '') {
    isDownloading = false;
    if (startBtn) startBtn.disabled = false;
    stopPacketStreamingEngine();

    if (activeEventSource) {
      activeEventSource.close();
      activeEventSource = null;
    }

    if (success) {
      if (stageStatusBadge) {
        stageStatusBadge.textContent = 'COMPLETE';
        stageStatusBadge.className = 'badge-status-pill';
        stageStatusBadge.style.backgroundColor = 'var(--color-butter)';
      }
      if (integrityStatus) integrityStatus.textContent = 'SHA-256 Verified';

      if (masterFill) masterFill.style.width = '100%';
      if (masterPercent) masterPercent.innerHTML = '100.0<small>%</small>';
      if (masterEta) masterEta.textContent = '0s';

      if (verificationSeal) verificationSeal.classList.add('revealed');

      if (destFolder && typeof anime !== 'undefined') {
        anime({
          targets: destFolder,
          scale: [1, 1.1, 1],
          duration: 400,
          easing: 'spring(1, 80, 10, 0)'
        });
      }
    } else {
      if (stageStatusBadge) {
        stageStatusBadge.textContent = 'ABORTED';
        stageStatusBadge.className = 'badge-status-pill';
        stageStatusBadge.style.backgroundColor = 'var(--color-coral)';
      }
      if (integrityStatus) integrityStatus.textContent = errMsg || 'Failed';
    }
  }

    const arenaEl = document.getElementById('concurrency-arena');
  if (arenaEl) {
    arenaEl.addEventListener('scroll', () => {
      if (workersSlider) {
        renderConduits(parseInt(workersSlider.value, 10));
      }
    });
  }

  window.addEventListener('resize', () => {
    if (workersSlider) {
      const count = parseInt(workersSlider.value, 10);
      renderConduits(count);
    }
  });

  if (urlInput && urlInput.value && urlInput.value.startsWith('/')) {
    urlInput.value = window.location.origin + urlInput.value;
  }
  const initialWorkers = workersSlider ? parseInt(workersSlider.value, 10) : 4;
  const initialChunks = chunksSlider ? parseInt(chunksSlider.value, 10) : 16;

  initWorkerRack(initialWorkers);
  initChunkMatrix(initialChunks);
  setTimeout(() => renderConduits(initialWorkers), 100);

  console.log('[beam] Beam Concurrency Engine UI initialized successfully with 2D Chunk Matrix.');

  // 12. SEQUENTIAL VS PARALLEL SPEEDUP BENCHMARK ARENA CONTROLLER
  const benchmarkCard = document.getElementById('benchmark-card');
  const benchmarkToggleBtn = document.getElementById('benchmark-toggle-btn');
  const benchmarkCloseBtn = document.getElementById('benchmark-close-btn');
  const benchmarkRunBtn = document.getElementById('benchmark-run-btn');

  // Benchmark DOM Elements
  const seqFill = document.getElementById('seq-fill');
  const seqPct = document.getElementById('seq-pct');
  const seqSpeed = document.getElementById('seq-speed');
  const seqTime = document.getElementById('seq-time');
  const seqStatus = document.getElementById('seq-status');

  const parFill = document.getElementById('par-fill');
  const parPct = document.getElementById('par-pct');
  const parSpeed = document.getElementById('par-speed');
  const parTime = document.getElementById('par-time');
  const parStatus = document.getElementById('par-status');

  const speedupMultiplier = document.getElementById('speedup-multiplier');
  const speedupVerdict = document.getElementById('speedup-verdict');
  const timeReductionPct = document.getElementById('time-reduction-pct');
  const timeReductionLabel = document.getElementById('time-reduction-label');

  let isBenchmarking = false;

  function revealAndScrollBenchmark() {
    if (!benchmarkCard) return;
    benchmarkCard.style.display = 'block';
    benchmarkCard.scrollIntoView({ behavior: scrollBehavior, block: 'center' });
    benchmarkCard.classList.add('card-highlight-pulse');
    setTimeout(() => benchmarkCard.classList.remove('card-highlight-pulse'), 1500);
  }

  if (benchmarkToggleBtn && benchmarkCard) {
    benchmarkToggleBtn.addEventListener('click', () => {
      if (benchmarkCard.style.display === 'none') {
        revealAndScrollBenchmark();
      } else {
        benchmarkCard.scrollIntoView({ behavior: scrollBehavior, block: 'center' });
      }
    });
  }

  const quickBenchTrigger = document.getElementById('quick-bench-trigger');
  if (quickBenchTrigger) {
    quickBenchTrigger.addEventListener('click', () => {
      revealAndScrollBenchmark();
    });
  }

  if (benchmarkCloseBtn && benchmarkCard) {
    benchmarkCloseBtn.addEventListener('click', () => {
      benchmarkCard.style.display = 'none';
    });
  }

  if (benchmarkRunBtn) {
    benchmarkRunBtn.addEventListener('click', () => {
      if (isBenchmarking || isDownloading) return;
      isBenchmarking = true;
      benchmarkRunBtn.disabled = true;

      const rawUrl = urlInput ? urlInput.value.trim() : '';
      const target = rawUrl.startsWith('/') ? (window.location.origin + rawUrl) : rawUrl;
      const benchmarkUrl = target || 'https://github.com/Anshu666666/beam/releases/download/v1.0.0/beam-sample-50mb.bin';

      // Reset benchmark gauges
      if (seqFill) seqFill.style.width = '0%';
      if (seqPct) seqPct.textContent = '0.0%';
      if (seqSpeed) seqSpeed.textContent = '0 B/s';
      if (seqTime) seqTime.textContent = '0.0s';
      if (seqStatus) { seqStatus.textContent = 'RUNNING'; seqStatus.className = 'bench-status-badge running'; }

      if (parFill) parFill.style.width = '0%';
      if (parPct) parPct.textContent = '0.0%';
      if (parSpeed) parSpeed.textContent = '0 B/s';
      if (parTime) parTime.textContent = '0.0s';
      if (parStatus) { parStatus.textContent = 'QUEUED'; parStatus.className = 'bench-status-badge'; }

      if (speedupMultiplier) { speedupMultiplier.textContent = '...'; speedupMultiplier.classList.remove('slower'); }
      if (speedupVerdict) { speedupVerdict.textContent = 'Testing Saturation'; speedupVerdict.className = 'gauge-badge'; }
      if (timeReductionPct) timeReductionPct.textContent = 'Measuring';
      if (timeReductionLabel) timeReductionLabel.textContent = 'TIME REDUCTION';

      appendTrace('[benchmark] Phase 1/2: Sequential baseline (1 worker, single connection) on: ' + benchmarkUrl, 'log-range');
      appendTrace('[benchmark] Parallel lane queued — it will start only after the sequential run fully completes (no bandwidth contention).', 'log-info');

      const seqStartTime = performance.now();
      let parStartTime = 0;
      let parStarted = false;
      let seqDone = false;
      let parDone = false;
      let seqDuration = 0;
      let parDuration = 0;
      let seqPeakSpeed = 0;
      let parPeakSpeed = 0;

      // Timer tick (each lane is timed from the moment its own phase actually starts)
      const timerInterval = setInterval(() => {
        const now = performance.now();
        if (!seqDone && seqTime) seqTime.textContent = ((now - seqStartTime) / 1000).toFixed(1) + 's';
        if (seqDone && !parDone && parTime) parTime.textContent = ((now - parStartTime) / 1000).toFixed(1) + 's';
      }, 100);

      // Phase 1: Sequential Stream FIRST (1 Worker, 1 Chunk) so it gets the full bandwidth to itself
      const seqSource = new EventSource('/api/download/stream?url=' + encodeURIComponent(benchmarkUrl) + '&workers=1&chunks=1&rate=0');
      seqSource.onmessage = (e) => {
        try {
          const d = JSON.parse(e.data);
          if (d.master) {
            const pct = Math.min(d.master.percent, 100).toFixed(1);
            if (seqFill) seqFill.style.width = pct + '%';
            if (seqPct) seqPct.textContent = pct + '%';
            if (seqSpeed) seqSpeed.textContent = d.master.speedFormatted || '0 B/s';
            if (d.master.speed > seqPeakSpeed) seqPeakSpeed = d.master.speed;
          }
          if (d.type === 'complete') {
            seqDone = true;
            seqDuration = (performance.now() - seqStartTime) / 1000;
            if (seqStatus) { seqStatus.textContent = 'DONE (' + seqDuration.toFixed(1) + 's)'; seqStatus.className = 'bench-status-badge done'; }
            if (seqFill) seqFill.style.width = '100%';
            if (seqPct) seqPct.textContent = '100.0%';
            if (seqTime) seqTime.textContent = seqDuration.toFixed(1) + 's';
            if (d.averageSpeed && seqSpeed) seqSpeed.textContent = d.averageSpeed;
            seqSource.close();
            startParallelEngine();
          }
        } catch (err) {}
      };
      seqSource.onerror = () => {
        seqDone = true;
        seqDuration = (performance.now() - seqStartTime) / 1000;
        seqSource.close();
        startParallelEngine();
      };

      // Phase 2: Dispatch Parallel Stream ONLY AFTER the sequential run completes — avoids any clash for bandwidth
      function startParallelEngine() {
        if (parStarted) return;
        parStarted = true;
        parStartTime = performance.now();
        if (parStatus) { parStatus.textContent = 'RUNNING'; parStatus.className = 'bench-status-badge running'; }
        appendTrace('[benchmark] Phase 2/2: Beam Parallel Engine (8 workers, 16 RFC 7233 byte-range chunks)...', 'log-range');

        const parSource = new EventSource('/api/download/stream?url=' + encodeURIComponent(benchmarkUrl) + '&workers=8&chunks=16&rate=0');
        parSource.onmessage = (e) => {
          try {
            const d = JSON.parse(e.data);
            if (d.master) {
              const pct = Math.min(d.master.percent, 100).toFixed(1);
              if (parFill) parFill.style.width = pct + '%';
              if (parPct) parPct.textContent = pct + '%';
              if (parSpeed) parSpeed.textContent = d.master.speedFormatted || '0 B/s';
              if (d.master.speed > parPeakSpeed) parPeakSpeed = d.master.speed;
            }
            if (d.type === 'complete') {
              parDone = true;
              parDuration = (performance.now() - parStartTime) / 1000;
              if (parStatus) { parStatus.textContent = 'DONE (' + parDuration.toFixed(1) + 's)'; parStatus.className = 'bench-status-badge done'; }
              if (parFill) parFill.style.width = '100%';
              if (parPct) parPct.textContent = '100.0%';
              if (parTime) parTime.textContent = parDuration.toFixed(1) + 's';
              if (d.averageSpeed && parSpeed) parSpeed.textContent = d.averageSpeed;
              parSource.close();
              checkBenchmarkCompletion();
            }
          } catch (err) {}
        };
        parSource.onerror = () => {
          parDone = true;
          parDuration = (performance.now() - parStartTime) / 1000;
          parSource.close();
          checkBenchmarkCompletion();
        };
      }

      function checkBenchmarkCompletion() {
        if (seqDone && parDone) {
          clearInterval(timerInterval);
          isBenchmarking = false;
          benchmarkRunBtn.disabled = false;

          // Honest verdict: both phases were timed individually (never running at the same time),
          // so the measured ratio is reported as-is — even if Beam loses.
          const hasDurations = seqDuration > 0 && parDuration > 0;
          const hasPeaks = seqPeakSpeed > 0 && parPeakSpeed > 0;
          const ratio = hasDurations
            ? (seqDuration / parDuration)
            : (hasPeaks ? (parPeakSpeed / seqPeakSpeed) : null); // fallback: peak-throughput ratio, only if both sides measured something

          const speedupVal = ratio === null ? null : ratio.toFixed(1);
          const ratioState = ratio === null ? 'unknown' : (ratio > 1 ? 'won' : (ratio < 1 ? 'lost' : 'tie'));
          const parallelWon = ratioState === 'won';
          const timeSaved = hasDurations
            ? Math.round(((seqDuration - parDuration) / Math.max(seqDuration, 0.1)) * 100) + 0 // +0 normalizes -0
            : null; // no valid durations -> do not invent a latency figure

          if (speedupMultiplier) {
            speedupMultiplier.textContent = speedupVal === null ? '--' : speedupVal + 'x';
            speedupMultiplier.classList.toggle('slower', ratioState === 'lost');
          }
          if (speedupVerdict) {
            speedupVerdict.textContent =
              ratioState === 'won' ? speedupVal + 'x Faster Throughput' :
              ratioState === 'lost' ? speedupVal + 'x — Parallel Slower' :
              ratioState === 'tie' ? '1.0x — Even Match' :
              'Incomplete Data';
            speedupVerdict.className =
              ratioState === 'won' ? 'gauge-badge active-boost' :
              ratioState === 'lost' ? 'gauge-badge active-slowdown' :
              'gauge-badge';
          }
          if (timeReductionPct) {
            timeReductionPct.textContent = timeSaved === null
              ? '--'
              : (timeSaved > 0 ? '-' + timeSaved + '% Latency'
                 : (timeSaved < 0 ? '+' + Math.abs(timeSaved) + '% Latency' : '0% Latency'));
          }
          if (timeReductionLabel) {
            timeReductionLabel.textContent = timeSaved === null
              ? 'TIME DELTA'
              : (timeSaved > 0 ? 'TIME REDUCTION' : (timeSaved < 0 ? 'TIME ADDED' : 'NO CHANGE'));
          }

          appendTrace('[benchmark] Completed! Sequential: ' + seqDuration.toFixed(1) + 's | Parallel: ' + parDuration.toFixed(1) +
            's | Speedup: ' + (speedupVal === null ? 'incomplete data' : speedupVal + 'x') +
            (timeSaved === null ? '' : (timeSaved > 0 ? ' (' + timeSaved + '% faster)' : (timeSaved < 0 ? ' (' + Math.abs(timeSaved) + '% slower)' : ' (even)'))),
            ratioState === 'won' || ratioState === 'lost' ? (parallelWon ? 'log-success' : 'log-error') : 'log-range');
        }
      }
    });
  }

  // 13. INTERACTIVE PRODUCT TOUR / ONBOARDING WALKTHROUGH CONTROLLER
  const tourOverlay = document.getElementById('beam-tour-overlay');
  const tourSpotlight = document.getElementById('beam-tour-spotlight');
  const tourPopover = document.getElementById('beam-tour-popover');
  const tourDragHandle = document.getElementById('tour-drag-handle');
  const tourStepTab = document.getElementById('tour-step-tab');
  const tourStepIcon = document.getElementById('tour-step-icon');
  const tourStepTitle = document.getElementById('tour-step-title');
  const tourStepDesc = document.getElementById('tour-step-desc');
  const tourDotsIndicator = document.getElementById('tour-dots-indicator');
  const tourCloseBtn = document.getElementById('tour-close-btn');
  const tourSkipBtn = document.getElementById('tour-skip-btn');
  const tourPrevBtn = document.getElementById('tour-prev-btn');
  const tourNextBtn = document.getElementById('tour-next-btn');
  const tourStartBtn = document.getElementById('tour-start-btn');

  const tourSteps = [
    {
      elementId: 'config-card',
      icon: 'target',
      title: '1. Dispatch Cockpit & Presets',
      desc: 'Pick any pre-configured payload (50 MB, 100 MB, Linux Kernel, Go 1.22) or enter any RFC 7233 byte-range capable file URL to begin.'
    },
    {
      elementId: 'cockpit-action-strip',
      icon: 'settings',
      title: '2. Concurrency & Chunk Slicing',
      desc: 'Configure parallel Goroutine workers (1–16) and discrete byte chunks (1–64). You can also throttle network speed to visualize packet flow live!'
    },
    {
      elementId: 'start-btn',
      icon: 'lightning',
      title: '3. Start Concurrent Stream',
      desc: 'Click START CONCURRENT STREAM to launch the Go engine! It fires parallel HTTP GET requests with Range: bytes=... headers and streams telemetry over Server-Sent Events (SSE).'
    },
    {
      elementId: 'stage-card',
      icon: 'factory',
      title: '4. Visual Concurrency Arena',
      desc: 'Watch Goroutine workers pull byte packets through dynamic conduits into the assembly destination folder with Zero-RAM Copy & SHA-256 seal verification.'
    },
    {
      elementId: 'matrix-card',
      icon: 'grid',
      title: '5. 2D Discrete Chunk Matrix',
      desc: 'Real-time defrag-style memory grid tracking individual slice progress (Idle, Downloading, Completed).'
    },
    {
      elementId: 'benchmark-card',
      icon: 'crossed-swords',
      title: '6. Speedup Benchmark Arena',
      desc: 'Pit standard single-stream sequential HTTP against 8-worker parallel Range streaming head-to-head to measure real-world throughput multiplier!'
    },
    {
      elementId: 'trace-card',
      icon: 'monitor',
      title: '7. RFC 7233 Protocol Trace',
      desc: 'Inspect low-level byte-range requests, socket timestamps, and Go engine telemetry in real time.'
    }
  ];

  let currentTourStep = 0;
  let isTourActive = false;
  let isDragging = false;
  let dragStartX = 0;
  let dragStartY = 0;
  let popoverInitialLeft = 0;
  let popoverInitialTop = 0;

  function initTourDots() {
    if (!tourDotsIndicator) return;
    tourDotsIndicator.innerHTML = '';
    tourSteps.forEach((_, idx) => {
      const dot = document.createElement('span');
      dot.className = `tour-dot ${idx === currentTourStep ? 'active' : ''}`;
      tourDotsIndicator.appendChild(dot);
    });
  }

  function updateTourDots() {
    if (!tourDotsIndicator) return;
    const dots = tourDotsIndicator.querySelectorAll('.tour-dot');
    dots.forEach((dot, idx) => {
      dot.classList.toggle('active', idx === currentTourStep);
    });
  }

  function positionTourPopover(targetRect, stepIdx) {
    if (!tourPopover) return;
    const popoverW = tourPopover.offsetWidth || 360;
    const popoverH = tourPopover.offsetHeight || 220;
    const margin = 24;
    const vw = window.innerWidth;
    const vh = window.innerHeight;

    let top = 0;
    let left = 0;

    // Smart, non-covering positioning per element type
    if (stepIdx === 3) {
      // Step 4: Visual Concurrency Arena -> Place inside upper-center of arena without obscuring folder or workers
      left = targetRect.left + (targetRect.width / 2) - (popoverW / 2);
      top = targetRect.top + 48;
    } else if (stepIdx === 4) {
      // Step 5: 2D Grid Tracker -> Place to the LEFT of the matrix card
      left = targetRect.left - popoverW - margin;
      top = targetRect.top + 20;

      // On narrow screens where left does not fit, place below
      if (left < 16) {
        left = Math.max(16, (vw - popoverW) / 2);
        top = targetRect.bottom + margin;
      }
    } else if (stepIdx === 6) {
      // Step 7: Trace Window (at bottom of page) -> Place ABOVE trace card
      top = targetRect.top - popoverH - margin;
      left = Math.max(16, targetRect.left + 24);
    } else if (stepIdx === 2) {
      // Step 3: Start Button -> Place to the left if room, else below
      if (targetRect.left - popoverW - margin > 16) {
        left = targetRect.left - popoverW - margin;
        top = targetRect.top - 10;
      } else {
        top = targetRect.bottom + margin;
        left = Math.max(16, targetRect.right - popoverW);
      }
    } else {
      // Default: Place BELOW the target with plenty of clearance so tabs don't overlap
      top = targetRect.bottom + margin;
      left = targetRect.left + (targetRect.width / 2) - (popoverW / 2);

      // If bottom overflows viewport, place ABOVE the target
      if (top + popoverH > vh - 20) {
        top = targetRect.top - popoverH - margin;
      }
    }

    // Viewport boundary clamping
    if (left < 16) left = 16;
    if (left + popoverW > vw - 16) left = vw - popoverW - 16;
    if (top < 16) top = 16;
    if (top + popoverH > vh - 16) top = vh - popoverH - 16;

    tourPopover.style.top = `${Math.round(top)}px`;
    tourPopover.style.left = `${Math.round(left)}px`;
  }

  function lockTourScroll() {
    document.documentElement.classList.add('tour-scroll-locked');
    document.body.classList.add('tour-scroll-locked');
  }

  function unlockTourScroll() {
    document.documentElement.classList.remove('tour-scroll-locked');
    document.body.classList.remove('tour-scroll-locked');
  }

  function getVisualTargetRect(targetEl) {
    if (!targetEl) return null;
    const rect = targetEl.getBoundingClientRect();
    let top = rect.top;
    let left = rect.left;
    let right = rect.right;
    let bottom = rect.bottom;

    // Detect protruding folder tabs (e.g. .card-folder-tab) to ensure 100% equal enclosing bounds
    const tabs = targetEl.querySelectorAll('.card-folder-tab, .brand-folder-tab, .stage-tab, .matrix-folder-tab, .bench-folder-tab');
    tabs.forEach(tab => {
      const tRect = tab.getBoundingClientRect();
      if (tRect.width > 0 && tRect.height > 0) {
        if (tRect.top < top) top = tRect.top;
        if (tRect.left < left) left = tRect.left;
        if (tRect.right > right) right = tRect.right;
        if (tRect.bottom > bottom) bottom = tRect.bottom;
      }
    });

    return {
      top,
      left,
      right,
      bottom,
      width: right - left,
      height: bottom - top
    };
  }

  function updateSpotlightAndPopoverPositions() {
    if (!isTourActive) return;
    const step = tourSteps[currentTourStep];
    if (!step) return;
    const targetEl = document.getElementById(step.elementId) || document.querySelector(`.${step.elementId}`) || document.querySelector(step.elementId);
    if (!targetEl) return;

    const vRect = getVisualTargetRect(targetEl);
    if (!vRect) return;

    // Uniform padding across all 4 directions for polished symmetry
    const isCard = targetEl.classList.contains('chassis-card') || targetEl.id === 'benchmark-card';
    const padding = isCard ? 14 : 10;

    if (tourSpotlight) {
      tourSpotlight.style.top = `${Math.max(0, Math.round(vRect.top - padding))}px`;
      tourSpotlight.style.left = `${Math.max(0, Math.round(vRect.left - padding))}px`;
      tourSpotlight.style.width = `${Math.round(vRect.width + padding * 2)}px`;
      tourSpotlight.style.height = `${Math.round(vRect.height + padding * 2)}px`;
      tourSpotlight.style.borderRadius = isCard ? '14px' : '10px';
    }
    if (!isDragging) {
      positionTourPopover(vRect, currentTourStep);
    }
  }

  function renderCurrentTourStep() {
    if (!isTourActive || !tourSteps[currentTourStep]) return;
    const step = tourSteps[currentTourStep];
    const targetEl = document.getElementById(step.elementId) || document.querySelector(`.${step.elementId}`) || document.querySelector(step.elementId);

    // Remove active target elevation from previous elements
    document.querySelectorAll('.beam-tour-active-target').forEach(el => {
      el.classList.remove('beam-tour-active-target');
    });

    // Elevate current target so its buttons/sliders remain fully clickable!
    if (targetEl) {
      targetEl.classList.add('beam-tour-active-target');
    }

    if (step.elementId === 'benchmark-card' && benchmarkCard && benchmarkCard.style.display === 'none') {
      benchmarkCard.style.display = 'block';
    }

    if (tourStepTab) tourStepTab.textContent = `STEP ${currentTourStep + 1} OF ${tourSteps.length}`;
    if (tourStepIcon) tourStepIcon.innerHTML = `<img src="/icons/kubai/${step.icon}.svg" alt="" class="ic">`;
    if (tourStepTitle) tourStepTitle.textContent = step.title;
    if (tourStepDesc) tourStepDesc.textContent = step.desc;

    if (tourPrevBtn) {
      tourPrevBtn.style.display = currentTourStep === 0 ? 'none' : 'inline-flex';
    }
    if (tourNextBtn) {
      tourNextBtn.innerHTML = currentTourStep === tourSteps.length - 1
        ? 'Finish <img src="/icons/kubai/circle-check.svg" alt="" class="ic">'
        : 'Next <img src="/icons/kubai/play.svg" alt="" class="ic">';
    }

    updateTourDots();

    if (targetEl) {
      unlockTourScroll();
      targetEl.scrollIntoView({ behavior: scrollBehavior, block: 'center' });

      // Smooth magnetic tracking during scroll animation, then lock scroll
      let framesCount = 0;
      const maxFrames = 28; // ~450ms smooth transition
      function trackScrollFrame() {
        updateSpotlightAndPopoverPositions();
        framesCount++;
        if (framesCount < maxFrames && isTourActive) {
          requestAnimationFrame(trackScrollFrame);
        } else if (isTourActive) {
          updateSpotlightAndPopoverPositions();
          lockTourScroll(); // Lock scroll so limelight never drifts away!
        }
      }
      requestAnimationFrame(trackScrollFrame);
    }
  }

  function startTour() {
    isTourActive = true;
    currentTourStep = 0;
    initTourDots();
    if (tourOverlay) {
      tourOverlay.classList.add('active');
      tourOverlay.setAttribute('aria-hidden', 'false');
    }
    if (tourPopover) {
      tourPopover.style.display = 'block';
      tourPopover.style.zIndex = '2147483647';
    }
    renderCurrentTourStep();
  }

  function closeTour() {
    isTourActive = false;
    unlockTourScroll();
    document.querySelectorAll('.beam-tour-active-target').forEach(el => {
      el.classList.remove('beam-tour-active-target');
    });
    if (tourOverlay) {
      tourOverlay.classList.remove('active');
      tourOverlay.setAttribute('aria-hidden', 'true');
    }
    if (tourPopover) {
      tourPopover.style.display = 'none';
    }
  }

  function nextTourStep() {
    if (currentTourStep < tourSteps.length - 1) {
      currentTourStep++;
      renderCurrentTourStep();
    } else {
      closeTour();
      try { localStorage.setItem('beam_tour_seen', 'true'); } catch (e) {}
    }
  }

  function prevTourStep() {
    if (currentTourStep > 0) {
      currentTourStep--;
      renderCurrentTourStep();
    }
  }

  // Drag functionality for the Tour Popover card
  function onDragStart(e) {
    if (!tourPopover) return;
    isDragging = true;
    const clientX = e.type.startsWith('touch') ? e.touches[0].clientX : e.clientX;
    const clientY = e.type.startsWith('touch') ? e.touches[0].clientY : e.clientY;
    dragStartX = clientX;
    dragStartY = clientY;

    const rect = tourPopover.getBoundingClientRect();
    popoverInitialLeft = rect.left;
    popoverInitialTop = rect.top;

    tourPopover.classList.add('is-dragging');
    if (e.cancelable && e.type.startsWith('touch')) {
      e.preventDefault();
    }
  }

  function onDragMove(e) {
    if (!isDragging || !tourPopover) return;
    const clientX = e.type.startsWith('touch') ? e.touches[0].clientX : e.clientX;
    const clientY = e.type.startsWith('touch') ? e.touches[0].clientY : e.clientY;
    const dx = clientX - dragStartX;
    const dy = clientY - dragStartY;

    const popoverW = tourPopover.offsetWidth;
    const popoverH = tourPopover.offsetHeight;
    const vw = window.innerWidth;
    const vh = window.innerHeight;

    let newLeft = popoverInitialLeft + dx;
    let newTop = popoverInitialTop + dy;

    newLeft = Math.max(8, Math.min(vw - popoverW - 8, newLeft));
    newTop = Math.max(8, Math.min(vh - popoverH - 8, newTop));

    tourPopover.style.left = `${Math.round(newLeft)}px`;
    tourPopover.style.top = `${Math.round(newTop)}px`;
  }

  function onDragEnd() {
    if (!isDragging) return;
    isDragging = false;
    if (tourPopover) {
      tourPopover.classList.remove('is-dragging');
    }
  }

  if (tourDragHandle) {
    tourDragHandle.addEventListener('mousedown', onDragStart);
    tourDragHandle.addEventListener('touchstart', onDragStart, { passive: false });
  }
  window.addEventListener('mousemove', onDragMove);
  window.addEventListener('touchmove', onDragMove, { passive: false });
  window.addEventListener('mouseup', onDragEnd);
  window.addEventListener('touchend', onDragEnd);

  if (tourStartBtn) tourStartBtn.addEventListener('click', startTour);
  if (tourCloseBtn) tourCloseBtn.addEventListener('click', closeTour);
  if (tourSkipBtn) tourSkipBtn.addEventListener('click', () => {
    closeTour();
    try { localStorage.setItem('beam_tour_seen', 'true'); } catch (e) {}
  });
  if (tourPrevBtn) tourPrevBtn.addEventListener('click', prevTourStep);
  if (tourNextBtn) tourNextBtn.addEventListener('click', nextTourStep);

  window.addEventListener('keydown', (e) => {
    if (!isTourActive) return;
    if (e.key === 'Escape') closeTour();
    else if (e.key === 'ArrowRight' || e.key === 'Enter') nextTourStep();
    else if (e.key === 'ArrowLeft') prevTourStep();
  });

  window.addEventListener('resize', () => {
    if (isTourActive) updateSpotlightAndPopoverPositions();
  });

  window.addEventListener('scroll', () => {
    if (isTourActive) {
      requestAnimationFrame(updateSpotlightAndPopoverPositions);
    }
  }, { passive: true });

});
