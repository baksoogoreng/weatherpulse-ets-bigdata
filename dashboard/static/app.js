// =========================================================================
// WeatherPulse dashboard — fetch /api/data setiap 30 detik, render tanpa reload.
// Semua teks dari data dimasukkan lewat esc() supaya judul RSS tidak bisa
// menyisipkan HTML.
// =========================================================================
(() => {
  const REFRESH_MS = window.WP_REFRESH_MS || 30000;
  const LIMIT = { wind: 40, humidity: 90, temp: 35 };
  // Batas "segar" per sumber (detik): API dipoll 10 menit, RSS 5 menit.
  const FRESH = { live_api: 15 * 60, live_rss: 12 * 60, spark: 30 * 60 };

  let state = null;
  let query = '';
  const charts = {};
  const $ = (id) => document.getElementById(id);

  // ---------- helpers ----------
  const esc = (v) => String(v ?? '').replace(/[&<>"']/g, (c) => ({ '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;', "'": '&#39;' }[c]));
  const safeUrl = (u) => (/^https?:\/\//i.test(u || '') ? u : '#');
  const num = (v, d = 1) => (v == null || isNaN(v) ? '—' : Number(v).toFixed(d));
  const hh = (h) => String(h).padStart(2, '0') + ':00';
  const cssVar = (name) => getComputedStyle(document.documentElement).getPropertyValue(name).trim();
  const cityName = (r) => r.nama_kota || r.kota || r.kode_kota || '—';
  const matches = (r) => !query || `${cityName(r)} ${r.kode_kota || ''}`.toLowerCase().includes(query);

  function ago(seconds) {
    if (seconds == null) return 'belum ada';
    if (seconds < 60) return 'baru saja';
    if (seconds < 3600) return `${Math.round(seconds / 60)} menit lalu`;
    if (seconds < 86400) return `${Math.round(seconds / 3600)} jam lalu`;
    return `${Math.round(seconds / 86400)} hari lalu`;
  }
  function fmtTime(iso) {
    if (!iso) return '';
    const d = new Date(iso);
    if (isNaN(d)) return esc(iso);
    return d.toLocaleString('id-ID', { day: 'numeric', month: 'short', hour: '2-digit', minute: '2-digit' });
  }
  function tempStep(t) {
    if (t == null) return '';
    if (t >= 33) return 'var(--temp-4)';
    if (t >= 30) return 'var(--temp-3)';
    if (t >= 26) return 'var(--temp-2)';
    return 'var(--temp-1)';
  }

  // Aturan status sama dengan CURRENT_WEATHER_SQL di spark/analysis_hdfs.py
  function statusOf(r) {
    const t = r.temperature, h = r.humidity, w = r.wind_speed, code = r.weather_code;
    const reasons = [];
    if (w > LIMIT.wind) reasons.push(`angin ${num(w)} km/j`);
    if (h > LIMIT.humidity) reasons.push(`kelembapan ${num(h, 0)}%`);
    if (t > LIMIT.temp) reasons.push(`suhu ${num(t)}°C`);
    if (reasons.length) return { key: 'ekstrem', label: 'Ekstrem', reasons };
    if (code >= 51 || h > 85 || w > 25 || t > 33) return { key: 'waspada', label: 'Waspada', reasons: [] };
    return { key: 'aman', label: 'Aman', reasons: [] };
  }

  const ICONS = {
    aman: '<svg class="icon" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2.4" aria-hidden="true"><path d="m5 12.5 4.5 4.5L19 7.5"/></svg>',
    waspada: '<svg class="icon" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2.4" aria-hidden="true"><path d="M12 8v5M12 16.5v.5"/><circle cx="12" cy="12" r="9"/></svg>',
    ekstrem: '<svg class="icon" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2.2" aria-hidden="true"><path d="M12 3 2.5 20h19L12 3Z"/><path d="M12 10v4.5M12 17.2v.3"/></svg>',
  };
  const badge = (s) => `<span class="badge ${s.key}">${ICONS[s.key]}${s.label}</span>`;

  const WX = {
    clear: '<circle cx="12" cy="12" r="4.5"/><path d="M12 2v2.5M12 19.5V22M2 12h2.5M19.5 12H22M4.9 4.9l1.8 1.8M17.3 17.3l1.8 1.8M4.9 19.1l1.8-1.8M17.3 6.7l1.8-1.8"/>',
    partly: '<path d="M8 3v1.5M3.5 8H2M4.6 4.6l1 1M12.4 4.6l-1 1"/><path d="M5.6 10.4A3.5 3.5 0 1 1 11.8 7"/><path d="M8 20h9a4 4 0 0 0 .6-8 5.5 5.5 0 0 0-10.4 1.6A3.2 3.2 0 0 0 8 20Z"/>',
    cloudy: '<path d="M7 19h10a4.5 4.5 0 0 0 .7-9A6 6 0 0 0 6.2 11.6 3.8 3.8 0 0 0 7 19Z"/>',
    fog: '<path d="M7 14h10a4 4 0 0 0 .6-8A5.5 5.5 0 0 0 7 7.5a3.3 3.3 0 0 0 0 6.5Z"/><path d="M4 18h16M7 21h10"/>',
    drizzle: '<path d="M7 15h10a4 4 0 0 0 .6-8A5.5 5.5 0 0 0 7 8.5a3.3 3.3 0 0 0 0 6.5Z"/><path d="M9 18v1M13 18v1M17 18v1"/>',
    rain: '<path d="M7 14h10a4 4 0 0 0 .6-8A5.5 5.5 0 0 0 7 7.5a3.3 3.3 0 0 0 0 6.5Z"/><path d="m9 17-1 3M13 17l-1 3M17 17l-1 3"/>',
    storm: '<path d="M7 14h10a4 4 0 0 0 .6-8A5.5 5.5 0 0 0 7 7.5a3.3 3.3 0 0 0 0 6.5Z"/><path d="m13 14-2.5 4h3L11 22"/>',
  };
  const wxIcon = (kind) => `<svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="1.6" stroke-linecap="round" stroke-linejoin="round" aria-hidden="true">${WX[kind] || WX.cloudy}</svg>`;
  const empty = (title, hint) => `<div class="empty"><div class="empty-title">${title}</div>${hint ? `<div>${hint}</div>` : ''}</div>`;

  // ---------- pipeline strip ----------
  function renderPipeline(d) {
    const src = d.sources || {};
    const s = d.spark?.meta;
    const stage = (icon, name, key, detail) => {
      const info = src[key] || {};
      const cls = info.age_seconds == null ? 'none' : info.age_seconds <= FRESH[key] ? 'ok' : 'stale';
      const label = cls === 'none' ? 'Belum ada data' : cls === 'ok' ? `Aktif · ${ago(info.age_seconds)}` : `Tertunda · ${ago(info.age_seconds)}`;
      return `<div class="stage"><span class="stage-icon" aria-hidden="true">${icon}</span><div>
        <div class="stage-name">${name}</div><div class="stage-detail">${detail}</div>
        <span class="state ${cls}">${label}</span></div></div>`;
    };
    $('pipeline').innerHTML = [
      stage('📡', 'Kafka · weather-api', 'live_api', `${d.live_api.length} kota dari Open-Meteo`),
      stage('📰', 'Kafka · weather-rss', 'live_rss', `${d.live_rss.length} artikel terbaru`),
      stage('🗄️', 'HDFS → Spark', 'spark', s ? `${s.unique_events} pengukuran dianalisis` : 'Menunggu analisis'),
      `<div class="stage"><span class="stage-icon" aria-hidden="true">📊</span><div>
        <div class="stage-name">Dashboard</div><div class="stage-detail">Refresh otomatis ${REFRESH_MS / 1000} detik</div>
        <span class="state ok">Aktif</span></div></div>`,
    ].join('');
  }

  // ---------- jawaban bisnis ----------
  function renderAnswers(d) {
    const live = d.live_api;
    const sp = d.spark || {};
    const ex = sp.extreme_by_city || [];

    // Q1: kota paling ekstrem
    let html = '<div class="answer-q">Kota paling ekstrem</div>';
    const liveEx = live.map((r) => ({ r, s: statusOf(r) })).filter((x) => x.s.key === 'ekstrem');
    if (ex.length) {
      const top = ex[0];
      html += `<div class="answer-a">${esc(cityName(top))}</div>
        <div class="answer-detail">${top.extreme_count} dari ${top.event_count ?? '?'} pengukuran (${num(top.extreme_pct)}%) melewati ambang ekstrem.</div>
        <div class="chips">${(top.reasons || []).map((x) => `<span class="chip">${esc(x)}</span>`).join('')}</div>`;
    } else if (liveEx.length) {
      html += `<div class="answer-a">${esc(cityName(liveEx[0].r))}</div><div class="answer-detail">Saat ini: ${esc(liveEx[0].s.reasons.join(', '))}.</div>`;
    } else if (sp.temperature_by_city?.length) {
      html += `<div class="answer-a">Tidak ada</div><div class="answer-detail">Belum ada pengukuran yang melewati ambang. Kota terpanas: ${esc(cityName(sp.temperature_by_city[0]))} (${num(sp.temperature_by_city[0].avg_temperature)}°C).</div>`;
    } else {
      html += `<div class="answer-a">—</div><div class="answer-detail">Menunggu hasil analisis Spark.</div>`;
    }
    $('answerExtreme').innerHTML = html;

    // Q2: jam pengiriman terbaik
    const win = sp.delivery_window || [];
    html = '<div class="answer-q">Jam pengiriman paling aman</div>';
    if (win.length) {
      const best = win.slice(0, 3);
      html += `<div class="answer-a">${hh(best[0].hour)}</div>
        <div class="answer-detail">Hujan tercatat di ${num(best[0].rain_pct, 0)}% pengukuran jam ini, kondisi ekstrem ${num(best[0].extreme_pct, 0)}%, suhu rata-rata ${num(best[0].avg_temperature)}°C.</div>
        <div class="chips">${best.slice(1).map((r) => `<span class="chip">alternatif ${hh(r.hour)}</span>`).join('')}</div>`;
    } else {
      html += `<div class="answer-a">—</div><div class="answer-detail">Muncul setelah Spark menganalisis data beberapa jam.</div>`;
    }
    $('answerWindow').innerHTML = html;

    // Q3: ringkasan status
    const counts = { aman: 0, waspada: 0, ekstrem: 0 };
    live.forEach((r) => counts[statusOf(r).key]++);
    html = '<div class="answer-q">Status rute saat ini</div><div class="status-counts">';
    [['ekstrem', 'Ekstrem', 'tunda pengiriman'], ['waspada', 'Waspada', 'hujan / lembap / angin'], ['aman', 'Aman', 'boleh berangkat']].forEach(([k, l, h]) => {
      html += `<div class="status-row">${badge({ key: k, label: l })}<span class="small muted">${h}</span><span class="count num">${counts[k]}</span></div>`;
    });
    $('answerStatus').innerHTML = html + '</div>';
  }

  // ---------- kartu kota ----------
  function renderCities(d) {
    const live = d.live_api.filter(matches);
    const latest = d.live_api.map((r) => r.timestamp).filter(Boolean).sort().pop();
    $('liveCaption').textContent = latest ? `Pengukuran terakhir ${fmtTime(latest)}` : '';
    if (!d.live_api.length) {
      $('citiesGrid').innerHTML = `<div class="card" style="grid-column:1/-1">${empty('Belum ada data live', 'Jalankan <code>python kafka/producer_api.py</code> dan <code>python kafka/consumer_to_hdfs.py</code>.')}</div>`;
      return;
    }
    if (!live.length) {
      $('citiesGrid').innerHTML = `<div class="card" style="grid-column:1/-1">${empty('Tidak ada kota yang cocok')}</div>`;
      return;
    }
    const rank = { ekstrem: 0, waspada: 1, aman: 2 };
    const rowsSorted = live.map((r) => ({ r, s: statusOf(r) })).sort((a, b) => rank[a.s.key] - rank[b.s.key] || (b.r.temperature ?? 0) - (a.r.temperature ?? 0));
    $('citiesGrid').innerHTML = rowsSorted.map(({ r, s }) => `
      <article class="card city is-${s.key}" style="--temp-c:${tempStep(r.temperature)}">
        <div class="city-top"><span class="city-name">${esc(cityName(r))}</span>${badge(s)}</div>
        <div class="city-main">
          <span class="city-temp num">${num(r.temperature)}<small>°C</small></span>
          <span class="city-wx" title="${esc(r.weather_label || '')}">${wxIcon(r.weather_kind)}</span>
        </div>
        <div class="city-label">${esc(r.weather_label || '')}</div>
        <div class="city-meta"><span title="Kelembapan">💧 ${num(r.humidity, 0)}%</span><span title="Kecepatan angin">💨 ${num(r.wind_speed)} km/j</span></div>
        ${s.reasons.length ? `<div class="city-reason">${esc(s.reasons.join(' · '))}</div>` : ''}
        <div class="city-time"><span class="city-code">${esc(r.kode_kota)}</span> · diukur ${fmtTime(r.timestamp)}</div>
      </article>`).join('');
  }

  // ---------- tabel Spark ----------
  function renderTempTable(sp) {
    const all = sp.temperature_by_city || [];
    const data = all.filter(matches);
    if (!all.length) { $('tempTable').innerHTML = empty('Belum ada hasil Spark', 'Jalankan analisis Spark (lihat README langkah 8).'); return; }
    if (!data.length) { $('tempTable').innerHTML = empty('Tidak ada kota yang cocok'); return; }
    const lo = Math.min(...all.map((r) => r.min_temperature)), hi = Math.max(...all.map((r) => r.max_temperature));
    const pos = (v) => (hi === lo ? 50 : ((v - lo) / (hi - lo)) * 100);
    $('tempTable').innerHTML = `<table><thead><tr>
        <th>Kota</th><th class="num">Rata-rata</th><th>Rentang ${num(lo, 0)}–${num(hi, 0)}°C</th><th class="num">Lembap</th><th class="num">Angin</th><th class="num">n</th>
      </tr></thead><tbody>${data.map((r) => `<tr>
        <td class="city-cell">${esc(cityName(r))}</td>
        <td class="num"><span class="temp-swatch" style="background:${tempStep(r.avg_temperature)}"></span>${num(r.avg_temperature)}°</td>
        <td><div class="range" title="min ${num(r.min_temperature)}° · rata-rata ${num(r.avg_temperature)}° · maks ${num(r.max_temperature)}°">
          <div class="range-track"></div>
          <div class="range-bar" style="left:${pos(r.min_temperature)}%;width:${Math.max(pos(r.max_temperature) - pos(r.min_temperature), 1)}%"></div>
          <div class="range-dot" style="left:${pos(r.avg_temperature)}%"></div></div></td>
        <td class="num">${num(r.avg_humidity, 0)}%</td>
        <td class="num">${num(r.avg_wind_speed)}</td>
        <td class="num muted">${r.event_count ?? '—'}</td></tr>`).join('')}</tbody></table>`;
  }

  function renderExtremeTable(sp) {
    if (!sp.temperature_by_city) { $('extremeTable').innerHTML = empty('Belum ada hasil Spark'); return; }
    const data = (sp.extreme_by_city || []).filter(matches);
    if (!data.length) {
      $('extremeTable').innerHTML = empty('Tidak ada kondisi ekstrem', 'Ambang: angin &gt; 40 km/j, kelembapan &gt; 90%, suhu &gt; 35°C');
      return;
    }
    $('extremeTable').innerHTML = `<table><thead><tr><th>Kota</th><th class="num">Kejadian</th><th class="num">% pengukuran</th><th>Penyebab</th></tr></thead>
      <tbody>${data.map((r) => `<tr>
        <td class="city-cell">${esc(cityName(r))}</td>
        <td class="num">${r.extreme_count}</td>
        <td class="num"><div class="pct-bar"><i style="width:${Math.min(r.extreme_pct ?? 0, 100) * 0.6}px"></i>${num(r.extreme_pct)}%</div></td>
        <td><div class="reasons">${(r.reasons || []).map((x) => `<span class="chip">${esc(x)}</span>`).join('')}</div></td></tr>`).join('')}</tbody></table>`;
  }

  function setInsight(id, text) { $(id).textContent = text || ''; }

  // ---------- grafik ----------
  function axisStyle() {
    return {
      grid: { color: cssVar('--grid'), drawTicks: false },
      border: { color: cssVar('--axis') },
      ticks: { color: cssVar('--ink-2'), font: { size: 11 }, padding: 6 },
    };
  }
  // Sumbu jam: tegak, tiap 3 jam, supaya tidak berdesakan.
  function hourAxis(extra = {}) {
    const a = axisStyle();
    return { ...a, ...extra, ticks: { ...a.ticks, maxRotation: 0, autoSkip: false, callback(v) { const l = this.getLabelForValue(v); return Number(l.slice(0, 2)) % 3 === 0 ? l : ''; } } };
  }
  function tooltipStyle() {
    return {
      backgroundColor: cssVar('--surface'), titleColor: cssVar('--ink'), bodyColor: cssVar('--ink-2'),
      borderColor: cssVar('--hairline'), borderWidth: 1, padding: 10, cornerRadius: 8, boxPadding: 4,
      usePointStyle: true,
    };
  }
  function upsertChart(key, canvasId, config) {
    if (charts[key]) {
      charts[key].data = config.data;
      charts[key].options = config.options;
      charts[key].update('none');
    } else {
      charts[key] = new Chart($(canvasId), config);
    }
  }
  function tableHtml(head, body) {
    return `<table><thead><tr>${head.map((h, i) => `<th class="${i ? 'num' : ''}">${h}</th>`).join('')}</tr></thead><tbody>${body.map((r) => `<tr>${r.map((c, i) => `<td class="${i ? 'num' : ''}">${c}</td>`).join('')}</tr>`).join('')}</tbody></table>`;
  }

  function renderHourly(sp) {
    const rows = [...(sp.hourly_temperature_trend || [])].sort((a, b) => a.hour - b.hour);
    if (!rows.length || typeof Chart === 'undefined') { $('hourlyTable').innerHTML = empty('Belum ada data per jam'); return; }
    const forecast = sp.mllib?.status === 'ok' ? sp.mllib.forecast_24h : null;
    const hours = [...new Set([...rows.map((r) => r.hour), ...(forecast ? forecast.map((f) => f.hour) : [])])].sort((a, b) => a - b);
    const byHour = Object.fromEntries(rows.map((r) => [r.hour, r]));
    const fcHour = forecast ? Object.fromEntries(forecast.map((f) => [f.hour, f.predicted_temperature])) : {};
    const s1 = cssVar('--series-1'), s2 = cssVar('--series-2'), surface = cssVar('--surface');
    const datasets = [
      { label: 'Maks', data: hours.map((h) => byHour[h]?.max_temperature ?? null), borderWidth: 0, pointRadius: 0, fill: '+1', backgroundColor: s1 + '2e', spanGaps: true, order: 3 },
      { label: 'Min', data: hours.map((h) => byHour[h]?.min_temperature ?? null), borderWidth: 0, pointRadius: 0, fill: false, spanGaps: true, order: 3 },
      { label: 'Rata-rata', data: hours.map((h) => byHour[h]?.avg_temperature ?? null), borderColor: s1, backgroundColor: s1, borderWidth: 2, tension: 0.35, pointRadius: 4, pointHoverRadius: 6, pointBorderColor: surface, pointBorderWidth: 2, spanGaps: true, order: 1 },
    ];
    if (forecast) datasets.push({ label: 'Prakiraan', data: hours.map((h) => fcHour[h] ?? null), borderColor: s2, backgroundColor: s2, borderWidth: 2, borderDash: [5, 3], tension: 0.35, pointRadius: 0, pointHoverRadius: 4, order: 2 });
    $('legendForecast').hidden = !forecast;

    upsertChart('hourly', 'hourlyChart', {
      type: 'line',
      data: { labels: hours.map(hh), datasets },
      options: {
        responsive: true, maintainAspectRatio: false, animation: false,
        interaction: { mode: 'index', intersect: false },
        plugins: {
          legend: { display: false },
          tooltip: { ...tooltipStyle(), callbacks: { label: (c) => (c.parsed.y == null ? null : ` ${c.dataset.label}: ${c.parsed.y.toFixed(1)}°C`) } },
        },
        scales: { x: hourAxis(), y: { ...axisStyle(), ticks: { ...axisStyle().ticks, callback: (v) => v + '°' } } },
      },
    });

    $('hourlyTable').innerHTML = tableHtml(['Jam', 'Rata-rata', 'Min', 'Maks', 'Hujan', 'Ekstrem', 'n'],
      rows.map((r) => [hh(r.hour), num(r.avg_temperature) + '°', num(r.min_temperature) + '°', num(r.max_temperature) + '°', num(r.rain_pct, 0) + '%', r.extreme_count, r.event_count]));
  }

  function renderRisk(sp) {
    const win = sp.delivery_window || [];
    if (!win.length || typeof Chart === 'undefined') { $('riskTable').innerHTML = empty('Belum ada data'); return; }
    const best = new Set(win.slice(0, 3).map((r) => r.hour));
    const rows = [...win].sort((a, b) => a.hour - b.hour);
    const s1 = cssVar('--series-1'), good = cssVar('--good');
    upsertChart('risk', 'riskChart', {
      type: 'bar',
      data: {
        labels: rows.map((r) => hh(r.hour)),
        datasets: [{
          label: 'Skor risiko', data: rows.map((r) => r.risk_score),
          backgroundColor: rows.map((r) => (best.has(r.hour) ? good : s1)),
          borderRadius: { topLeft: 4, topRight: 4 }, borderSkipped: 'bottom', maxBarThickness: 22,
          minBarLength: 2,
        }],
      },
      options: {
        responsive: true, maintainAspectRatio: false, animation: false,
        plugins: {
          legend: { display: false },
          tooltip: {
            ...tooltipStyle(),
            callbacks: {
              title: (c) => c[0].label + (best.has(rows[c[0].dataIndex].hour) ? ' · teraman' : ''),
              label: (c) => { const r = rows[c.dataIndex]; return [` Skor risiko: ${r.risk_score}`, ` Hujan: ${num(r.rain_pct, 0)}%  ·  Ekstrem: ${num(r.extreme_pct, 0)}%`, ` Suhu rata-rata: ${num(r.avg_temperature)}°C  ·  n=${r.event_count}`]; },
            },
          },
        },
        scales: { x: hourAxis({ grid: { display: false } }), y: { ...axisStyle(), beginAtZero: true } },
      },
    });
    $('riskTable').innerHTML = tableHtml(['Jam', 'Skor risiko', 'Hujan', 'Ekstrem', 'Suhu', 'n'],
      win.map((r) => [hh(r.hour) + (best.has(r.hour) ? ' ✓' : ''), r.risk_score, num(r.rain_pct, 0) + '%', num(r.extreme_pct, 0) + '%', num(r.avg_temperature) + '°', r.event_count]));
  }

  // ---------- berita ----------
  function renderNews(d) {
    const items = d.live_rss || [];
    const alerts = items.filter((n) => n.source === 'BMKG');
    const news = items.filter((n) => n.source !== 'BMKG');
    $('alertCount').textContent = alerts.length ? `${alerts.length} peringatan` : '';
    $('newsCount').textContent = news.length ? `${news.length} artikel` : '';
    $('newsCaption').textContent = items.length ? `Sumber: ${[...new Set(items.map((n) => n.source))].join(', ')}` : '';
    const warnIcon = '<svg class="icon" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" aria-hidden="true"><path d="M12 3 2.5 20h19L12 3Z"/><path d="M12 10v4.5M12 17.2v.3"/></svg>';

    $('alertList').innerHTML = alerts.length ? alerts.slice(0, 20).map((n) => `<li class="alert"><a href="${esc(safeUrl(n.url))}" target="_blank" rel="noopener">
        <span class="ico">${warnIcon}</span><span class="alert-title">${esc(n.title)}</span>
        <span class="alert-meta">${fmtTime(n.published_at || n.timestamp)}</span></a></li>`).join('')
      : `<li>${empty('Belum ada peringatan', 'Jalankan <code>python kafka/producer_rss.py</code>.')}</li>`;

    $('newsList').innerHTML = news.length ? news.slice(0, 12).map((n) => `<li><a class="news-item" href="${esc(safeUrl(n.url))}" target="_blank" rel="noopener">
        ${n.image ? `<img class="news-thumb" src="${esc(safeUrl(n.image))}" alt="" loading="lazy">` : '<span class="news-thumb" aria-hidden="true">📰</span>'}
        <div><div class="news-title">${esc(n.title)}</div>
        ${n.summary ? `<div class="news-summary">${esc(n.summary)}</div>` : ''}
        <div class="news-meta"><span class="news-source">${esc(n.source)}</span><span>${fmtTime(n.published_at || n.timestamp)}</span></div></div></a></li>`).join('')
      : `<li>${empty('Belum ada berita cuaca')}</li>`;
  }

  // ---------- main ----------
  function render() {
    if (!state) return;
    const sp = state.spark || {};
    const ins = sp.insights || {};
    renderPipeline(state);
    renderAnswers(state);
    renderCities(state);
    renderTempTable(sp);
    renderExtremeTable(sp);
    renderHourly(sp);
    renderRisk(sp);
    renderNews(state);
    setInsight('insightTemperature', ins.temperature);
    setInsight('insightExtreme', ins.extreme);
    setInsight('insightHourly', [ins.hourly, ins.mllib].filter(Boolean).join(' '));
    setInsight('insightDelivery', ins.delivery);
    const m = sp.meta;
    $('sparkCaption').textContent = m ? `${m.unique_events} pengukuran unik (${m.duplicates_removed} duplikat dibuang), ${fmtTime(m.data_from)} – ${fmtTime(m.data_to)}` : '';
    $('footerMeta').textContent = m ? `Analisis Spark terakhir: ${fmtTime(m.generated_at)}` : '';
  }

  async function refresh() {
    try {
      const res = await fetch('/api/data', { cache: 'no-store' });
      if (!res.ok) throw new Error('HTTP ' + res.status);
      state = await res.json();
      $('refreshState').classList.remove('offline');
      $('lastUpdated').textContent = 'Diperbarui ' + new Date().toLocaleTimeString('id-ID', { hour: '2-digit', minute: '2-digit', second: '2-digit' });
      render();
    } catch (err) {
      console.error('Gagal memuat /api/data:', err);
      $('refreshState').classList.add('offline');
      $('lastUpdated').textContent = 'Server tidak merespons';
    }
  }

  $('searchInput').addEventListener('input', (e) => { query = e.target.value.trim().toLowerCase(); render(); });
  window.matchMedia('(prefers-color-scheme: dark)').addEventListener('change', render);
  refresh();
  setInterval(refresh, REFRESH_MS);
})();
