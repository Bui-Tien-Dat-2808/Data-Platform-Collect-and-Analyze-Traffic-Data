import {
  cleanRoadName,
  formatNumber,
  localizeIncidentType,
  safeColor
} from './constants.js';

let hourlyTrendChart = null;
let cityComparisonChart = null;
let severityChart = null;
let topRoadsChart = null;

export function renderLifecycleSummary(lifecycle) {
  const totalEl = document.getElementById('lcTotal');
  const clearedEl = document.getElementById('lcCleared');
  const activeEl = document.getElementById('lcActive');
  const mttcEl = document.getElementById('lcMttc');
  if (!totalEl || !clearedEl || !activeEl || !mttcEl) return;

  if (!lifecycle || typeof lifecycle !== 'object') {
    totalEl.textContent = '--';
    clearedEl.textContent = '--';
    activeEl.textContent = '--';
    mttcEl.textContent = '--';
    return;
  }

  const total = Number(lifecycle.total_unique_incidents) || 0;
  const cleared = Number(lifecycle.cleared_incidents) || 0;
  const active = Number(lifecycle.active_incidents) || 0;
  const mttc = Number(lifecycle.avg_clear_minutes) || 0;

  totalEl.textContent = formatNumber(total, 0);
  clearedEl.textContent = formatNumber(cleared, 0);
  activeEl.textContent = formatNumber(active, 0);
  mttcEl.textContent = total > 0 && mttc > 0 ? `${formatNumber(mttc, 1)} phút` : '--';
}

export function renderHourlyTrendChart(hourly) {
  const canvas = document.getElementById('hourlyTrendChart');
  const emptyEl = document.getElementById('hourlyTrendEmpty');
  if (!canvas || !emptyEl) return;

  const rows = Array.isArray(hourly) ? hourly : [];
  canvas.hidden = rows.length === 0;
  emptyEl.hidden = rows.length > 0;

  if (rows.length === 0) {
    if (hourlyTrendChart) {
      hourlyTrendChart.destroy();
      hourlyTrendChart = null;
    }
    return;
  }

  const labels = rows.map((r) => r.hour_label || `${String(r.hour_key).padStart(2, '0')}:00`);
  const counts = rows.map((r) => Number(r.total_incidents) || 0);
  const avgDelays = rows.map((r) => Number(r.avg_delay_minutes) || 0);

  const prefersReducedMotion = window.matchMedia('(prefers-reduced-motion: reduce)').matches;
  const ctx = canvas.getContext('2d');
  const areaGradient = ctx.createLinearGradient(0, 0, 0, canvas.clientHeight || 240);
  areaGradient.addColorStop(0, 'rgba(30, 64, 175, 0.34)');
  areaGradient.addColorStop(1, 'rgba(30, 64, 175, 0.02)');

  if (hourlyTrendChart) {
    hourlyTrendChart.data.labels = labels;
    hourlyTrendChart.data.datasets[0].data = counts;
    hourlyTrendChart.data.datasets[0].backgroundColor = areaGradient;
    hourlyTrendChart.data.datasets[1].data = avgDelays;
    hourlyTrendChart.options.animation = prefersReducedMotion ? false : { duration: 400 };
    hourlyTrendChart.update(prefersReducedMotion ? 'none' : undefined);
    return;
  }

  hourlyTrendChart = new Chart(ctx, {
    type: 'line',
    data: {
      labels,
      datasets: [
        {
          label: 'Số sự cố',
          data: counts,
          borderColor: '#1e40af',
          backgroundColor: areaGradient,
          fill: true,
          borderWidth: 2.5,
          tension: 0.35,
          pointRadius: 2.5,
          pointHoverRadius: 5,
          yAxisID: 'y'
        },
        {
          label: 'Độ trễ TB (phút)',
          data: avgDelays,
          borderColor: '#ea2027',
          backgroundColor: 'rgba(234, 32, 39, 0.08)',
          borderDash: [5, 4],
          fill: false,
          borderWidth: 2,
          tension: 0.35,
          pointRadius: 2,
          pointHoverRadius: 4,
          yAxisID: 'y1'
        }
      ]
    },
    options: {
      responsive: true,
      maintainAspectRatio: false,
      animation: prefersReducedMotion ? false : { duration: 400 },
      interaction: { mode: 'index', intersect: false },
      plugins: {
        legend: { position: 'top', labels: { boxWidth: 12, font: { size: 11.5 } } }
      },
      scales: {
        x: { grid: { display: false }, ticks: { maxTicksLimit: 12, maxRotation: 0, font: { size: 10.5 } } },
        y: {
          type: 'linear',
          position: 'left',
          beginAtZero: true,
          title: { display: true, text: 'Số sự cố' }
        },
        y1: {
          type: 'linear',
          position: 'right',
          beginAtZero: true,
          grid: { drawOnChartArea: false },
          title: { display: true, text: 'Độ trễ TB (phút)' }
        }
      }
    }
  });
}

export function renderCityComparison(comparison, { activeCityId = 'HAN', onSelectCity = null } = {}) {
  const canvas = document.getElementById('cityComparisonChart');
  const listEl = document.getElementById('cityComparisonList');
  const emptyEl = document.getElementById('cityComparisonEmpty');
  if (!canvas || !listEl || !emptyEl) return;

  const rows = Array.isArray(comparison) ? comparison : [];
  canvas.hidden = rows.length === 0;
  listEl.hidden = rows.length === 0;
  emptyEl.hidden = rows.length > 0;

  if (rows.length === 0) {
    if (cityComparisonChart) {
      cityComparisonChart.destroy();
      cityComparisonChart = null;
    }
    listEl.replaceChildren();
    return;
  }

  const chartRows = rows.slice(0, 12);
  const labels = chartRows.map((r) => r.city_name || r.city_id);
  const counts = chartRows.map((r) => Number(r.total_incidents) || 0);
  const bgColors = chartRows.map((r) => (r.city_id === activeCityId ? '#1e40af' : '#94a3b8'));
  const prefersReducedMotion = window.matchMedia('(prefers-reduced-motion: reduce)').matches;

  const selectCity = (cityId) => {
    if (cityId && typeof onSelectCity === 'function') {
      onSelectCity(cityId);
    }
  };

  if (cityComparisonChart) {
    cityComparisonChart.data.labels = labels;
    cityComparisonChart.data.datasets[0].data = counts;
    cityComparisonChart.data.datasets[0].backgroundColor = bgColors;
    cityComparisonChart.options.onClick = (_event, elements) => {
      if (!elements || elements.length === 0) return;
      const clickedRow = chartRows[elements[0].index];
      if (clickedRow) selectCity(clickedRow.city_id);
    };
    cityComparisonChart.options.animation = prefersReducedMotion ? false : { duration: 400 };
    cityComparisonChart.update(prefersReducedMotion ? 'none' : undefined);
  } else {
    cityComparisonChart = new Chart(canvas.getContext('2d'), {
      type: 'bar',
      data: {
        labels,
        datasets: [{
          label: 'Số sự cố hiện tại',
          data: counts,
          backgroundColor: bgColors,
          borderRadius: 6
        }]
      },
      options: {
        indexAxis: 'y',
        responsive: true,
        maintainAspectRatio: false,
        animation: prefersReducedMotion ? false : { duration: 400 },
        onClick(_event, elements) {
          if (!elements || elements.length === 0) return;
          const clickedRow = chartRows[elements[0].index];
          if (clickedRow) selectCity(clickedRow.city_id);
        },
        plugins: { legend: { display: false } },
        scales: {
          x: { beginAtZero: true },
          y: { grid: { display: false }, ticks: { font: { size: 11 } } }
        }
      }
    });
  }

  listEl.replaceChildren();
  rows.forEach((row) => {
    const li = document.createElement('li');
    const btn = document.createElement('button');
    btn.type = 'button';
    btn.className = 'comparison-row-btn';
    btn.setAttribute('aria-current', String(row.city_id === activeCityId));

    const left = document.createElement('div');
    left.style.minWidth = '0';
    const title = document.createElement('div');
    title.className = 'comparison-city';
    title.textContent = row.city_name || row.city_id;
    const meta = document.createElement('div');
    meta.className = 'comparison-meta';
    meta.textContent = `Trễ TB ${formatNumber(row.avg_delay_minutes || 0, 1)} phút · ${formatNumber(row.total_length_km || 0, 1)} km`;
    left.append(title, meta);

    const badge = document.createElement('span');
    badge.className = 'comparison-count';
    badge.textContent = `${formatNumber(row.total_incidents || 0, 0)} sự cố`;

    btn.append(left, badge);
    btn.addEventListener('click', () => selectCity(row.city_id));
    li.appendChild(btn);
    listEl.appendChild(li);
  });
}

export function renderSeverityChart(breakdown) {
  const canvas = document.getElementById('severityChart');
  const emptyEl = document.getElementById('severityEmpty');
  if (!canvas || !emptyEl) return;

  const rows = Array.isArray(breakdown) ? breakdown : [];
  const hasAny = rows.some((r) => Number(r.incident_count) > 0);
  canvas.hidden = !hasAny;
  emptyEl.hidden = hasAny;

  if (!hasAny) {
    if (severityChart) {
      severityChart.destroy();
      severityChart = null;
    }
    return;
  }

  const labels = rows.map((r) => r.label || r.severity);
  const counts = rows.map((r) => Number(r.incident_count) || 0);
  const colors = rows.map((r) => safeColor(r.color_hex));
  const prefersReducedMotion = window.matchMedia('(prefers-reduced-motion: reduce)').matches;

  if (severityChart) {
    severityChart.data.labels = labels;
    severityChart.data.datasets[0].data = counts;
    severityChart.data.datasets[0].backgroundColor = colors;
    severityChart.options.animation = prefersReducedMotion ? false : { duration: 400 };
    severityChart.update(prefersReducedMotion ? 'none' : undefined);
    return;
  }

  severityChart = new Chart(canvas.getContext('2d'), {
    type: 'bar',
    data: {
      labels,
      datasets: [{
        label: 'Số sự cố',
        data: counts,
        backgroundColor: colors,
        borderRadius: 8
      }]
    },
    options: {
      indexAxis: 'y',
      responsive: true,
      maintainAspectRatio: false,
      animation: prefersReducedMotion ? false : { duration: 400 },
      plugins: { legend: { display: false } },
      scales: {
        x: { beginAtZero: true, ticks: { precision: 0 } },
        y: { grid: { display: false }, ticks: { font: { size: 11.5 } } }
      }
    }
  });
}

export function renderTopRoadsChart(topRoads, { activeCityId = 'HAN' } = {}) {
  const canvas = document.getElementById('topRoadsChart');
  const emptyEl = document.getElementById('topRoadsEmpty');
  if (!canvas || !emptyEl) return;

  const rows = Array.isArray(topRoads) ? topRoads : [];
  canvas.hidden = rows.length === 0;
  emptyEl.hidden = rows.length > 0;

  if (rows.length === 0) {
    if (topRoadsChart) {
      topRoadsChart.destroy();
      topRoadsChart = null;
    }
    return;
  }

  const maxLabelLen = window.innerWidth <= 560 ? 18 : 28;
  const labels = rows.map((r) => {
    const road = cleanRoadName(r.road_from) || cleanRoadName(r.road_to) || 'Tuyến đường chưa rõ';
    const prefix = activeCityId === 'ALL' && r.city_name ? `${r.city_name}: ` : '';
    const full = `${prefix}${road}`;
    return full.length > maxLabelLen ? `${full.slice(0, maxLabelLen)}…` : full;
  });
  const delays = rows.map((r) => Number(r.delay_minutes) || 0);
  const colors = rows.map((r) => safeColor(r.color_hex));
  const prefersReducedMotion = window.matchMedia('(prefers-reduced-motion: reduce)').matches;

  const tooltipCallbacks = {
    title(items) {
      const idx = items?.[0]?.dataIndex ?? 0;
      const r = rows[idx] || {};
      const fromName = cleanRoadName(r.road_from) || 'Không rõ';
      const toName = cleanRoadName(r.road_to);
      const cityPrefix = r.city_name ? `[${r.city_name}] ` : '';
      return `${cityPrefix}${fromName}${toName ? ` → ${toName}` : ''}`;
    },
    label(context) {
      const r = rows[context.dataIndex] || {};
      const typeVi = localizeIncidentType(r.type_label) || 'Sự cố';
      return `Trễ ${formatNumber(r.delay_minutes || 0, 1)} phút · ${formatNumber(r.length_km || 0, 2)} km (${typeVi})`;
    }
  };

  if (topRoadsChart) {
    topRoadsChart.data.labels = labels;
    topRoadsChart.data.datasets[0].data = delays;
    topRoadsChart.data.datasets[0].backgroundColor = colors;
    topRoadsChart.options.plugins.tooltip.callbacks = tooltipCallbacks;
    topRoadsChart.options.animation = prefersReducedMotion ? false : { duration: 400 };
    topRoadsChart.update(prefersReducedMotion ? 'none' : undefined);
    return;
  }

  topRoadsChart = new Chart(canvas.getContext('2d'), {
    type: 'bar',
    data: {
      labels,
      datasets: [{
        label: 'Thời gian trễ (phút)',
        data: delays,
        backgroundColor: colors,
        borderRadius: 8
      }]
    },
    options: {
      indexAxis: 'y',
      responsive: true,
      maintainAspectRatio: false,
      animation: prefersReducedMotion ? false : { duration: 400 },
      plugins: {
        legend: { display: false },
        tooltip: { callbacks: tooltipCallbacks }
      },
      scales: {
        x: { beginAtZero: true, title: { display: true, text: 'Phút trễ' } },
        y: { grid: { display: false }, ticks: { font: { size: 11 } } }
      }
    }
  });
}
