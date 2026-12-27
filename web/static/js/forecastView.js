import {
  WEATHER_METRIC_SVGS,
  cleanRoadName,
  escapeHtml,
  formatNumber,
  getWeatherSvg
} from './constants.js';

let mlForecastChart = null;
let mlImpactChart = null;
let mlBacktestChart = null;

function getRiskColor(risk) {
  const lower = String(risk || '').toLowerCase();
  if (lower.includes('rất cao')) return '#dc2626';
  if (lower.includes('cao')) return '#f97316';
  if (lower.includes('trung')) return '#f59e0b';
  return '#10ac84';
}

export function renderMapWeatherChip(weather, cityId) {
  const chip = document.getElementById('mapWeatherChip');
  const iconEl = document.getElementById('mapWeatherIcon');
  const textEl = document.getElementById('mapWeatherText');
  const metricsEl = document.getElementById('mapWeatherMetrics');
  if (!chip || !iconEl || !textEl) return;

  if (!weather || cityId === 'ALL' || weather.temp_c === null || weather.temp_c === undefined) {
    chip.hidden = true;
    chip.className = 'weather-chip';
    chip.removeAttribute('title');
    if (metricsEl) metricsEl.replaceChildren();
    return;
  }

  const temp = Math.round(Number(weather.temp_c));
  const rawDesc = String(weather.weather_desc || weather.weather_main || '').trim();
  const desc = rawDesc ? `${rawDesc.charAt(0).toUpperCase()}${rawDesc.slice(1)}` : 'Ổn định';
  const rainMm = Number(weather.rain_1h_mm) || 0;
  const main = String(weather.weather_main || '').toLowerCase();

  chip.className = 'weather-chip';
  if (main.includes('thunder') || main.includes('storm')) {
    chip.classList.add('is-storm');
  } else if (main.includes('rain') || main.includes('drizzle') || rainMm > 0) {
    chip.classList.add('is-rain');
  } else if (temp >= 34) {
    chip.classList.add('is-hot');
  }

  iconEl.innerHTML = getWeatherSvg(weather.weather_main, rainMm);
  textEl.textContent = `${temp}°C · ${desc}`;

  if (metricsEl) {
    const segs = [];
    if (weather.feels_like_c !== null && weather.feels_like_c !== undefined) {
      segs.push({ svg: WEATHER_METRIC_SVGS.feels, text: `Cảm giác ${Math.round(Number(weather.feels_like_c))}°C`, cls: 'weather-metric' });
    }
    if (weather.humidity_pct !== null && weather.humidity_pct !== undefined) {
      segs.push({ svg: WEATHER_METRIC_SVGS.humidity, text: `Độ ẩm ${weather.humidity_pct}%`, cls: 'weather-metric' });
    }
    segs.push({
      svg: WEATHER_METRIC_SVGS.rain,
      text: `Mưa ${formatNumber(rainMm, 1)} mm/h`,
      cls: rainMm > 0 ? 'weather-metric is-rain-alert' : 'weather-metric'
    });
    if (weather.wind_speed_ms !== null && weather.wind_speed_ms !== undefined) {
      segs.push({ svg: WEATHER_METRIC_SVGS.wind, text: `Gió ${formatNumber(weather.wind_speed_ms, 1)} m/s`, cls: 'weather-metric' });
    }
    if (weather.visibility_m !== null && weather.visibility_m !== undefined) {
      segs.push({ svg: WEATHER_METRIC_SVGS.visibility, text: `Tầm nhìn ${formatNumber(Number(weather.visibility_m) / 1000, 1)} km`, cls: 'weather-metric' });
    }
    metricsEl.innerHTML = segs
      .map((s) => `<span class="${s.cls}">${s.svg}<span>${escapeHtml(s.text)}</span></span>`)
      .join('');
  }

  const tooltipParts = [];
  if (weather.pressure_hpa !== null && weather.pressure_hpa !== undefined) {
    tooltipParts.push(`Áp suất ${weather.pressure_hpa} hPa`);
  }
  if (weather.clouds_pct !== null && weather.clouds_pct !== undefined) {
    tooltipParts.push(`Độ phủ mây ${weather.clouds_pct}%`);
  }
  const fTemp = weather.forecast_temp_3h_c !== null && weather.forecast_temp_3h_c !== undefined
    ? `${Math.round(Number(weather.forecast_temp_3h_c))}°C`
    : '--';
  const fRain = formatNumber(weather.forecast_rain_3h_mm ?? 0, 1);
  tooltipParts.push(`Dự báo 3h tới: ${fTemp}, mưa ${fRain} mm`);
  chip.title = tooltipParts.join(' · ');
  chip.hidden = false;
}

export const renderWeatherChip = renderMapWeatherChip;

export function renderForecastWeatherBar(weather, cityId) {
  const bar = document.getElementById('forecastWeatherBar');
  if (!bar) return;

  if (!weather || cityId === 'ALL' || weather.temp_c === null || weather.temp_c === undefined) {
    bar.hidden = true;
    bar.replaceChildren();
    return;
  }

  const rainMm = Number(weather.rain_1h_mm) || 0;
  const rawDesc = String(weather.weather_desc || weather.weather_main || '').trim();
  const desc = rawDesc ? `${rawDesc.charAt(0).toUpperCase()}${rawDesc.slice(1)}` : 'Ổn định';
  const items = [
    { svg: getWeatherSvg(weather.weather_main, rainMm), text: `${Math.round(Number(weather.temp_c))}°C · ${desc}`, cls: 'forecast-weather-item is-highlight' }
  ];
  if (weather.feels_like_c != null) {
    items.push({ svg: WEATHER_METRIC_SVGS.feels, text: `Cảm giác ${Math.round(Number(weather.feels_like_c))}°C`, cls: 'forecast-weather-item' });
  }
  if (weather.humidity_pct != null) {
    items.push({ svg: WEATHER_METRIC_SVGS.humidity, text: `Độ ẩm ${weather.humidity_pct}%`, cls: 'forecast-weather-item' });
  }
  if (weather.pressure_hpa != null) {
    items.push({ svg: WEATHER_METRIC_SVGS.pressure, text: `${weather.pressure_hpa} hPa`, cls: 'forecast-weather-item' });
  }
  if (weather.clouds_pct != null) {
    items.push({ svg: WEATHER_METRIC_SVGS.cloud, text: `Mây ${weather.clouds_pct}%`, cls: 'forecast-weather-item' });
  }
  if (weather.wind_speed_ms != null) {
    items.push({ svg: WEATHER_METRIC_SVGS.wind, text: `Gió ${formatNumber(weather.wind_speed_ms, 1)} m/s`, cls: 'forecast-weather-item' });
  }
  if (weather.visibility_m != null) {
    items.push({ svg: WEATHER_METRIC_SVGS.visibility, text: `Tầm nhìn ${formatNumber(Number(weather.visibility_m) / 1000, 1)} km`, cls: 'forecast-weather-item' });
  }
  items.push({ svg: WEATHER_METRIC_SVGS.rain, text: `Mưa 1h: ${formatNumber(rainMm, 1)} mm`, cls: rainMm > 0 ? 'forecast-weather-item is-highlight' : 'forecast-weather-item' });
  const fTemp = weather.forecast_temp_3h_c != null ? `${Math.round(Number(weather.forecast_temp_3h_c))}°C` : '--';
  const fRain = formatNumber(weather.forecast_rain_3h_mm ?? 0, 1);
  items.push({ svg: WEATHER_METRIC_SVGS.info, text: `Dự báo 3h tới: ${fTemp} · mưa ${fRain} mm`, cls: 'forecast-weather-item is-highlight' });

  bar.innerHTML = items.map((it) => `<span class="${it.cls}">${it.svg}<span>${escapeHtml(it.text)}</span></span>`).join('');
  bar.hidden = false;
}

export function renderForecastCards(points) {
  const grid = document.getElementById('forecastCardsGrid');
  if (!grid) return;

  if (!Array.isArray(points) || points.length === 0) {
    grid.innerHTML = '<article class="forecast-card"><p class="forecast-card-note">Chưa có dữ liệu dự báo cho khu vực này.</p></article>';
    return;
  }

  grid.innerHTML = points.map((pt) => {
    const horizon = Number(pt.horizon_hours) || 1;
    const hourLabel = pt.hour_label || `+${horizon}h`;
    const predInc = formatNumber(pt.predicted_incidents || 0, 1);
    const predDelay = formatNumber(pt.predicted_avg_delay_minutes || 0, 1);
    const note = pt.weather_impact_note || 'Thời tiết ổn định';
    return `
      <article class="forecast-card">
        <div class="forecast-card-top">
          <span class="forecast-horizon">+${horizon} giờ · <span class="forecast-time">${escapeHtml(hourLabel)}</span></span>
        </div>
        <div class="forecast-card-metrics">
          <span class="fc-metric"><strong class="fc-metric-val">${escapeHtml(predInc)}</strong><span class="fc-metric-unit">điểm dự kiến</span></span>
          <span class="fc-metric"><strong class="fc-metric-val">${escapeHtml(predDelay)}</strong><span class="fc-metric-unit">phút trễ TB</span></span>
        </div>
        <p class="forecast-card-note">${WEATHER_METRIC_SVGS.info}<span>${escapeHtml(note)}</span></p>
      </article>
    `;
  }).join('');
}

export function renderMlForecastChart(current, points) {
  const canvas = document.getElementById('mlForecastChart');
  const emptyEl = document.getElementById('mlForecastChartEmpty');
  if (!canvas || !emptyEl) return;

  const hasPoints = Array.isArray(points) && points.length > 0;
  canvas.hidden = !hasPoints;
  emptyEl.hidden = hasPoints;
  if (!hasPoints) {
    if (mlForecastChart) {
      mlForecastChart.destroy();
      mlForecastChart = null;
    }
    return;
  }

  const labels = ['Hiện tại (0h)', ...points.map((p) => `+${p.horizon_hours}h (${p.hour_label || ''})`)];
  const incidents = [
    Number(current?.total_incidents) || 0,
    ...points.map((p) => Number(p.predicted_incidents) || 0)
  ];
  const delays = [
    Number(current?.avg_delay_minutes) || 0,
    ...points.map((p) => Number(p.predicted_avg_delay_minutes) || 0)
  ];
  const barColors = [
    '#64748b',
    ...points.map((p) => getRiskColor(p.risk_level))
  ];
  const prefersReducedMotion = window.matchMedia('(prefers-reduced-motion: reduce)').matches;

  if (mlForecastChart) {
    mlForecastChart.data.labels = labels;
    mlForecastChart.data.datasets[0].data = incidents;
    mlForecastChart.data.datasets[0].backgroundColor = barColors;
    mlForecastChart.data.datasets[1].data = delays;
    mlForecastChart.options.animation = prefersReducedMotion ? false : { duration: 400 };
    mlForecastChart.update(prefersReducedMotion ? 'none' : undefined);
    return;
  }

  mlForecastChart = new Chart(canvas.getContext('2d'), {
    data: {
      labels,
      datasets: [
        {
          type: 'bar',
          label: 'Điểm ùn tắc',
          data: incidents,
          backgroundColor: barColors,
          borderRadius: 8,
          maxBarThickness: 46,
          yAxisID: 'y',
          order: 2
        },
        {
          type: 'line',
          label: 'Độ trễ TB (phút)',
          data: delays,
          borderColor: '#1e40af',
          backgroundColor: 'rgba(30, 64, 175, 0.12)',
          borderWidth: 2.5,
          tension: 0.35,
          pointRadius: 4,
          pointHoverRadius: 6,
          yAxisID: 'y1',
          order: 1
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
        x: { grid: { display: false }, ticks: { font: { size: 11 } } },
        y: { type: 'linear', position: 'left', beginAtZero: true, title: { display: true, text: 'Số điểm ùn tắc' } },
        y1: { type: 'linear', position: 'right', beginAtZero: true, grid: { drawOnChartArea: false }, title: { display: true, text: 'Độ trễ TB (phút)' } }
      }
    }
  });
}

export function renderMlImpactChart(factors) {
  const canvas = document.getElementById('mlImpactChart');
  const emptyEl = document.getElementById('mlImpactChartEmpty');
  if (!canvas || !emptyEl) return;

  const rows = Array.isArray(factors) ? factors : [];
  canvas.hidden = rows.length === 0;
  emptyEl.hidden = rows.length > 0;
  if (rows.length === 0) {
    if (mlImpactChart) {
      mlImpactChart.destroy();
      mlImpactChart = null;
    }
    return;
  }

  const labels = rows.map((f) => f.label || f.key);
  const scores = rows.map((f) => Math.max(0, Math.min(100, Number(f.score) || 0)));
  const colors = rows.map((f) => {
    if (f.level === 'high') return '#dc2626';
    if (f.level === 'medium') return '#f59e0b';
    return '#10ac84';
  });
  const prefersReducedMotion = window.matchMedia('(prefers-reduced-motion: reduce)').matches;
  const tooltipCallbacks = {
    label(context) {
      const factor = rows[context.dataIndex] || {};
      return `Mức độ: ${context.raw}/100 (${factor.value_text || ''})`;
    }
  };

  if (mlImpactChart) {
    mlImpactChart.data.labels = labels;
    mlImpactChart.data.datasets[0].data = scores;
    mlImpactChart.data.datasets[0].backgroundColor = colors;
    mlImpactChart.options.plugins.tooltip.callbacks = tooltipCallbacks;
    mlImpactChart.options.animation = prefersReducedMotion ? false : { duration: 400 };
    mlImpactChart.update(prefersReducedMotion ? 'none' : undefined);
    return;
  }

  mlImpactChart = new Chart(canvas.getContext('2d'), {
    type: 'bar',
    data: {
      labels,
      datasets: [{
        label: 'Chỉ số tác động (0–100)',
        data: scores,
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
        x: { min: 0, max: 100, title: { display: true, text: 'Điểm tác động (0–100)' } },
        y: { grid: { display: false }, ticks: { font: { size: 11.5 } } }
      }
    }
  });
}

export function renderCorridorForecastList(corridors, cityId) {
  const listEl = document.getElementById('corridorForecastList');
  const emptyEl = document.getElementById('corridorForecastEmpty');
  if (!listEl || !emptyEl) return;

  const rows = Array.isArray(corridors) ? corridors : [];
  listEl.hidden = rows.length === 0;
  emptyEl.hidden = rows.length > 0;
  if (rows.length === 0) {
    listEl.replaceChildren();
    return;
  }

  listEl.innerHTML = rows.map((row, index) => {
    const road = cleanRoadName(row.road_name) || 'Tuyến đường chưa rõ';
    const cityPrefix = cityId === 'ALL' && row.city_name ? `${row.city_name} · ` : '';
    const peakHour = row.peak_hour_label || '--:--';
    const recurrence = Number(row.recurrence_count) || 1;
    const predDelay = formatNumber(row.predicted_delay_minutes || 0, 1);
    return `
      <li class="corridor-item">
        <div class="corridor-left">
          <span class="corridor-rank" aria-hidden="true">${index + 1}</span>
          <div class="corridor-copy">
            <span class="corridor-road" title="${escapeHtml(road)}">${escapeHtml(road)}</span>
            <span class="corridor-meta">${escapeHtml(cityPrefix)}Dự kiến đỉnh lúc ${escapeHtml(peakHour)} · Lặp lại ${recurrence} lần/7 ngày</span>
          </div>
        </div>
        <span class="corridor-delay">+${escapeHtml(predDelay)} phút</span>
      </li>
    `;
  }).join('');
}

export function renderMlBacktestChart(backtest) {
  const canvas = document.getElementById('mlBacktestChart');
  const emptyEl = document.getElementById('mlBacktestEmpty');
  const summaryEl = document.getElementById('mlBacktestSummary');
  if (!canvas || !emptyEl) return;

  const points = Array.isArray(backtest?.points) ? backtest.points : [];
  const hasData = points.length > 0;
  canvas.hidden = !hasData;
  emptyEl.hidden = hasData;

  if (summaryEl) {
    summaryEl.className = 'corr-lift-pill';
    if (hasData && backtest?.accuracy_pct !== null && backtest?.accuracy_pct !== undefined) {
      summaryEl.textContent = `Độ khớp ~${formatNumber(backtest.accuracy_pct, 1)}% · ${formatNumber(backtest.sample_count || points.length, 0)} khung giờ`;
      summaryEl.classList.add(Number(backtest.accuracy_pct) >= 75 ? 'is-good' : 'is-warn');
      summaryEl.hidden = false;
    } else {
      summaryEl.hidden = true;
    }
  }

  if (!hasData) {
    if (mlBacktestChart) {
      mlBacktestChart.destroy();
      mlBacktestChart = null;
    }
    return;
  }

  const labels = points.map((p) => p.hour_label || p.forecast_for_vn || '');
  const actuals = points.map((p) => Number(p.actual_incidents) || 0);
  const preds = points.map((p) => Number(p.predicted_incidents) || 0);
  const prefersReducedMotion = window.matchMedia('(prefers-reduced-motion: reduce)').matches;

  if (mlBacktestChart) {
    mlBacktestChart.data.labels = labels;
    mlBacktestChart.data.datasets[0].data = actuals;
    mlBacktestChart.data.datasets[1].data = preds;
    mlBacktestChart.options.animation = prefersReducedMotion ? false : { duration: 400 };
    mlBacktestChart.update(prefersReducedMotion ? 'none' : undefined);
    return;
  }

  mlBacktestChart = new Chart(canvas.getContext('2d'), {
    type: 'line',
    data: {
      labels,
      datasets: [
        {
          label: 'Thực tế (điểm)',
          data: actuals,
          borderColor: '#1e40af',
          backgroundColor: 'rgba(30, 64, 175, 0.12)',
          fill: false,
          borderWidth: 2.5,
          tension: 0.3,
          pointRadius: 3
        },
        {
          label: 'Đã dự báo (điểm)',
          data: preds,
          borderColor: '#7c3aed',
          backgroundColor: 'rgba(124, 58, 237, 0.1)',
          borderDash: [5, 4],
          fill: false,
          borderWidth: 2,
          tension: 0.3,
          pointRadius: 2.5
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
        x: { grid: { display: false }, ticks: { maxTicksLimit: 8, maxRotation: 0, font: { size: 10.5 } } },
        y: { beginAtZero: true, title: { display: true, text: 'Số điểm ùn tắc' } }
      }
    }
  });
}

export function renderForecastView(weather, forecast, cityId, { backtest = null, corridorForecasts = [] } = {}) {
  const points = Array.isArray(forecast?.points) ? forecast.points : [];
  renderForecastWeatherBar(weather, cityId);
  renderForecastCards(points);
  renderMlForecastChart(forecast?.current || null, points);
  renderMlImpactChart(forecast?.factors || []);
  renderCorridorForecastList(corridorForecasts, cityId);
  renderMlBacktestChart(backtest);
}
