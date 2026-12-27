import {
  chartColorByLabel,
  cleanRoadName,
  conciseIncidentType,
  escapeHtml,
  fallbackChartColors,
  fetchJson,
  formatNumber,
  getIncidentGroup,
  localizeDescription,
  localizeIncidentType,
  safeColor,
  severityBadge
} from './js/constants.js';
import {
  renderCityComparison,
  renderHourlyTrendChart,
  renderLifecycleSummary,
  renderSeverityChart,
  renderTopRoadsChart,
  renderWeatherCorrelationChart
} from './js/analyticsView.js';
import {
  renderForecastView,
  renderMapWeatherChip
} from './js/forecastView.js';

const REFRESH_INTERVAL_SECONDS = 60;

let map = null;
let activeMapOverlays = [];
let popupMarker = null;
let popupOpen = false;
let currentCity = 'ALL';
let analyticsCityId = 'ALL';
let analyticsHours = 24;
let forecastCityId = 'ALL';
let refreshCountdown = REFRESH_INTERVAL_SECONDS;
let chartInstance = null;
let activeView = 'map';
let trendsRequestSequence = 0;
let forecastRequestSequence = 0;
let allIncidents = [];
let allMapIncidents = [];
let listFeatures = [];
let mapFeatures = [];
let focusedId = null;
let pendingFocusPopupKey = null;
let lastOverlayClickAt = 0;
let requestSequence = 0;
let weatherRequestSequence = 0;
let activeCategory = 'all';
let activeCameraAnimId = null;
let focusPulseMarker = null;
let hoveredIncidentId = null;
let lastDashboardRefreshAt = Date.now();
let cityToastTimerId = null;
const kpiNumericState = {};
const kpiAnimFrames = {};

let cities = {
  ALL: { name: 'Toàn quốc (Việt Nam)', center: [16.2, 106.8], zoom: 6, tier: 0, region: 'Toàn quốc' },
  HAN: { name: 'Hà Nội', center: [21.0285, 105.8542], zoom: 12, tier: 1, region: 'Miền Bắc' },
  SGN: { name: 'TP. Hồ Chí Minh', center: [10.7769, 106.7009], zoom: 12, tier: 1, region: 'Miền Nam' },
  DAD: { name: 'Đà Nẵng', center: [16.0544, 108.2022], zoom: 13, tier: 1, region: 'Miền Trung' }
};

async function initializeDashboard() {
  setupEventListeners();
  const mapLoad = loadMap4dAndInitialize();
  const citiesLoad = loadCitiesConfig();
  const dashboardLoad = citiesLoad.then(() => {
    loadWeatherChipForCity(currentCity);
    return loadDashboardData(currentCity, { showListSkeleton: true });
  });
  await Promise.all([dashboardLoad, mapLoad]);
  startAutoRefreshTimer();
}

async function loadMap4dAndInitialize() {
  const mapElement = document.getElementById('map');
  mapElement?.removeAttribute('data-map-error');
  try {
    const configResponse = await fetch('/api/map-config');
    if (!configResponse.ok) throw new Error(`Map config returned HTTP ${configResponse.status}`);
    const config = await configResponse.json();
    if (config.status !== 'success' || !config.api_key) {
      throw new Error('MAP4D_API_KEY chưa được cấu hình');
    }

    await waitForMap4d(config.api_key, config.version);
    initMap();
    if (allIncidents.length === 0 && allMapIncidents.length === 0) {
      applyFocus();
    }
  } catch (error) {
    console.error('Không thể khởi tạo bản đồ Map4D:', error);
    if (!mapElement) return;
    mapElement.setAttribute('data-map-error', 'true');
    mapElement.innerHTML =
      '<div class="map-load-error" role="alert">' +
      '<strong>Không thể tải bản đồ Map4D</strong>' +
      '<span>Dữ liệu giao thông vẫn được cập nhật bình thường.</span>' +
      '<button id="btnRetryMap" class="button button-secondary" type="button" style="margin-top:8px;justify-self:center;">Thử tải lại bản đồ</button>' +
      '</div>';
    document.getElementById('btnRetryMap')?.addEventListener('click', () => {
      mapElement.innerHTML = '';
      loadMap4dAndInitialize();
    }, { once: true });
  }
}

function waitForMap4d(apiKey, version = '2.4') {
  if (window.map4d && typeof window.map4d.Map === 'function') {
    return Promise.resolve();
  }

  return new Promise((resolve, reject) => {
    let settled = false;
    let pollId;
    let timeoutId;
    const finish = (callback, value) => {
      if (settled) return;
      settled = true;
      window.clearInterval(pollId);
      window.clearTimeout(timeoutId);
      callback(value);
    };
    const resolveWhenReady = () => {
      if (window.map4d && typeof window.map4d.Map === 'function') {
        finish(resolve);
        return true;
      }
      return false;
    };

    window.onMap4dReady = () => {
      if (!resolveWhenReady()) {
        finish(reject, new Error('Map4D callback fired without exposing the Map class'));
      }
    };

    const script = document.createElement('script');
    script.src = `https://api.map4d.vn/sdk/map/js?version=${encodeURIComponent(version)}&key=${encodeURIComponent(apiKey)}&callback=onMap4dReady`;
    script.async = true;

    timeoutId = window.setTimeout(() => {
      finish(reject, new Error('Map4D SDK không phản hồi trong 12 giây'));
    }, 12000);
    pollId = window.setInterval(resolveWhenReady, 100);

    script.onload = () => {
      if (!resolveWhenReady()) {
        finish(reject, new Error('Map4D SDK đã tải nhưng không cung cấp lớp Map'));
      }
    };
    script.onerror = () => finish(reject, new Error('Không tải được SDK Map4D; kiểm tra key, domain hoặc kết nối'));
    document.head.appendChild(script);
  });
}

if (document.readyState === 'loading') {
  document.addEventListener('DOMContentLoaded', initializeDashboard, { once: true });
} else {
  initializeDashboard();
}

function populateCitySelect(grouped) {
  const targets = [
    ['citySelect', () => currentCity, (val) => { currentCity = val; }],
    ['analyticsCitySelect', () => analyticsCityId, (val) => { analyticsCityId = val; }],
    ['forecastCitySelect', () => forecastCityId, (val) => { forecastCityId = val; }]
  ];

  const templateFragment = document.createDocumentFragment();
  const allOption = document.createElement('option');
  allOption.value = 'ALL';
  allOption.textContent = 'Toàn quốc (Việt Nam)';
  templateFragment.appendChild(allOption);

  grouped.forEach((regionCities, regionLabel) => {
    if (regionCities.length === 0) return;
    const optgroup = document.createElement('optgroup');
    optgroup.label = regionLabel;
    regionCities
      .slice()
      .sort((a, b) => (Number(a.tier) - Number(b.tier)) || String(a.city_name).localeCompare(String(b.city_name), 'vi'))
      .forEach((city) => {
        const option = document.createElement('option');
        option.value = city.city_id;
        option.textContent = city.city_name;
        optgroup.appendChild(option);
      });
    templateFragment.appendChild(optgroup);
  });

  targets.forEach(([elementId, getValue, setValue]) => {
    const selectEl = document.getElementById(elementId);
    if (!selectEl) return;
    selectEl.replaceChildren(templateFragment.cloneNode(true));
    let value = getValue();
    if (!cities[value]) {
      value = 'ALL';
      setValue(value);
    }
    selectEl.value = value;
  });
}

async function loadCitiesConfig() {
  try {
    const response = await fetch('/api/cities');
    if (!response.ok) throw new Error(`Cities API returned HTTP ${response.status}`);
    const result = await response.json();
    if (result.status !== 'success' || !Array.isArray(result.data) || result.data.length === 0) return;

    const nextCities = {
      ALL: { name: 'Toàn quốc (Việt Nam)', center: [16.2, 106.8], zoom: 6, tier: 0, region: 'Toàn quốc' }
    };

    const regionOrder = ['Miền Bắc', 'Miền Trung', 'Miền Nam'];
    const grouped = new Map(regionOrder.map((region) => [region, []]));

    result.data.forEach((city) => {
      const region = city.region || 'Miền Bắc';
      if (!grouped.has(region)) grouped.set(region, []);
      grouped.get(region).push(city);
      nextCities[city.city_id] = {
        name: city.city_name,
        center: [Number(city.center_latitude), Number(city.center_longitude)],
        zoom: Number(city.default_zoom) || 12,
        tier: Number(city.tier) || 2,
        region
      };
    });

    cities = nextCities;
    populateCitySelect(grouped);
    updateMapCityName();
  } catch (error) {
    console.warn('Không thể tải danh sách thành phố; dùng cấu hình mặc định.', error);
  }
}

function initMap() {
  const defaultCity = cities[currentCity];
  map = new window.map4d.Map(document.getElementById('map'), {
    center: { lat: defaultCity.center[0], lng: defaultCity.center[1] },
    zoom: defaultCity.zoom,
    controls: false
  });
  updateMapCityName();
  const mapElement = document.getElementById('map');
  if (!mapElement.dataset.listenersBound) {
    mapElement.dataset.listenersBound = 'true';
    mapElement.addEventListener('keydown', (event) => {
      if (event.key !== 'Enter' && event.key !== ' ') return;
      const markerElement = event.target.closest('[data-incident-id]');
      if (!markerElement) return;
      event.preventDefault();
      selectIncident(markerElement.dataset.incidentId, { keyboard: true });
    });
    mapElement.addEventListener('click', (event) => {
      if (event.target.closest('[data-popup-close]')) {
        event.stopPropagation();
        pendingFocusPopupKey = null;
        closeIncidentPopups();
      }
    });
    ['pointerdown', 'wheel', 'touchstart'].forEach((eventName) => {
      mapElement.addEventListener(eventName, cancelCameraAnimation, { passive: true });
    });
  }

  popupMarker = new window.map4d.Marker({
    position: { lat: defaultCity.center[0], lng: defaultCity.center[1] },
    iconView: '<div aria-hidden="true" style="width:1px;height:1px;opacity:0;pointer-events:none"></div>',
    anchor: { x: 0.5, y: 0.5 },
    zIndex: 2000
  });

  // Lắng nghe sự kiện click và hover trên các Polyline và Marker của Map4D
  map.addListener('click', (args) => {
    if (args?.polyline?.onClick) {
      args.polyline.onClick(args);
    }
  }, { polyline: true });

  map.addListener('click', (args) => {
    if (args?.marker?.onClick) {
      args.marker.onClick(args);
    }
  }, { marker: true });

  map.addListener('mouseOver', (args) => {
    if (args?.polyline?.onMouseOver) {
      args.polyline.onMouseOver(args);
    }
  }, { polyline: true });

  map.addListener('mouseOut', (args) => {
    if (args?.polyline?.onMouseOut) {
      args.polyline.onMouseOut(args);
    }
  }, { polyline: true });

  map.addListener('click', () => {
    if (focusedId !== null && Date.now() - lastOverlayClickAt > 250) {
      clearFocusedIncident({ resetCamera: false });
    }
  });

  map.addListener('idle', () => {
    if (focusedId !== null && activeCameraAnimId === null) {
      const cam = getCurrentCameraState();
      if (cam && cam.zoom <= 11.5) {
        clearFocusedIncident({ resetCamera: false });
      }
    }
  });

  if (allIncidents.length > 0 || allMapIncidents.length > 0) {
    renderIncidents(allIncidents, allMapIncidents);
  }
}

function cancelCameraAnimation() {
  if (activeCameraAnimId !== null) {
    window.cancelAnimationFrame(activeCameraAnimId);
    activeCameraAnimId = null;
  }
}

function extractLatLng(target) {
  if (!target) return null;
  const lat = typeof target.lat === 'function' ? target.lat() : Number(target.lat);
  const lng = typeof target.lng === 'function' ? target.lng() : Number(target.lng);
  if (!Number.isFinite(lat) || !Number.isFinite(lng)) return null;
  return { lat, lng };
}

function getCurrentCameraState() {
  if (!map) return null;
  try {
    if (typeof map.getCamera === 'function') {
      const camera = map.getCamera();
      const target = camera && typeof camera.getTarget === 'function'
        ? extractLatLng(camera.getTarget())
        : null;
      const zoom = camera && typeof camera.getZoom === 'function'
        ? Number(camera.getZoom())
        : NaN;
      if (target && Number.isFinite(zoom)) {
        return { lat: target.lat, lng: target.lng, zoom };
      }
    }
    const center = typeof map.getCenter === 'function' ? extractLatLng(map.getCenter()) : null;
    const zoom = typeof map.getZoom === 'function' ? Number(map.getZoom()) : NaN;
    if (center && Number.isFinite(zoom)) {
      return { lat: center.lat, lng: center.lng, zoom };
    }
  } catch (error) {
    console.warn('Không đọc được trạng thái camera Map4D hiện tại.', error);
  }
  const fallbackCity = cities[currentCity];
  return fallbackCity
    ? { lat: fallbackCity.center[0], lng: fallbackCity.center[1], zoom: fallbackCity.zoom }
    : null;
}

function applyCameraImmediate(latLng, zoom) {
  if (!map) return;
  if (typeof map.getCamera === 'function' && typeof map.moveCamera === 'function') {
    const camera = map.getCamera();
    if (camera && typeof camera.setTarget === 'function' && typeof camera.setZoom === 'function') {
      camera.setTarget(latLng);
      camera.setZoom(zoom);
      map.moveCamera(camera);
      return;
    }
  }
  if (typeof map.setCenter === 'function') map.setCenter(latLng);
  if (typeof map.setZoom === 'function') map.setZoom(zoom);
}

function easeInOutQuart(t) {
  return t < 0.5 ? 8 * t * t * t * t : 1 - Math.pow(-2 * t + 2, 4) / 2;
}

function moveMapCamera(latLng, zoom, animate = true, options = {}) {
  if (!map) return;
  const { duration = null, onComplete = null, flyArc = false } = options;
  cancelCameraAnimation();

  const targetLat = Number(latLng.lat);
  const targetLng = Number(latLng.lng);
  const targetZoom = Number(zoom);
  const prefersReducedMotion = window.matchMedia('(prefers-reduced-motion: reduce)').matches;

  if (!animate || prefersReducedMotion) {
    applyCameraImmediate({ lat: targetLat, lng: targetLng }, targetZoom);
    if (typeof onComplete === 'function') onComplete();
    return;
  }

  const start = getCurrentCameraState();
  if (!start) {
    applyCameraImmediate({ lat: targetLat, lng: targetLng }, targetZoom);
    if (typeof onComplete === 'function') onComplete();
    return;
  }

  const dLat = targetLat - start.lat;
  const dLng = targetLng - start.lng;
  const dZoom = targetZoom - start.zoom;
  if (Math.abs(dLat) < 1e-6 && Math.abs(dLng) < 1e-6 && Math.abs(dZoom) < 0.01) {
    applyCameraImmediate({ lat: targetLat, lng: targetLng }, targetZoom);
    if (typeof onComplete === 'function') onComplete();
    return;
  }

  const dist = Math.hypot(dLat, dLng);
  const effectiveDuration = typeof duration === 'number'
    ? duration
    : (flyArc
      ? Math.round(Math.min(1050, Math.max(750, 720 + Math.sqrt(dist) * 140)))
      : 580);

  let arc = 0;
  if (flyArc && dist > 0.05) {
    const midBaseZoom = (start.zoom + targetZoom) / 2;
    const desiredCruiseZoom = Math.max(
      6.8,
      Math.min(midBaseZoom - 0.8, 10.5 - Math.log2(Math.max(dist, 0.15) * 4))
    );
    arc = Math.max(0, midBaseZoom - desiredCruiseZoom);
  } else if (start.zoom >= 13 && targetZoom >= 13 && dist > 0.006) {
    arc = Math.min(1.5, dist * 32);
  }

  const startTime = performance.now();
  const step = (now) => {
    const elapsed = now - startTime;
    const rawProgress = Math.min(1, elapsed / effectiveDuration);
    const eased = easeInOutQuart(rawProgress);

    const lat = start.lat + dLat * eased;
    const lng = start.lng + dLng * eased;
    const sinProgress = Math.sin(Math.PI * rawProgress);
    const dip = arc > 0 ? arc * sinProgress * sinProgress : 0;
    const currentZoom = start.zoom + dZoom * eased - dip;

    applyCameraImmediate({ lat, lng }, currentZoom);

    if (rawProgress < 1) {
      activeCameraAnimId = window.requestAnimationFrame(step);
    } else {
      activeCameraAnimId = null;
      applyCameraImmediate({ lat: targetLat, lng: targetLng }, targetZoom);
      if (typeof onComplete === 'function') onComplete();
    }
  };

  activeCameraAnimId = window.requestAnimationFrame(step);
}

function getRouteBounds(route) {
  let minLat = Infinity;
  let maxLat = -Infinity;
  let minLng = Infinity;
  let maxLng = -Infinity;

  route.forEach(([lat, lng]) => {
    if (lat < minLat) minLat = lat;
    if (lat > maxLat) maxLat = lat;
    if (lng < minLng) minLng = lng;
    if (lng > maxLng) maxLng = lng;
  });

  return {
    minLat,
    maxLat,
    minLng,
    maxLng,
    center: { lat: (minLat + maxLat) / 2, lng: (minLng + maxLng) / 2 }
  };
}

function getBoundsZoom(bounds, paddingPx = 64) {
  const mapEl = document.getElementById('map');
  const width = Math.max(200, (mapEl?.clientWidth || 800) - paddingPx * 2);
  const height = Math.max(200, (mapEl?.clientHeight || 520) - paddingPx * 2);

  const latRad = (lat) => {
    const sin = Math.sin((lat * Math.PI) / 180);
    const radX2 = Math.log((1 + sin) / (1 - sin)) / 2;
    return Math.max(Math.min(radX2, Math.PI), -Math.PI) / 2;
  };

  const latFraction = (latRad(bounds.maxLat) - latRad(bounds.minLat)) / Math.PI;
  const lngDiff = bounds.maxLng - bounds.minLng;
  const lngFraction = (lngDiff < 0 ? lngDiff + 360 : lngDiff) / 360;

  const zoomFor = (mapPx, worldPx, fraction) => {
    if (fraction <= 0) return 16;
    return Math.floor(Math.log(mapPx / worldPx / fraction) / Math.LN2);
  };

  const latZoom = zoomFor(height, 256, latFraction);
  const lngZoom = zoomFor(width, 256, lngFraction);
  return Math.min(latZoom, lngZoom, 18);
}

function setupEventListeners() {
  document.getElementById('citySelect')?.addEventListener('change', (event) => {
    currentCity = event.target.value;
    focusedId = null;
    pendingFocusPopupKey = null;
    closeIncidentPopups();
    const city = cities[currentCity];
    updateMapCityName();
    clearMapOverlays();
    document.getElementById('btnShowAll').hidden = true;
    if (city) {
      moveMapCamera({ lat: city.center[0], lng: city.center[1] }, city.zoom, true, { flyArc: true });
    }
    loadDashboardData(currentCity, { showListSkeleton: true });
    loadWeatherChipForCity(currentCity);
    resetRefreshTimer();
  });

  document.getElementById('analyticsCitySelect')?.addEventListener('change', (event) => {
    analyticsCityId = event.target.value;
    loadTrendsData(analyticsCityId);
    resetRefreshTimer();
  });

  ['btnRange24h', 'btnRange7d'].forEach((btnId) => {
    document.getElementById(btnId)?.addEventListener('click', (event) => {
      const hoursVal = Number(event.currentTarget.dataset.hours) || 24;
      if (hoursVal === analyticsHours) return;
      analyticsHours = hoursVal;
      ['btnRange24h', 'btnRange7d'].forEach((id) => {
        const el = document.getElementById(id);
        if (el) el.setAttribute('aria-pressed', String(Number(el.dataset.hours) === analyticsHours));
      });
      loadTrendsData(analyticsCityId);
      resetRefreshTimer();
    });
  });

  document.getElementById('forecastCitySelect')?.addEventListener('change', (event) => {
    forecastCityId = event.target.value;
    loadForecastTabData(forecastCityId);
    resetRefreshTimer();
  });

  document.getElementById('btnShowAll').addEventListener('click', () => clearFocusedIncident({ resetCamera: true }));
  document.getElementById('btnAnalyticsAll')?.addEventListener('click', () => loadTrendsData('ALL'));
  document.getElementById('searchInput').addEventListener('input', renderIncidentList);
  document.getElementById('tabLiveMap')?.addEventListener('click', () => switchDashboardView('map'));
  document.getElementById('tabAnalytics')?.addEventListener('click', () => switchDashboardView('analytics'));
  document.getElementById('tabForecast')?.addEventListener('click', () => switchDashboardView('forecast'));

  document.addEventListener('keydown', (event) => {
    if (event.key !== 'Escape') return;
    if (focusedId !== null) {
      clearFocusedIncident({ resetCamera: false });
    } else if (popupOpen) {
      closeIncidentPopups();
    }
  });

  const chipBindings = {
    chipAll: 'all',
    chipJam: 'jam',
    chipClosed: 'closed',
    chipWorks: 'works',
    chipAccident: 'accident'
  };
  Object.entries(chipBindings).forEach(([elementId, key]) => {
    document.getElementById(elementId).addEventListener('click', () => {
      activeCategory = key;
      focusedId = null;
      pendingFocusPopupKey = null;
      closeIncidentPopups();
      Object.entries(chipBindings).forEach(([buttonId, category]) => {
        document.getElementById(buttonId).setAttribute('aria-pressed', String(category === activeCategory));
      });
      applyFocus();
      renderIncidentList();
    });
  });

  document.addEventListener('visibilitychange', () => {
    if (document.hidden) return;
    const elapsedSeconds = (Date.now() - lastDashboardRefreshAt) / 1000;
    if (elapsedSeconds >= REFRESH_INTERVAL_SECONDS) {
      if (activeView === 'analytics') {
        loadTrendsData(analyticsCityId);
      } else if (activeView === 'forecast') {
        loadForecastTabData(forecastCityId);
      } else {
        loadDashboardData(currentCity);
      }
      resetRefreshTimer();
    }
  });
}

function startAutoRefreshTimer() {
  window.setInterval(() => {
    if (document.hidden) return;
    refreshCountdown -= 1;
    if (refreshCountdown <= 0) {
      if (activeView === 'analytics') {
        loadTrendsData(analyticsCityId);
      } else if (activeView === 'forecast') {
        loadForecastTabData(forecastCityId);
      } else {
        loadDashboardData(currentCity);
      }
      resetRefreshTimer();
    }
  }, 1000);
}

function resetRefreshTimer() {
  refreshCountdown = REFRESH_INTERVAL_SECONDS;
  lastDashboardRefreshAt = Date.now();
}

function setLoadingState(isLoading, { showListSkeleton = false } = {}) {
  document.querySelectorAll('.kpi-card').forEach((card) => {
    card.dataset.loading = isLoading ? 'true' : 'false';
  });

  if (!isLoading || !showListSkeleton) return;

  const list = document.getElementById('incidentList');
  const emptyState = document.getElementById('incidentEmpty');
  const summary = document.getElementById('incidentListSummary');
  if (!list) return;

  if (emptyState) emptyState.hidden = true;
  if (summary) summary.textContent = 'Đang tải danh sách điểm tắc…';

  const fragment = document.createDocumentFragment();
  for (let i = 0; i < 5; i += 1) {
    const row = document.createElement('li');
    row.className = 'incident-row incident-skeleton';
    row.setAttribute('aria-hidden', 'true');
    row.innerHTML = '<div class="skeleton-lines"><span class="skeleton-line skeleton-title"></span><span class="skeleton-line skeleton-meta"></span></div><span class="skeleton-line skeleton-pill"></span>';
    fragment.appendChild(row);
  }
  list.replaceChildren(fragment);
}

async function loadDashboardData(cityId, { showListSkeleton = false } = {}) {
  const requestId = ++requestSequence;
  setLoadingState(true, { showListSkeleton });

  try {
    const city = encodeURIComponent(cityId);
    const result = await fetchJson(`/api/dashboard?city_id=${city}`);

    if (requestId !== requestSequence) return;
    if (result.status !== 'success' || !result.data) {
      throw new Error('API returned an unsuccessful response');
    }

    const { kpi = {}, incidents = [], map_incidents = null, distribution = [] } = result.data;
    lastDashboardRefreshAt = Date.now();
    updateKPIs(kpi);
    renderIncidents(incidents, map_incidents);
    updateChart(distribution);
    setDataMessage('');
    loadWeatherChipForCity(cityId);
  } catch (error) {
    if (requestId !== requestSequence) return;
    console.error('Không thể tải dữ liệu dashboard:', error);
    if (showListSkeleton) {
      renderIncidentList();
    }
    setDataMessage('Không thể tải dữ liệu từ API. Hệ thống sẽ tự động thử lại.', 'error');
  } finally {
    if (requestId === requestSequence) {
      setLoadingState(false);
    }
  }
}

function setDataMessage(message, state = 'ready') {
  const element = document.getElementById('dataMessage');
  element.textContent = message;
  element.dataset.state = state;
}

function easeOutCubic(t) {
  return 1 - Math.pow(1 - t, 3);
}

function animateKpiNumber(elementId, targetValue, decimals = 0, duration = 420) {
  const element = document.getElementById(elementId);
  if (!element) return;

  if (kpiAnimFrames[elementId] !== undefined) {
    window.cancelAnimationFrame(kpiAnimFrames[elementId]);
    delete kpiAnimFrames[elementId];
  }

  const numericTarget = Number.isFinite(Number(targetValue)) ? Number(targetValue) : 0;
  const previous = kpiNumericState[elementId];
  const prefersReducedMotion = window.matchMedia('(prefers-reduced-motion: reduce)').matches;

  if (prefersReducedMotion || previous === numericTarget) {
    element.textContent = formatNumber(numericTarget, decimals);
    kpiNumericState[elementId] = numericTarget;
    return;
  }

  const startValue = typeof previous === 'number' && Number.isFinite(previous) ? previous : 0;
  const delta = numericTarget - startValue;
  if (Math.abs(delta) < 1e-6) {
    element.textContent = formatNumber(numericTarget, decimals);
    kpiNumericState[elementId] = numericTarget;
    return;
  }

  const startTime = performance.now();
  const step = (now) => {
    const progress = Math.min(1, (now - startTime) / duration);
    const currentValue = startValue + delta * easeOutCubic(progress);
    element.textContent = formatNumber(currentValue, decimals);

    if (progress < 1) {
      kpiAnimFrames[elementId] = window.requestAnimationFrame(step);
    } else {
      delete kpiAnimFrames[elementId];
      element.textContent = formatNumber(numericTarget, decimals);
      kpiNumericState[elementId] = numericTarget;
    }
  };

  kpiAnimFrames[elementId] = window.requestAnimationFrame(step);
}

function updateKPIs(kpi) {
  animateKpiNumber('kpiIncidents', kpi.total_incidents ?? 0, 0, 420);
  animateKpiNumber('kpiLength', kpi.total_congestion_length_km ?? 0, 1, 420);
  animateKpiNumber('kpiDelay', kpi.avg_delay_minutes ?? 0, 1, 420);
  const rawHotspot = kpi.top_congested_corridor || '';
  const cleanHotspot = rawHotspot
    ? rawHotspot.split('->').map((part) => cleanRoadName(part)).filter(Boolean).join(' → ')
    : '';
  document.getElementById('kpiHotspot').textContent = cleanHotspot || 'Chưa có điểm tắc nổi bật';
}

function updateMapCityName() {
  const city = cities[currentCity];
  document.getElementById('mapCityName').textContent = city ? `· ${city.name}` : '';
  const hotspotEl = document.querySelector('.map-hotspot');
  if (hotspotEl) {
    hotspotEl.hidden = currentCity === 'ALL';
  }
}

function getCoordinates(item) {
  const latitude = Number(item.latitude);
  const longitude = Number(item.longitude);
  const point = Number.isFinite(latitude) && Number.isFinite(longitude) &&
    latitude >= -90 && latitude <= 90 && longitude >= -180 && longitude <= 180
    ? [latitude, longitude]
    : null;
  let route = [];

  if (item.geometry_coordinates) {
    try {
      const coordinates = typeof item.geometry_coordinates === 'string'
        ? JSON.parse(item.geometry_coordinates)
        : item.geometry_coordinates;
      if (Array.isArray(coordinates)) {
        route = coordinates
          .filter((coordinate) => Array.isArray(coordinate) && coordinate.length >= 2)
          .map(([longitudeValue, latitudeValue]) => [Number(latitudeValue), Number(longitudeValue)])
          .filter(([lat, lon]) => Number.isFinite(lat) && Number.isFinite(lon) &&
            lat >= -90 && lat <= 90 && lon >= -180 && lon <= 180);
      }
    } catch (error) {
      console.warn('Bỏ qua geometry không hợp lệ của sự cố.', error);
    }
  }

  return { point, route };
}

function buildPopup(item) {
  const color = safeColor(item.color_hex);
  const typeLabel = localizeIncidentType(item.type_label) || severityBadge(item) || 'Sự cố giao thông';
  const roadFrom = escapeHtml(cleanRoadName(item.road_from) || 'Không rõ');
  const roadTo = escapeHtml(cleanRoadName(item.road_to) || 'Không rõ');
  const description = localizeDescription(item.description);
  const length = formatNumber(item.length_km ?? 0, 2);
  const delay = formatNumber(item.delay_minutes ?? 0, 0);
  return `
    <div class="popup-card">
      <article>
        <div class="popup-header">
          <h4 class="popup-title" style="color:${color}">${escapeHtml(typeLabel)}</h4>
          <button type="button" class="popup-close" data-popup-close aria-label="Đóng ghi chú">×</button>
        </div>
        <p class="popup-route"><strong>Tuyến đường:</strong> ${roadFrom} → ${roadTo}</p>
        <div class="popup-metrics">
          <div><span class="popup-metric-label">Chiều dài</span><span class="popup-metric-value">${length} km</span></div>
          <div><span class="popup-metric-label">Thời gian trễ</span><span class="popup-metric-value">+${delay} phút</span></div>
        </div>
        ${description ? `<p class="popup-description">${escapeHtml(description)}</p>` : ''}
      </article>
    </div>
  `;
}

function clearFocusPulse() {
  if (focusPulseMarker) {
    focusPulseMarker.setMap?.(null);
    focusPulseMarker = null;
  }
}

function getFeatureAnchorPoint(feature) {
  const route = feature?.route;
  if (Array.isArray(route) && route.length >= 2) {
    const segmentLengths = [];
    let totalLength = 0;
    for (let i = 0; i < route.length - 1; i += 1) {
      const [lat1, lng1] = route[i];
      const [lat2, lng2] = route[i + 1];
      const segLen = Math.hypot(lat2 - lat1, lng2 - lng1);
      segmentLengths.push(segLen);
      totalLength += segLen;
    }
    if (totalLength === 0) {
      const mid = route[Math.floor(route.length / 2)];
      return { lat: mid[0], lng: mid[1] };
    }
    const targetDist = totalLength / 2;
    let walked = 0;
    for (let i = 0; i < segmentLengths.length; i += 1) {
      const segLen = segmentLengths[i];
      if (walked + segLen >= targetDist) {
        const ratio = segLen > 0 ? (targetDist - walked) / segLen : 0;
        const [lat1, lng1] = route[i];
        const [lat2, lng2] = route[i + 1];
        return {
          lat: lat1 + (lat2 - lat1) * ratio,
          lng: lng1 + (lng2 - lng1) * ratio
        };
      }
      walked += segLen;
    }
    const last = route[route.length - 1];
    return { lat: last[0], lng: last[1] };
  }
  return { lat: feature.point[0], lng: feature.point[1] };
}

function showFocusPulse(feature) {
  clearFocusPulse();
  if (!map || !window.map4d || !feature) return;
  const center = getFeatureAnchorPoint(feature);
  const color = safeColor(feature.item?.color_hex);

  focusPulseMarker = new window.map4d.Marker({
    position: center,
    iconView: `<div class="map-focus-pulse" style="--pulse-color:${color}" aria-hidden="true"></div>`,
    anchor: { x: 0.5, y: 0.5 },
    zIndex: 15
  });
  focusPulseMarker.setMap(map);
}

function clearMapOverlays() {
  clearFocusPulse();
  activeMapOverlays.forEach((overlay) => {
    if (overlay && typeof overlay.setMap === 'function') {
      overlay.setMap(null);
    }
  });
  activeMapOverlays = [];
}

function getFeatureKey(item) {
  return `${item?.city_id || ''}_${item?.incident_id ?? ''}`;
}

function setFeatureHoverHighlight(featureKey, isHovered) {
  if (featureKey === null || featureKey === undefined) return;
  if (isHovered && hoveredIncidentId !== null && hoveredIncidentId !== featureKey) {
    setFeatureHoverHighlight(hoveredIncidentId, false);
  }
  if (isHovered) {
    hoveredIncidentId = featureKey;
  } else if (hoveredIncidentId === featureKey) {
    hoveredIncidentId = null;
  }

  const feature = mapFeatures.find(({ item }) => getFeatureKey(item) === featureKey)
    || listFeatures.find(({ item }) => getFeatureKey(item) === featureKey);
  if (feature?.roadLine) {
    feature.roadLine.setStrokeWidth?.(isHovered ? 8.5 : 5);
    feature.roadLine.setStrokeOpacity?.(isHovered ? 1 : 0.96);
  }

  const targetId = String(featureKey);
  document.querySelectorAll('#map [data-incident-id]').forEach((el) => {
    if (el.dataset.incidentId === targetId) {
      el.classList.toggle('is-hovered', isHovered);
    }
  });
}

function buildFeatureEntry(item) {
  const { point, route } = getCoordinates(item);
  if (!point) return null;

  const color = safeColor(item.color_hex);
  const layers = [];
  let roadLine = null;
  const bounds = route.length > 1 ? getRouteBounds(route) : null;

  if (!map || !window.map4d) {
    return { item, point, route, bounds, layers, roadLine };
  }

  if (route.length > 1) {
    const path = route.map(([lat, lng]) => ({ lat, lng }));

    const roadCasing = new window.map4d.Polyline({
      path,
      strokeColor: '#0f172a',
      strokeWidth: 8,
      strokeOpacity: 0.42,
      clickable: false,
      zIndex: 10
    });
    layers.push(roadCasing);

    roadLine = new window.map4d.Polyline({
      path,
      strokeColor: color,
      strokeWidth: 5,
      strokeOpacity: 0.96,
      clickable: true,
      zIndex: 20
    });
    roadLine.onClick = () => {
      lastOverlayClickAt = Date.now();
      selectIncident(getFeatureKey(item), { toggle: false });
    };
    roadLine.onMouseOver = () => {
      roadLine.setStrokeWidth?.(7);
      roadLine.setStrokeOpacity?.(1);
    };
    roadLine.onMouseOut = () => {
      const listHovered = hoveredIncidentId === getFeatureKey(item);
      roadLine.setStrokeWidth?.(listHovered ? 8.5 : 5);
      roadLine.setStrokeOpacity?.(listHovered ? 1 : 0.96);
    };
    layers.push(roadLine);

    const incidentType = Number(item.incident_type);
    if ([7, 8, 9].includes(incidentType)) {
      const midPoint = route[Math.floor(route.length / 2)];
      const closureMarker = createSymbolMarker(
        midPoint,
        'closure',
        'M12 3 2.8 19a1.4 1.4 0 0 0 1.2 2h16a1.4 1.4 0 0 0 1.2-2L12 3zm0 5v5m0 3h.01',
        item
      );
      layers.push(closureMarker);
    } else if (incidentType === 1) {
      const accidentMarker = createSymbolMarker(
        route[0],
        'accident',
        'M12 8v4m0 4h.01M10.3 3.8 2.5 18a2 2 0 0 0 1.8 3h15.4a2 2 0 0 0 1.8-3l-7.8-14.2a2 2 0 0 0-3.4 0z',
        item
      );
      layers.push(accidentMarker);
    }
  } else {
    const pointMarker = createPointDotMarker(point, color, item);
    layers.push(pointMarker);
  }

  return { item, point, route, bounds, layers, roadLine };
}

function renderIncidents(incidents, mapIncidents = null) {
  const popupWasOpen = popupOpen;
  hoveredIncidentId = null;
  closeIncidentPopups();
  allIncidents = Array.isArray(incidents) ? incidents : [];
  allMapIncidents = Array.isArray(mapIncidents) ? mapIncidents : allIncidents;
  clearMapOverlays();
  listFeatures = [];
  mapFeatures = [];

  const featureByKey = new Map();
  allIncidents.forEach((item) => {
    const feature = buildFeatureEntry(item);
    if (!feature) return;
    listFeatures.push(feature);
    mapFeatures.push(feature);
    featureByKey.set(getFeatureKey(item), feature);
  });

  allMapIncidents.forEach((item) => {
    const key = getFeatureKey(item);
    if (featureByKey.has(key)) return;
    const feature = buildFeatureEntry(item);
    if (!feature) return;
    mapFeatures.push(feature);
    featureByKey.set(key, feature);
  });

  if (focusedId !== null && !mapFeatures.some(({ item }) => getFeatureKey(item) === focusedId)) {
    focusedId = null;
  }

  applyFocus();
  if (focusedId !== null && (popupWasOpen || pendingFocusPopupKey === focusedId) && activeCameraAnimId === null) {
    const focused = mapFeatures.find(({ item }) => getFeatureKey(item) === focusedId)
      || listFeatures.find(({ item }) => getFeatureKey(item) === focusedId);
    if (focused) {
      openIncidentPopup(focused);
      pendingFocusPopupKey = null;
    }
  }
  renderIncidentList();
}

function createSymbolMarker(latLngArr, kind, svgPath, item) {
  const marker = new window.map4d.Marker({
    position: { lat: latLngArr[0], lng: latLngArr[1] },
    iconView: createMarkerIconView(
      `map-symbol ${kind}`,
      `<svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round" stroke-linejoin="round"><path d="${svgPath}"></path></svg>`,
      item
    ),
    anchor: { x: 0.5, y: 0.5 },
    zIndex: 30
  });
  marker.onClick = () => {
    lastOverlayClickAt = Date.now();
    selectIncident(getFeatureKey(item), { toggle: false });
  };
  return marker;
}

function createPointDotMarker(latLngArr, color, item) {
  const marker = new window.map4d.Marker({
    position: { lat: latLngArr[0], lng: latLngArr[1] },
    iconView: createMarkerIconView(
      'map-point-dot',
      '',
      item,
      `background-color:${safeColor(color)}`
    ),
    anchor: { x: 0.5, y: 0.5 },
    zIndex: 25
  });
  marker.onClick = () => {
    lastOverlayClickAt = Date.now();
    selectIncident(getFeatureKey(item), { toggle: false });
  };
  return marker;
}

function createMarkerIconView(className, content, item, style = '') {
  const typeText = localizeIncidentType(item.type_label) || 'Sự cố giao thông';
  const roadFrom = cleanRoadName(item.road_from) || 'đường chưa xác định';
  const roadTo = cleanRoadName(item.road_to);
  const accessibleName = `${typeText}: ${roadFrom}${roadTo ? ` đến ${roadTo}` : ''}. Chọn để xem chi tiết.`;
  return `<div class="${className}" data-incident-id="${escapeHtml(getFeatureKey(item))}" role="button" tabindex="0" aria-label="${escapeHtml(accessibleName)}"${style ? ` style="${escapeHtml(style)}"` : ''}>${content}</div>`;
}

function selectIncident(featureKey, { toggle = false, keyboard = false } = {}) {
  const selected = listFeatures.find(({ item }) => getFeatureKey(item) === featureKey)
    || mapFeatures.find(({ item }) => getFeatureKey(item) === featureKey);
  if (!selected) return;

  if (toggle && focusedId === featureKey) {
    clearFocusedIncident();
    return;
  }

  const clickedCityId = String(selected.item?.city_id || '').trim().toUpperCase();
  const switchingCity = Boolean(clickedCityId && clickedCityId !== currentCity && cities[clickedCityId]);
  if (switchingCity) {
    currentCity = clickedCityId;
    const citySelect = document.getElementById('citySelect');
    if (citySelect) citySelect.value = clickedCityId;
    updateMapCityName();
    resetRefreshTimer();
  }

  focusedId = featureKey;
  pendingFocusPopupKey = featureKey;
  closeIncidentPopups();
  applyFocus();
  renderIncidentList();
  if (switchingCity) {
    loadDashboardData(clickedCityId, { showListSkeleton: true });
    loadWeatherChipForCity(clickedCityId);
    showCitySwitchToast(cities[clickedCityId]?.name || clickedCityId);
  }

  const center = getFeatureAnchorPoint(selected);
  const fitZoom = selected.bounds ? getBoundsZoom(selected.bounds, 64) : 15.5;
  const currentZoom = getCurrentCameraState()?.zoom ?? 12;
  const baseZoom = Math.min(16.2, Math.max(15, fitZoom));
  const targetZoom = currentZoom > baseZoom ? Math.min(16.5, currentZoom) : baseZoom;

  moveMapCamera(center, targetZoom, true, {
    duration: 680,
    onComplete: () => {
      if (focusedId === featureKey) {
        const latestFeature = mapFeatures.find(({ item }) => getFeatureKey(item) === featureKey)
          || listFeatures.find(({ item }) => getFeatureKey(item) === featureKey)
          || selected;
        openIncidentPopup(latestFeature);
        pendingFocusPopupKey = null;
      }
    }
  });
  if (keyboard) {
    window.requestAnimationFrame(() => {
      document.querySelector('.incident-button[aria-pressed="true"]')?.focus({ preventScroll: true });
    });
  }
}

function clearFocusedIncident({ resetCamera = true } = {}) {
  focusedId = null;
  pendingFocusPopupKey = null;
  closeIncidentPopups();
  applyFocus();
  renderIncidentList();
  if (resetCamera) {
    const city = cities[currentCity];
    if (city) {
      moveMapCamera({ lat: city.center[0], lng: city.center[1] }, city.zoom, true, { duration: 580 });
    }
  }
}

function closeIncidentPopups() {
  if (popupMarker) {
    popupMarker.hideInfoWindow?.();
    popupMarker.setMap(null);
  }
  popupOpen = false;
}

function openIncidentPopup(feature) {
  if (!popupMarker || !map) return;
  const popupPoint = getFeatureAnchorPoint(feature);

  popupMarker.setPosition(popupPoint);
  popupMarker.setInfoWindow(buildPopup(feature.item));
  popupMarker.setMap(map);
  popupMarker.showInfoWindow?.();
  popupOpen = true;
}

function applyFocus() {
  clearMapOverlays();
  let focusedFeature = null;
  const sourceFeatures = mapFeatures.length > 0 ? mapFeatures : listFeatures;
  sourceFeatures.forEach((feature) => {
    const { item, layers } = feature;
    if (!filterAllows(item)) return;
    if (focusedId === null || getFeatureKey(item) === focusedId) {
      if (focusedId !== null && getFeatureKey(item) === focusedId) {
        focusedFeature = feature;
      }
      layers.forEach((layer) => {
        layer.setMap(map);
        activeMapOverlays.push(layer);
      });
    }
  });

  if (focusedFeature) {
    showFocusPulse(focusedFeature);
  } else {
    clearFocusPulse();
  }

  const showAllButton = document.getElementById('btnShowAll');
  showAllButton.hidden = focusedId === null;
}

function filterAllows(item) {
  return activeCategory === 'all' || getIncidentGroup(item) === activeCategory;
}

function renderIncidentList() {
  const query = document.getElementById('searchInput').value.trim().toLocaleLowerCase('vi');
  const list = document.getElementById('incidentList');
  const emptyState = document.getElementById('incidentEmpty');
  const summary = document.getElementById('incidentListSummary');
  const visible = listFeatures.filter(({ item }) => {
    if (!filterAllows(item)) return false;
    if (!query) return true;
    return `${cleanRoadName(item.road_from)} ${cleanRoadName(item.road_to)}`.toLocaleLowerCase('vi').includes(query);
  });
  const display = visible;

  list.replaceChildren();
  display.forEach(({ item }, index) => {
    const roadName = cleanRoadName(item.road_from) || 'Điểm tắc chưa xác định';
    const localizedType = localizeIncidentType(item.type_label) || severityBadge(item);
    const conciseType = conciseIncidentType(item);

    const row = document.createElement('li');
    row.className = 'incident-row';

    const featureKey = getFeatureKey(item);
    const button = document.createElement('button');
    button.className = 'incident-button';
    button.type = 'button';
    button.setAttribute('aria-pressed', String(focusedId === featureKey));
    button.setAttribute('aria-label', `Điểm ${index + 1}: ${roadName}, ${localizedType}, trễ ${formatNumber(item.delay_minutes || 0, 0)} phút. Xem trên bản đồ.`);

    const main = document.createElement('span');
    main.className = 'incident-main';
    const rank = document.createElement('span');
    rank.className = 'incident-rank';
    rank.setAttribute('aria-hidden', 'true');
    rank.textContent = String(index + 1);

    const copy = document.createElement('span');
    copy.className = 'incident-copy';
    const road = document.createElement('span');
    road.className = 'incident-road';
    road.textContent = roadName;
    const meta = document.createElement('span');
    meta.className = 'incident-meta';
    meta.textContent = currentCity === 'ALL' && item.city_name
      ? `${item.city_name} · ${conciseType} · ${formatNumber(item.length_km || 0, 1)} km`
      : `${conciseType} · ${formatNumber(item.length_km || 0, 1)} km`;
    copy.append(road, meta);
    main.append(rank, copy);

    const delay = document.createElement('span');
    delay.className = 'incident-delay';
    delay.textContent = `+${formatNumber(item.delay_minutes || 0, 0)} phút`;
    button.append(main, delay);
    button.addEventListener('click', () => selectIncident(featureKey, { toggle: true }));
    button.addEventListener('mouseenter', () => setFeatureHoverHighlight(featureKey, true));
    button.addEventListener('mouseleave', () => setFeatureHoverHighlight(featureKey, false));
    button.addEventListener('focus', () => setFeatureHoverHighlight(featureKey, true));
    button.addEventListener('blur', () => setFeatureHoverHighlight(featureKey, false));
    row.appendChild(button);
    list.appendChild(row);
  });

  const categoryLabel = {
    all: 'mọi loại sự cố',
    jam: 'ùn tắc',
    closed: 'đóng đường',
    works: 'thi công',
    accident: 'tai nạn'
  }[activeCategory];
  summary.textContent = `${formatNumber(display.length, 0)} điểm tắc · ${categoryLabel}`;
  emptyState.hidden = display.length > 0;
}

function updateChart(distribution) {
  const canvas = document.getElementById('incidentChart');
  const empty = document.getElementById('chartEmpty');
  const summary = document.getElementById('chartSummary');
  const chartCenter = document.getElementById('chartCenter');
  const chartCenterValue = document.getElementById('chartCenterValue');
  const values = Array.isArray(distribution)
    ? distribution.filter((entry) => Number(entry.incident_count) > 0)
    : [];

  canvas.hidden = values.length === 0;
  empty.hidden = values.length > 0;
  chartCenter.hidden = values.length === 0;

  if (values.length === 0) {
    if (chartInstance) {
      chartInstance.destroy();
      chartInstance = null;
    }
    if (kpiAnimFrames.chartCenterValue !== undefined) {
      window.cancelAnimationFrame(kpiAnimFrames.chartCenterValue);
      delete kpiAnimFrames.chartCenterValue;
    }
    kpiNumericState.chartCenterValue = 0;
    summary.textContent = 'Chưa ghi nhận sự cố trong lần cập nhật gần nhất.';
    chartCenterValue.textContent = '0';
    canvas.setAttribute('aria-label', 'Chưa có dữ liệu phân loại sự cố');
    return;
  }

  const labels = values.map(({ type_label }) => localizeIncidentType(type_label) || 'Khác');
  const counts = values.map(({ incident_count }) => Number(incident_count));
  const colors = values.map(({ type_label }, index) => {
    const localized = localizeIncidentType(type_label);
    return chartColorByLabel[localized] || chartColorByLabel[type_label] || fallbackChartColors[index % fallbackChartColors.length];
  });
  const total = counts.reduce((sum, count) => sum + count, 0);
  summary.textContent = 'Tỷ trọng theo loại sự cố';
  animateKpiNumber('chartCenterValue', total, 0, 420);
  canvas.setAttribute('aria-label', `Biểu đồ phân loại ${formatNumber(total, 0)} sự cố: ${labels.map((label, index) => `${label} ${formatNumber(counts[index], 0)}`).join(', ')}`);

  const prefersReducedMotion = window.matchMedia('(prefers-reduced-motion: reduce)').matches;
  if (chartInstance) {
    chartInstance.data.labels = labels;
    chartInstance.data.datasets[0].data = counts;
    chartInstance.data.datasets[0].backgroundColor = colors;
    chartInstance.options.animation = prefersReducedMotion ? false : { duration: 450 };
    chartInstance.update(prefersReducedMotion ? 'none' : undefined);
    return;
  }

  chartInstance = new Chart(canvas.getContext('2d'), {
    type: 'doughnut',
    data: {
      labels,
      datasets: [{
        data: counts,
        backgroundColor: colors,
        borderColor: '#fff',
        borderWidth: 3,
        hoverOffset: 5
      }]
    },
    options: {
      responsive: true,
      maintainAspectRatio: false,
      cutout: '58%',
      animation: prefersReducedMotion ? false : { duration: 450 },
      plugins: {
        legend: { display: false },
        tooltip: {
          backgroundColor: '#fff',
          titleColor: '#172033',
          bodyColor: '#334155',
          borderColor: '#e2e8f0',
          borderWidth: 1,
          callbacks: {
            label(context) {
              const value = Number(context.raw) || 0;
              const datasetTotal = (context.dataset?.data || []).reduce((sum, item) => sum + (Number(item) || 0), 0);
              const ratio = datasetTotal ? (value / datasetTotal) * 100 : 0;
              return `${context.label}: ${formatNumber(value, 0)} (${formatNumber(ratio, 1)}%)`;
            }
          }
        }
      }
    }
  });
}

function switchDashboardView(view) {
  const nextView = view === 'analytics'
    ? 'analytics'
    : (view === 'forecast' ? 'forecast' : 'map');
  activeView = nextView;
  const isMap = nextView === 'map';
  const isAnalytics = nextView === 'analytics';
  const isForecast = nextView === 'forecast';

  document.getElementById('tabLiveMap')?.setAttribute('aria-selected', String(isMap));
  document.getElementById('tabAnalytics')?.setAttribute('aria-selected', String(isAnalytics));
  document.getElementById('tabForecast')?.setAttribute('aria-selected', String(isForecast));

  const kpiGrid = document.querySelector('.kpi-grid');
  const liveMapView = document.getElementById('liveMapView');
  const analyticsView = document.getElementById('analyticsView');
  const forecastView = document.getElementById('forecastView');
  if (kpiGrid) kpiGrid.hidden = !isMap;
  if (liveMapView) liveMapView.hidden = !isMap;
  if (analyticsView) analyticsView.hidden = !isAnalytics;
  if (forecastView) forecastView.hidden = !isForecast;

  if (isMap) {
    if ((Date.now() - lastDashboardRefreshAt) >= REFRESH_INTERVAL_SECONDS * 1000) {
      loadDashboardData(currentCity);
      resetRefreshTimer();
    }
  } else if (isAnalytics) {
    loadTrendsData(analyticsCityId);
  } else if (isForecast) {
    loadForecastTabData(forecastCityId);
  }
}

function showCitySwitchToast(cityName) {
  const toastEl = document.getElementById('citySwitchToast');
  if (!toastEl || !cityName) return;
  if (cityToastTimerId !== null) {
    window.clearTimeout(cityToastTimerId);
    cityToastTimerId = null;
  }
  toastEl.textContent = `Đã chuyển sang ${cityName}`;
  toastEl.hidden = false;
  cityToastTimerId = window.setTimeout(() => {
    toastEl.hidden = true;
    cityToastTimerId = null;
  }, 2400);
}

async function loadTrendsData(cityId) {
  analyticsCityId = cityId;
  const analyticsSelect = document.getElementById('analyticsCitySelect');
  if (analyticsSelect && analyticsSelect.value !== cityId) {
    analyticsSelect.value = cityId;
  }
  const reqId = ++trendsRequestSequence;
  const cityMeta = cities[cityId];
  const labelText = cityMeta ? `· ${cityMeta.name}` : `· ${cityId}`;

  ['trendCityName', 'severityCityName', 'topRoadsCityName', 'weatherCorrCityName'].forEach((id) => {
    const el = document.getElementById(id);
    if (el) el.textContent = labelText;
  });

  const trendHeading = document.getElementById('hourlyTrendHeading');
  if (trendHeading) {
    trendHeading.textContent = analyticsHours > 24
      ? 'Xu hướng ùn tắc 7 ngày qua'
      : 'Xu hướng ùn tắc 24 giờ qua';
  }

  const btnAll = document.getElementById('btnAnalyticsAll');
  if (btnAll) btnAll.hidden = cityId === 'ALL';

  try {
    const result = await fetchJson(`/api/trends?city_id=${encodeURIComponent(cityId)}&hours=${analyticsHours}`);
    if (reqId !== trendsRequestSequence) return;
    if (result.status !== 'success' || !result.data) {
      throw new Error('Trends API returned unsuccessful status');
    }
    renderLifecycleSummary(result.data.lifecycle || null);
    renderHourlyTrendChart(result.data.hourly || []);
    renderCityComparison(result.data.city_comparison || [], {
      activeCityId: analyticsCityId,
      onSelectCity: loadTrendsData
    });
    renderSeverityChart(result.data.severity_breakdown || []);
    renderTopRoadsChart(result.data.top_roads || [], { activeCityId: analyticsCityId });
    renderWeatherCorrelationChart(result.data.weather_correlation || null);
  } catch (error) {
    if (reqId !== trendsRequestSequence) return;
    console.error('Không thể tải dữ liệu xu hướng:', error);
    renderLifecycleSummary(null);
    renderHourlyTrendChart([]);
    renderCityComparison([], {
      activeCityId: analyticsCityId,
      onSelectCity: loadTrendsData
    });
    renderSeverityChart([]);
    renderTopRoadsChart([], { activeCityId: analyticsCityId });
    renderWeatherCorrelationChart(null);
  }
}

async function loadWeatherChipForCity(cityId) {
  const reqId = ++weatherRequestSequence;
  if (!cityId || cityId === 'ALL') {
    renderMapWeatherChip(null, cityId);
    return;
  }
  try {
    const result = await fetchJson(`/api/weather-forecast?city_id=${encodeURIComponent(cityId)}`);
    if (reqId !== weatherRequestSequence || cityId !== currentCity) return;
    renderMapWeatherChip(result?.data?.weather || null, cityId);
  } catch (_err) {
    if (reqId === weatherRequestSequence && cityId === currentCity) {
      renderMapWeatherChip(null, cityId);
    }
  }
}

async function loadForecastTabData(cityId) {
  forecastCityId = cityId;
  const forecastSelect = document.getElementById('forecastCitySelect');
  if (forecastSelect && forecastSelect.value !== cityId) {
    forecastSelect.value = cityId;
  }
  const reqId = ++forecastRequestSequence;

  try {
    const result = await fetchJson(`/api/weather-forecast?city_id=${encodeURIComponent(cityId)}`);
    if (reqId !== forecastRequestSequence) return;
    const data = result?.status === 'success' ? (result.data || {}) : {};
    if (cityId === currentCity) {
      renderMapWeatherChip(data.weather || null, cityId);
    }
    renderForecastView(data.weather || null, data.forecast || null, cityId, {
      backtest: data.backtest || null,
      corridorForecasts: data.corridor_forecasts || []
    });
  } catch (error) {
    if (reqId !== forecastRequestSequence) return;
    console.error('Không thể tải dự báo ML:', error);
    renderForecastView(null, null, cityId, { backtest: null, corridorForecasts: [] });
  }
}
