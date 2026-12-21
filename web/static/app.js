const REFRESH_INTERVAL_SECONDS = 60;

let map = null;
let activeMapOverlays = [];
let popupMarker = null;
let popupOpen = false;
let currentCity = 'HAN';
let analyticsCityId = 'HAN';
let forecastCityId = 'HAN';
let refreshCountdown = REFRESH_INTERVAL_SECONDS;
let chartInstance = null;
let hourlyTrendChart = null;
let cityComparisonChart = null;
let severityChart = null;
let topRoadsChart = null;
let mlForecastChart = null;
let mlImpactChart = null;
let activeView = 'map';
let trendsRequestSequence = 0;
let forecastRequestSequence = 0;
let allIncidents = [];
let allMapIncidents = [];
let listFeatures = [];
let mapFeatures = [];
let focusedId = null;
let lastOverlayClickAt = 0;
let requestSequence = 0;
let weatherRequestSequence = 0;
let activeCategory = 'all';
let activeCameraAnimId = null;
let focusPulseMarker = null;
let hoveredIncidentId = null;
let lastDashboardRefreshAt = Date.now();
const kpiNumericState = {};
const kpiAnimFrames = {};

let cities = {
  ALL: { name: 'Toàn quốc (Việt Nam)', center: [16.2, 106.8], zoom: 6, tier: 0, region: 'Toàn quốc' },
  HAN: { name: 'Hà Nội', center: [21.0285, 105.8542], zoom: 12, tier: 1, region: 'Miền Bắc' },
  SGN: { name: 'TP. Hồ Chí Minh', center: [10.7769, 106.7009], zoom: 12, tier: 1, region: 'Miền Nam' },
  DAD: { name: 'Đà Nẵng', center: [16.0544, 108.2022], zoom: 13, tier: 1, region: 'Miền Trung' }
};

const INCIDENT_TYPE_VI = {
  'traffic jam': 'Ùn tắc giao thông',
  'road closed': 'Đóng đường',
  'road works': 'Đang thi công',
  'lane closed': 'Đóng làn đường',
  accident: 'Tai nạn giao thông',
  'broken down vehicle': 'Xe gặp sự cố',
  flooding: 'Ngập lụt',
  rain: 'Mưa lớn',
  fog: 'Sương mù',
  wind: 'Gió mạnh',
  ice: 'Đường trơn trượt',
  'dangerous conditions': 'Điều kiện nguy hiểm',
  detour: 'Đường vòng',
  unknown: 'Sự cố khác'
};

const CONCISE_INCIDENT_TYPE_VI = {
  'traffic jam': 'Ùn tắc',
  'road closed': 'Đóng đường',
  'road works': 'Thi công',
  'lane closed': 'Đóng làn',
  accident: 'Tai nạn',
  'broken down vehicle': 'Xe sự cố',
  flooding: 'Ngập lụt',
  rain: 'Mưa lớn',
  fog: 'Sương mù',
  wind: 'Gió mạnh',
  ice: 'Trơn trượt',
  'dangerous conditions': 'Nguy hiểm',
  detour: 'Đường vòng',
  unknown: 'Khác'
};

const DESCRIPTION_TRANSLATIONS = [
  ['stationary traffic', 'Giao thông đứng yên'],
  ['queuing traffic', 'Xe xếp hàng dài'],
  ['slow traffic', 'Di chuyển chậm'],
  ['broken down vehicle', 'Xe gặp sự cố'],
  ['lane closed', 'Đóng làn đường'],
  ['roadworks', 'Đang thi công'],
  ['accident', 'Tai nạn giao thông'],
  ['closed', 'Đường bị đóng']
];

const chartColorByLabel = {
  'Traffic Jam': '#ea2027',
  'Ùn tắc giao thông': '#ea2027',
  'Road Closed': '#30336b',
  'Đóng đường': '#30336b',
  'Road Works': '#475569',
  'Đang thi công': '#475569',
  'Lane Closed': '#64748b',
  'Đóng làn đường': '#64748b',
  Accident: '#7434a4',
  'Tai nạn giao thông': '#7434a4',
  'Broken Down Vehicle': '#b45309',
  'Xe gặp sự cố': '#b45309',
  Flooding: '#0369a1',
  'Ngập lụt': '#0369a1',
  Rain: '#1d4ed8',
  'Mưa lớn': '#1d4ed8',
  'Dangerous Conditions': '#c2410c',
  'Điều kiện nguy hiểm': '#c2410c',
  Fog: '#475569',
  'Sương mù': '#475569',
  Wind: '#0e7490',
  'Gió mạnh': '#0e7490',
  Ice: '#0369a1',
  'Đường trơn trượt': '#0369a1',
  Detour: '#0f766e',
  'Đường vòng': '#0f766e',
  Unknown: '#64748b',
  'Sự cố khác': '#64748b'
};
const fallbackChartColors = ['#b42332', '#b45309', '#7434a4', '#30336b', '#087443', '#1d4ed8'];

function cleanRoadName(value) {
  if (value === null || value === undefined) return '';
  return String(value)
    .trim()
    .replace(/^["'\u201C\u201D]+|["'\u201C\u201D]+$/g, '')
    .trim();
}

function localizeIncidentType(label) {
  const cleaned = cleanRoadName(label);
  if (!cleaned) return '';
  return INCIDENT_TYPE_VI[cleaned.toLowerCase()] || cleaned;
}

function conciseIncidentType(item) {
  const cleaned = cleanRoadName(item?.type_label);
  if (!cleaned) return severityBadge(item);
  return CONCISE_INCIDENT_TYPE_VI[cleaned.toLowerCase()] || localizeIncidentType(cleaned) || severityBadge(item);
}

function localizeDescription(text) {
  const cleaned = cleanRoadName(text);
  if (!cleaned) return '';
  const lower = cleaned.toLowerCase();
  const exact = DESCRIPTION_TRANSLATIONS.find(([en]) => en === lower);
  if (exact) return exact[1];
  let localized = cleaned;
  DESCRIPTION_TRANSLATIONS.forEach(([en, vi]) => {
    const pattern = new RegExp(`\\b${en}\\b`, 'gi');
    localized = localized.replace(pattern, vi);
  });
  return localized;
}

function parseVnTimestampMs(value) {
  if (typeof value !== 'string') return null;
  const match = value.trim().match(/^(\d{2}):(\d{2}):(\d{2})\s+(\d{2})\/(\d{2})\/(\d{4})$/);
  if (!match) return null;
  const [, hh, mm, ss, dd, mo, yyyy] = match;
  const ms = Date.parse(`${yyyy}-${mo}-${dd}T${hh}:${mm}:${ss}+07:00`);
  return Number.isFinite(ms) ? ms : null;
}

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

async function loadCitiesConfig() {
  try {
    const response = await fetch('/api/cities');
    if (!response.ok) throw new Error(`Cities API returned HTTP ${response.status}`);
    const result = await response.json();
    if (result.status !== 'success' || !Array.isArray(result.data) || result.data.length === 0) return;

    const nextCities = {
      ALL: { name: 'Toàn quốc (Việt Nam)', center: [16.2, 106.8], zoom: 6, tier: 0, region: 'Toàn quốc' }
    };
    const citySelect = document.getElementById('citySelect');
    citySelect.replaceChildren();

    const allOption = document.createElement('option');
    allOption.value = 'ALL';
    allOption.textContent = 'Toàn quốc (Việt Nam)';
    citySelect.appendChild(allOption);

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
      citySelect.appendChild(optgroup);
    });

    cities = nextCities;
    if (!cities[currentCity]) currentCity = result.data[0].city_id;
    citySelect.value = currentCity;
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
  document.getElementById('citySelect').addEventListener('change', (event) => {
    currentCity = event.target.value;
    analyticsCityId = currentCity;
    forecastCityId = currentCity;
    focusedId = null;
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
    if (activeView === 'analytics') {
      loadTrendsData(analyticsCityId);
    } else if (activeView === 'forecast') {
      loadForecastTabData(forecastCityId);
    }
    resetRefreshTimer();
  });

  document.getElementById('btnShowAll').addEventListener('click', () => clearFocusedIncident({ resetCamera: true }));
  document.getElementById('btnAnalyticsAll')?.addEventListener('click', () => loadTrendsData('ALL'));
  document.getElementById('btnForecastAll')?.addEventListener('click', () => loadForecastTabData('ALL'));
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

async function fetchJson(url) {
  const response = await fetch(url);
  if (!response.ok) throw new Error(`${url} returned HTTP ${response.status}`);
  return response.json();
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

function formatNumber(value, maximumFractionDigits = 1) {
  const number = Number(value);
  return Number.isFinite(number)
    ? new Intl.NumberFormat('vi-VN', { maximumFractionDigits }).format(number)
    : '0';
}

function safeColor(value) {
  return typeof value === 'string' && /^#[\da-f]{6}$/i.test(value) ? value : '#1e40af';
}

function escapeHtml(value) {
  return String(value ?? '').replace(/[&<>"']/g, (character) => ({
    '&': '&amp;',
    '<': '&lt;',
    '>': '&gt;',
    '"': '&quot;',
    "'": '&#39;'
  })[character]);
}

function severityBadge(item) {
  const type = Number(item.incident_type);
  if (type === 1) return 'Tai nạn';
  if ([7, 8].includes(type)) return 'Đóng đường';
  if (type === 9) return 'Thi công';
  const delay = Number(item.delay_minutes) || 0;
  const magnitude = Number(item.magnitude) || 0;
  if (delay >= 15) return 'Tắc nghiêm trọng';
  if (delay >= 5 || magnitude >= 3) return 'Ùn tắc';
  if (delay >= 2 || magnitude === 2) return 'Ùn ứ';
  return 'Chậm nhẹ';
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
  if (focusedId !== null && popupWasOpen) {
    const focused = mapFeatures.find(({ item }) => getFeatureKey(item) === focusedId)
      || listFeatures.find(({ item }) => getFeatureKey(item) === focusedId);
    if (focused) openIncidentPopup(focused);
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

  focusedId = featureKey;
  closeIncidentPopups();
  applyFocus();
  renderIncidentList();

  const center = getFeatureAnchorPoint(selected);
  const fitZoom = selected.bounds ? getBoundsZoom(selected.bounds, 64) : 15.5;
  const currentZoom = getCurrentCameraState()?.zoom ?? 12;
  const baseZoom = Math.min(16.2, Math.max(15, fitZoom));
  const targetZoom = currentZoom > baseZoom ? Math.min(16.5, currentZoom) : baseZoom;

  moveMapCamera(center, targetZoom, true, {
    duration: 680,
    onComplete: () => {
      if (focusedId === featureKey) {
        openIncidentPopup(selected);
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

function getIncidentGroup(item) {
  const label = String(item.type_label || '').toLowerCase();
  const type = Number(item.incident_type);
  if (type === 1 || label.includes('accident')) return 'accident';
  if (type === 9 || label.includes('works') || label.includes('construction')) return 'works';
  if ([7, 8].includes(type) || label.includes('closed')) return 'closed';
  if (type === 6 || label.includes('jam')) return 'jam';
  return 'other';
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

  if (isAnalytics) {
    analyticsCityId = currentCity;
    loadTrendsData(analyticsCityId);
  } else if (isForecast) {
    forecastCityId = currentCity;
    loadForecastTabData(forecastCityId);
  }
}

async function loadTrendsData(cityId) {
  analyticsCityId = cityId;
  const reqId = ++trendsRequestSequence;
  const cityMeta = cities[cityId];
  const labelText = cityMeta ? `· ${cityMeta.name}` : `· ${cityId}`;

  ['trendCityName', 'severityCityName', 'topRoadsCityName'].forEach((id) => {
    const el = document.getElementById(id);
    if (el) el.textContent = labelText;
  });

  const btnAll = document.getElementById('btnAnalyticsAll');
  if (btnAll) btnAll.hidden = cityId === 'ALL';

  try {
    const result = await fetchJson(`/api/trends?city_id=${encodeURIComponent(cityId)}&hours=24`);
    if (reqId !== trendsRequestSequence) return;
    if (result.status !== 'success' || !result.data) {
      throw new Error('Trends API returned unsuccessful status');
    }
    renderLifecycleSummary(result.data.lifecycle || null);
    renderHourlyTrendChart(result.data.hourly || []);
    renderCityComparison(result.data.city_comparison || []);
    renderSeverityChart(result.data.severity_breakdown || []);
    renderTopRoadsChart(result.data.top_roads || []);
  } catch (error) {
    if (reqId !== trendsRequestSequence) return;
    console.error('Không thể tải dữ liệu xu hướng:', error);
    renderLifecycleSummary(null);
    renderHourlyTrendChart([]);
    renderCityComparison([]);
    renderSeverityChart([]);
    renderTopRoadsChart([]);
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

const WEATHER_METRIC_SVGS = {
  feels: '<svg viewBox="0 0 24 24" width="13" height="13" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round" stroke-linejoin="round"><path d="M14 4v10.54a4 4 0 1 1-4 0V4a2 2 0 0 1 4 0Z"></path></svg>',
  humidity: '<svg viewBox="0 0 24 24" width="13" height="13" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round" stroke-linejoin="round"><path d="M12 2.69l5.66 5.66a8 8 0 1 1-11.31 0z"></path></svg>',
  rain: '<svg viewBox="0 0 24 24" width="13" height="13" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round" stroke-linejoin="round"><path d="M4 14.9A7 7 0 1 1 15.71 8h1.79a4.5 4.5 0 0 1 2.5 8.24"></path><path d="M8 19v2m4-4v2m4-2v2"></path></svg>',
  wind: '<svg viewBox="0 0 24 24" width="13" height="13" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round" stroke-linejoin="round"><path d="M17.7 7.7a2.5 2.5 0 1 1 1.8 4.3H2"></path><path d="M9.6 4.6A2 2 0 1 1 11 8H2"></path><path d="M12.6 19.4A2 2 0 1 0 14 16H2"></path></svg>',
  visibility: '<svg viewBox="0 0 24 24" width="13" height="13" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round" stroke-linejoin="round"><path d="M2 12s3-7 10-7 10 7 10 7-3 7-10 7-10-7-10-7Z"></path><circle cx="12" cy="12" r="3"></circle></svg>',
  pressure: '<svg viewBox="0 0 24 24" width="13" height="13" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round" stroke-linejoin="round"><circle cx="12" cy="12" r="9"></circle><path d="m12 12 4-3"></path></svg>',
  cloud: '<svg viewBox="0 0 24 24" width="13" height="13" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round" stroke-linejoin="round"><path d="M17.5 19H9a7 7 0 1 1 6.71-9h1.79a4.5 4.5 0 1 1 0 9Z"></path></svg>',
  info: '<svg viewBox="0 0 24 24" width="13" height="13" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round" stroke-linejoin="round"><circle cx="12" cy="12" r="9"></circle><path d="M12 16v-4m0-4h.01"></path></svg>'
};

function getWeatherSvg(weatherMain, rainMm) {
  const main = String(weatherMain || '').toLowerCase();
  if (main.includes('thunder') || main.includes('storm')) {
    return '<svg viewBox="0 0 24 24" width="14" height="14" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round" stroke-linejoin="round"><path d="M17.5 19H9a7 7 0 1 1 6.71-9h1.79a4.5 4.5 0 1 1 0 9Z"></path><path d="m13 13-2 4h4l-2 4"></path></svg>';
  }
  if (main.includes('rain') || main.includes('drizzle') || Number(rainMm) > 0) {
    return '<svg viewBox="0 0 24 24" width="14" height="14" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round" stroke-linejoin="round"><path d="M4 14.9A7 7 0 1 1 15.71 8h1.79a4.5 4.5 0 0 1 2.5 8.24"></path><path d="M8 19v2m4-4v2m4-2v2"></path></svg>';
  }
  if (main.includes('cloud') || main.includes('mist') || main.includes('fog') || main.includes('haze')) {
    return '<svg viewBox="0 0 24 24" width="14" height="14" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round" stroke-linejoin="round"><path d="M17.5 19H9a7 7 0 1 1 6.71-9h1.79a4.5 4.5 0 1 1 0 9Z"></path></svg>';
  }
  return '<svg viewBox="0 0 24 24" width="14" height="14" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round" stroke-linejoin="round"><circle cx="12" cy="12" r="4"></circle><path d="M12 2v2m0 16v2M4.93 4.93l1.41 1.41m11.32 11.32 1.41 1.41M2 12h2m16 0h2M6.34 17.66l-1.41 1.41M19.07 4.93l-1.41 1.41"></path></svg>';
}

function renderMapWeatherChip(weather, cityId) {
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

function getRiskClass(risk) {
  const lower = String(risk || '').toLowerCase();
  if (lower.includes('rất cao')) return 'is-critical';
  if (lower.includes('cao')) return 'is-high';
  if (lower.includes('trung')) return 'is-medium';
  return 'is-low';
}

function getRiskColor(risk) {
  const lower = String(risk || '').toLowerCase();
  if (lower.includes('rất cao')) return '#dc2626';
  if (lower.includes('cao')) return '#f97316';
  if (lower.includes('trung')) return '#f59e0b';
  return '#10ac84';
}

async function loadForecastTabData(cityId) {
  forecastCityId = cityId;
  const reqId = ++forecastRequestSequence;
  const cityMeta = cities[cityId];
  const labelText = cityMeta ? `· ${cityMeta.name}` : `· ${cityId}`;
  const cityEl = document.getElementById('forecastCityName');
  if (cityEl) cityEl.textContent = labelText;

  const btnAll = document.getElementById('btnForecastAll');
  if (btnAll) btnAll.hidden = cityId === 'ALL';

  try {
    const result = await fetchJson(`/api/weather-forecast?city_id=${encodeURIComponent(cityId)}`);
    if (reqId !== forecastRequestSequence) return;
    const data = result?.status === 'success' ? (result.data || {}) : {};
    if (cityId === currentCity) {
      renderMapWeatherChip(data.weather || null, cityId);
    }
    renderForecastView(data.weather || null, data.forecast || null, cityId);
  } catch (error) {
    if (reqId !== forecastRequestSequence) return;
    console.error('Không thể tải dự báo ML:', error);
    renderForecastView(null, null, cityId);
  }
}

function renderForecastView(weather, forecast, cityId) {
  const badgeEl = document.getElementById('forecastModelBadge');
  const riskEl = document.getElementById('forecastOverallRisk');
  const points = Array.isArray(forecast?.points) ? forecast.points : [];

  if (badgeEl) {
    const modelInfo = forecast?.model_info || null;
    const modelType = String(modelInfo?.model_type || forecast?.model_type || '');
    if (modelType.toLowerCase().includes('hist')) {
      const parts = ['HistGradientBoosting'];
      const mae = modelInfo?.mae_incidents ?? forecast?.mae_incidents;
      if (mae !== null && mae !== undefined) parts.push(`MAE ${formatNumber(mae, 1)}`);
      if (modelInfo?.rmse_incidents !== null && modelInfo?.rmse_incidents !== undefined) {
        parts.push(`RMSE ${formatNumber(modelInfo.rmse_incidents, 1)}`);
      }
      if (modelInfo?.training_rows) parts.push(`${formatNumber(modelInfo.training_rows, 0)} mẫu`);
      badgeEl.textContent = parts.join(' · ');
    } else {
      badgeEl.textContent = 'Baseline thời tiết';
    }
  }

  if (riskEl) {
    const risk = forecast?.risk_level || '--';
    riskEl.textContent = risk === '--' ? '--' : `Rủi ro: ${risk}`;
    riskEl.className = risk === '--' ? 'forecast-risk' : `forecast-risk ${getRiskClass(risk)}`;
  }

  renderForecastWeatherBar(weather, cityId);
  renderForecastCards(points);
  renderMlForecastChart(forecast?.current || null, points);
  renderMlImpactChart(forecast?.factors || []);
}

function renderForecastWeatherBar(weather, cityId) {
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

function renderForecastCards(points) {
  const grid = document.getElementById('forecastCardsGrid');
  if (!grid) return;

  if (!Array.isArray(points) || points.length === 0) {
    grid.innerHTML = '<article class="forecast-card"><p class="forecast-card-note">Chưa có dữ liệu dự báo cho khu vực này.</p></article>';
    return;
  }

  grid.innerHTML = points.map((pt) => {
    const horizon = Number(pt.horizon_hours) || 1;
    const hourLabel = pt.hour_label || `+${horizon}h`;
    const risk = String(pt.risk_level || 'Trung bình');
    const predInc = formatNumber(pt.predicted_incidents || 0, 1);
    const predDelay = formatNumber(pt.predicted_avg_delay_minutes || 0, 1);
    const note = pt.weather_impact_note || 'Thời tiết ổn định';
    return `
      <article class="forecast-card">
        <div class="forecast-card-top">
          <span class="forecast-horizon">+${horizon} giờ · <span class="forecast-time">${escapeHtml(hourLabel)}</span></span>
          <span class="forecast-risk ${getRiskClass(risk)}">${escapeHtml(risk)}</span>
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

function renderMlForecastChart(current, points) {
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

function renderMlImpactChart(factors) {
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

function renderLifecycleSummary(lifecycle) {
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

function renderHourlyTrendChart(hourly) {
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

function renderCityComparison(comparison) {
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
  const bgColors = chartRows.map((r) => (r.city_id === analyticsCityId ? '#1e40af' : '#94a3b8'));
  const prefersReducedMotion = window.matchMedia('(prefers-reduced-motion: reduce)').matches;

  const selectAnalyticsCity = (cityId) => {
    if (!cityId) return;
    loadTrendsData(cityId);
  };

  if (cityComparisonChart) {
    cityComparisonChart.data.labels = labels;
    cityComparisonChart.data.datasets[0].data = counts;
    cityComparisonChart.data.datasets[0].backgroundColor = bgColors;
    cityComparisonChart.options.onClick = (_event, elements) => {
      if (!elements || elements.length === 0) return;
      const clickedRow = chartRows[elements[0].index];
      if (clickedRow) selectAnalyticsCity(clickedRow.city_id);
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
          if (clickedRow) selectAnalyticsCity(clickedRow.city_id);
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
    btn.setAttribute('aria-current', String(row.city_id === analyticsCityId));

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
    btn.addEventListener('click', () => selectAnalyticsCity(row.city_id));
    li.appendChild(btn);
    listEl.appendChild(li);
  });
}

function renderSeverityChart(breakdown) {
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

function renderTopRoadsChart(topRoads) {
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
    const prefix = analyticsCityId === 'ALL' && r.city_name ? `${r.city_name}: ` : '';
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
