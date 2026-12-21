export const INCIDENT_TYPE_VI = {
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

export const LOCALIZED_TYPES = INCIDENT_TYPE_VI;

export const CONCISE_INCIDENT_TYPE_VI = {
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

export const DESCRIPTION_TRANSLATIONS = [
  ['stationary traffic', 'Giao thông đứng yên'],
  ['queuing traffic', 'Xe xếp hàng dài'],
  ['slow traffic', 'Di chuyển chậm'],
  ['broken down vehicle', 'Xe gặp sự cố'],
  ['lane closed', 'Đóng làn đường'],
  ['roadworks', 'Đang thi công'],
  ['accident', 'Tai nạn giao thông'],
  ['closed', 'Đường bị đóng']
];

export const LOCALIZED_DESCRIPTIONS = DESCRIPTION_TRANSLATIONS;

export const chartColorByLabel = {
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

export const fallbackChartColors = ['#b42332', '#b45309', '#7434a4', '#30336b', '#087443', '#1d4ed8'];

export const WEATHER_METRIC_SVGS = {
  feels: '<svg viewBox="0 0 24 24" width="13" height="13" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round" stroke-linejoin="round"><path d="M14 4v10.54a4 4 0 1 1-4 0V4a2 2 0 0 1 4 0Z"></path></svg>',
  humidity: '<svg viewBox="0 0 24 24" width="13" height="13" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round" stroke-linejoin="round"><path d="M12 2.69l5.66 5.66a8 8 0 1 1-11.31 0z"></path></svg>',
  rain: '<svg viewBox="0 0 24 24" width="13" height="13" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round" stroke-linejoin="round"><path d="M4 14.9A7 7 0 1 1 15.71 8h1.79a4.5 4.5 0 0 1 2.5 8.24"></path><path d="M8 19v2m4-4v2m4-2v2"></path></svg>',
  wind: '<svg viewBox="0 0 24 24" width="13" height="13" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round" stroke-linejoin="round"><path d="M17.7 7.7a2.5 2.5 0 1 1 1.8 4.3H2"></path><path d="M9.6 4.6A2 2 0 1 1 11 8H2"></path><path d="M12.6 19.4A2 2 0 1 0 14 16H2"></path></svg>',
  visibility: '<svg viewBox="0 0 24 24" width="13" height="13" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round" stroke-linejoin="round"><path d="M2 12s3-7 10-7 10 7 10 7-3 7-10 7-10-7-10-7Z"></path><circle cx="12" cy="12" r="3"></circle></svg>',
  pressure: '<svg viewBox="0 0 24 24" width="13" height="13" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round" stroke-linejoin="round"><circle cx="12" cy="12" r="9"></circle><path d="m12 12 4-3"></path></svg>',
  cloud: '<svg viewBox="0 0 24 24" width="13" height="13" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round" stroke-linejoin="round"><path d="M17.5 19H9a7 7 0 1 1 6.71-9h1.79a4.5 4.5 0 1 1 0 9Z"></path></svg>',
  info: '<svg viewBox="0 0 24 24" width="13" height="13" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round" stroke-linejoin="round"><circle cx="12" cy="12" r="9"></circle><path d="M12 16v-4m0-4h.01"></path></svg>'
};

export function cleanRoadName(value) {
  if (value === null || value === undefined) return '';
  return String(value)
    .trim()
    .replace(/^["'\u201C\u201D]+|["'\u201C\u201D]+$/g, '')
    .trim();
}

export function localizeIncidentType(label) {
  const cleaned = cleanRoadName(label);
  if (!cleaned) return '';
  return INCIDENT_TYPE_VI[cleaned.toLowerCase()] || cleaned;
}

export function conciseIncidentType(item) {
  const cleaned = cleanRoadName(item?.type_label);
  if (!cleaned) return severityBadge(item);
  return CONCISE_INCIDENT_TYPE_VI[cleaned.toLowerCase()] || localizeIncidentType(cleaned) || severityBadge(item);
}

export function localizeDescription(text) {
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

export function formatNumber(value, maximumFractionDigits = 1) {
  const number = Number(value);
  return Number.isFinite(number)
    ? new Intl.NumberFormat('vi-VN', { maximumFractionDigits }).format(number)
    : '0';
}

export function safeColor(value) {
  return typeof value === 'string' && /^#[\da-f]{6}$/i.test(value) ? value : '#1e40af';
}

export function escapeHtml(value) {
  return String(value ?? '').replace(/[&<>"']/g, (character) => ({
    '&': '&amp;',
    '<': '&lt;',
    '>': '&gt;',
    '"': '&quot;',
    "'": '&#39;'
  })[character]);
}

export function severityBadge(item) {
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

export async function fetchJson(url) {
  const response = await fetch(url);
  if (!response.ok) throw new Error(`${url} returned HTTP ${response.status}`);
  return response.json();
}

export function getWeatherSvg(weatherMain, rainMm) {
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

export const weatherSvgIcon = getWeatherSvg;

export function getIncidentGroup(item) {
  const label = String(item.type_label || '').toLowerCase();
  const type = Number(item.incident_type);
  if (type === 1 || label.includes('accident')) return 'accident';
  if (type === 9 || label.includes('works') || label.includes('construction')) return 'works';
  if ([7, 8].includes(type) || label.includes('closed')) return 'closed';
  if (type === 6 || label.includes('jam')) return 'jam';
  return 'other';
}
