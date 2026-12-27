import assert from 'node:assert/strict';
import test from 'node:test';
import {
  cleanRoadName,
  conciseIncidentType,
  escapeHtml,
  formatNumber,
  getIncidentGroup,
  localizeDescription,
  localizeIncidentType,
  safeColor,
  severityBadge,
  weatherSvgIcon
} from '../../web/static/js/constants.js';

test('cleanRoadName trims whitespace and surrounding quotes', () => {
  assert.equal(cleanRoadName('  "Đường Nguyễn Trãi"  '), 'Đường Nguyễn Trãi');
  assert.equal(cleanRoadName('\u201CCầu Thanh Trì\u201D'), 'Cầu Thanh Trì');
  assert.equal(cleanRoadName(null), '');
});

test('localizeIncidentType and conciseIncidentType translate TomTom labels to Vietnamese', () => {
  assert.equal(localizeIncidentType('Traffic Jam'), 'Ùn tắc giao thông');
  assert.equal(localizeIncidentType('Road Closed'), 'Đóng đường');
  assert.equal(localizeIncidentType('Accident'), 'Tai nạn giao thông');
  assert.equal(conciseIncidentType({ type_label: 'Road Works' }), 'Thi công');
  assert.equal(conciseIncidentType({ type_label: '', incident_type: 1 }), 'Tai nạn');
});

test('localizeDescription translates known TomTom English traffic phrases', () => {
  assert.equal(localizeDescription('Stationary traffic'), 'Giao thông đứng yên');
  assert.equal(localizeDescription('Queuing traffic'), 'Xe xếp hàng dài');
  assert.equal(localizeDescription('Slow traffic near bridge'), 'Di chuyển chậm near bridge');
});

test('formatNumber formats Vietnamese numbers and guards non-finite inputs', () => {
  assert.equal(formatNumber(12.34, 1), '12,3');
  assert.equal(formatNumber(1250, 0), '1.250');
  assert.equal(formatNumber('not-a-number', 1), '0');
});

test('safeColor validates 6-digit hex and falls back to brand blue', () => {
  assert.equal(safeColor('#ea2027'), '#ea2027');
  assert.equal(safeColor('red'), '#1e40af');
  assert.equal(safeColor('#fff;background:red'), '#1e40af');
});

test('escapeHtml neutralizes XSS characters', () => {
  assert.equal(
    escapeHtml('<img src="x" onerror=\'alert(1)\'>&'),
    '&lt;img src=&quot;x&quot; onerror=&#39;alert(1)&#39;&gt;&amp;'
  );
});

test('severityBadge and getIncidentGroup classify incident types and delays accurately', () => {
  assert.equal(severityBadge({ incident_type: 1, delay_minutes: 0 }), 'Tai nạn');
  assert.equal(severityBadge({ incident_type: 7, delay_minutes: 0 }), 'Đóng đường');
  assert.equal(severityBadge({ incident_type: 9, delay_minutes: 0 }), 'Thi công');
  assert.equal(severityBadge({ incident_type: 6, delay_minutes: 18 }), 'Tắc nghiêm trọng');
  assert.equal(severityBadge({ incident_type: 6, delay_minutes: 6 }), 'Ùn tắc');
  assert.equal(severityBadge({ incident_type: 6, delay_minutes: 3 }), 'Ùn ứ');
  assert.equal(severityBadge({ incident_type: 6, delay_minutes: 0 }), 'Chậm nhẹ');

  assert.equal(getIncidentGroup({ incident_type: 1 }), 'accident');
  assert.equal(getIncidentGroup({ incident_type: 9 }), 'works');
  assert.equal(getIncidentGroup({ incident_type: 8 }), 'closed');
  assert.equal(getIncidentGroup({ incident_type: 6 }), 'jam');
});

test('weatherSvgIcon returns inline SVG without emojis', () => {
  const rainSvg = weatherSvgIcon('Rain', 3.5);
  const sunSvg = weatherSvgIcon('Clear', 0);
  assert.ok(rainSvg.startsWith('<svg ') && rainSvg.endsWith('</svg>'));
  assert.ok(sunSvg.startsWith('<svg ') && sunSvg.endsWith('</svg>'));
});
