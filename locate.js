'use strict';

// Manual geolocation editor. Needs serve.py: reads pages of records from
// /api/geolocate and posts hand-picked coordinates back, where they land in
// location_overrides.json (re-applied by every convert.py merge).

const $ = id => document.getElementById(id);
const PAGE = 25;

const map = L.map('map').setView([22.6, 79], 5);
L.control.zoom({ position: 'bottomright' }).addTo(map);
L.control.scale({ imperial: false }).addTo(map);
let oldMarker = null, pickMarker = null;

fetch('atlas.json').then(r => r.ok ? r.json() : null).catch(() => null).then(atlas => {
  const options = atlas?.base_options || [{
    name: 'Street map', default: true, url: 'https://tile.openstreetmap.org/{z}/{x}/{y}.png',
    options: { attribution: '&copy; OpenStreetMap contributors' },
  }];
  const layers = {};
  for (const entry of options) {
    layers[entry.name] = L.tileLayer(entry.url, { ...entry.options, maxZoom: 19 });
  }
  const fallback = options.find(o => o.name === 'Satellite') || options.find(o => o.default) || options[0];
  layers[fallback.name].addTo(map);
  L.control.layers(layers).addTo(map);
});

map.on('click', event => setPick(event.latlng.lat, event.latlng.lng));

function setPick(lat, lng, moveView = false) {
  lat = Number(lat.toFixed ? lat.toFixed(6) : lat);
  lng = Number(lng.toFixed ? lng.toFixed(6) : lng);
  if (!pickMarker) {
    pickMarker = L.marker([lat, lng], { draggable: true }).addTo(map);
    pickMarker.on('dragend', () => {
      const p = pickMarker.getLatLng();
      setPick(p.lat, p.lng);
    });
  } else {
    pickMarker.setLatLng([lat, lng]);
  }
  $('lat').value = lat;
  $('lng').value = lng;
  if (moveView) map.setView([lat, lng], Math.max(map.getZoom(), 15));
}

function clearPick() {
  if (pickMarker) { map.removeLayer(pickMarker); pickMarker = null; }
  $('lat').value = $('lng').value = '';
}

let items = [];
let total = 0;
let offset = 0;
let index = 0;
let busy = false;

async function api(path = '', body) {
  const response = await fetch('api/geolocate' + path, body === undefined ? {} : {
    method: 'POST',
    headers: { 'Content-Type': 'application/json' },
    body: JSON.stringify(body),
  });
  if (!response.headers.get('Content-Type')?.includes('application/json')) {
    throw new Error('Start Heritage Explorer with python3 serve.py to use this page.');
  }
  const data = await response.json();
  if (!response.ok) throw new Error(data.error || 'The local server could not complete the request.');
  return data;
}

function status(message) { $('status').textContent = message || ''; }

async function loadPage(nextOffset) {
  const params = new URLSearchParams({
    list: $('list').value,
    pending: $('pendingOnly').checked ? '1' : '0',
    offset: String(nextOffset), limit: String(PAGE),
  });
  const data = await api('?' + params);
  total = data.total;
  offset = data.offset;
  items = data.items;
  index = 0;
  show();
}

function element(tag, text, className) {
  const node = document.createElement(tag);
  if (text) node.textContent = text;
  if (className) node.className = className;
  return node;
}

function metaRow(label, value) {
  const row = element('span');
  row.append(element('b', label + ':'), ' ' + value);
  return row;
}

function show() {
  const rec = items[index];
  $('save').disabled = $('skip').disabled = $('prev').disabled = !rec;
  if (!rec) {
    $('siteName').textContent = total ? '' : 'Nothing to fix here.';
    $('progress').textContent = total ? '' : `0 of ${total}`;
    $('badges').replaceChildren();
    $('siteMeta').replaceChildren();
    if (oldMarker) { map.removeLayer(oldMarker); oldMarker = null; }
    clearPick();
    if (offset + PAGE < total) loadPage(offset + PAGE).catch(error => status(error.message));
    return;
  }
  status('');
  $('progress').textContent = `${offset + index + 1} of ${total}`;
  $('siteName').textContent = rec.name || '(unnamed site)';
  $('badges').replaceChildren(
    ...(rec.approx ? [element('span', 'approximate', 'badge approx')] : []),
    ...(rec.fixed ? [element('span', 'already fixed', 'badge')] : []),
  );
  const meta = [];
  if (rec.note) meta.push(metaRow('Note', rec.note));
  meta.push(metaRow('Lists', rec.categories.join(', ')));
  if (rec.source_label) {
    const row = element('span');
    row.append(element('b', 'Source:'), ' ');
    if (rec.source_url && /^https?:\/\//i.test(rec.source_url)) {
      const link = element('a', rec.source_label);
      link.href = rec.source_url;
      link.target = '_blank';
      link.rel = 'noopener';
      row.append(link);
    } else {
      row.append(rec.source_label);
    }
    meta.push(row);
  }
  const compare = element('a', 'Compare in Google Maps');
  compare.href = `https://www.google.com/maps?q=${rec.lat},${rec.lng}`;
  compare.target = '_blank';
  compare.rel = 'noopener';
  const compareRow = element('span');
  compareRow.append(compare);
  meta.push(compareRow);
  $('siteMeta').replaceChildren(...meta);
  if (oldMarker) map.removeLayer(oldMarker);
  oldMarker = L.circleMarker([rec.lat, rec.lng], {
    radius: 8, color: '#888', weight: 2, fillColor: '#bbb', fillOpacity: .5,
  }).addTo(map);
  clearPick();
  map.setView([rec.lat, rec.lng], Math.max(map.getZoom(), 13));
  $('prev').disabled = offset + index === 0;
}

function advance() {
  index += 1;
  if (index >= items.length) {
    if (offset + items.length < total) loadPage(offset + items.length).catch(error => status(error.message));
    else show();
  } else {
    show();
  }
}

$('save').addEventListener('click', async () => {
  const rec = items[index];
  const lat = Number($('lat').value), lng = Number($('lng').value);
  if (!rec || busy) return;
  if (!Number.isFinite(lat) || !Number.isFinite(lng) || Math.abs(lat) > 90 || Math.abs(lng) > 180) {
    status('Place the marker (or type coordinates) before saving.');
    return;
  }
  busy = true;
  try {
    await api('', { key: rec.key, name: rec.name, lat, lng });
    rec.lat = lat; rec.lng = lng; rec.fixed = true;
    status(`Saved ${rec.name || 'site'}.`);
    advance();
  } catch (error) {
    status(error.message);
  } finally {
    busy = false;
  }
});

$('apply').addEventListener('click', () => {
  const lat = Number($('lat').value), lng = Number($('lng').value);
  if (Number.isFinite(lat) && Number.isFinite(lng) && Math.abs(lat) <= 90 && Math.abs(lng) <= 180) {
    setPick(lat, lng, true);
  } else {
    status('Enter latitude and longitude in decimal degrees, such as 27.17953, 78.02111.');
  }
});
$('skip').addEventListener('click', advance);
$('prev').addEventListener('click', () => {
  if (index > 0) { index -= 1; show(); }
  else if (offset > 0) loadPage(Math.max(0, offset - PAGE)).then(() => { index = items.length - 1; show(); })
    .catch(error => status(error.message));
});

async function start() {
  let lists;
  try {
    const response = await fetch('api/site-lists', { cache: 'no-store' });
    lists = (await response.json()).lists;
    if (!response.ok || !Array.isArray(lists)) throw new Error();
  } catch {
    document.querySelector('main').hidden = true;
    $('empty').hidden = false;
    return;
  }
  $('list').replaceChildren(new Option('All lists', ''), ...lists.map(name => new Option(name, name)));
  const goel = lists.find(name => name.includes('goel'));
  if (goel) $('list').value = goel;  // the likeliest reason this page is open
  $('list').addEventListener('change', () => loadPage(0).catch(error => status(error.message)));
  $('pendingOnly').addEventListener('change', () => loadPage(0).catch(error => status(error.message)));
  await loadPage(0);
}

start().catch(error => status(error.message));
