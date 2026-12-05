'use strict';

// ---------- Map setup ----------
const map = L.map('map', { zoomControl: false, maxZoom: 19, zoomSnap: 0.25, zoomDelta: 0.5 }).setView([22.6, 79], 5);
L.control.zoom({ position: 'bottomright' }).addTo(map);
L.control.scale({ imperial: false }).addTo(map);
new ResizeObserver(() => map.invalidateSize({ pan: false })).observe(map.getContainer());
for (const [name, order] of Object.entries({ xatraShapes: 310, adminHighlight: 320, riversPane: 330, xatraLabels: 340 })) {
  const pane = map.createPane(name);
  pane.style.zIndex = order;
  pane.style.pointerEvents = 'none';
}

const streetFallback = {
  name: 'Street map', default: true, url: 'https://tile.openstreetmap.org/{z}/{x}/{y}.png',
  options: { attribution: '&copy; <a href="https://www.openstreetmap.org/copyright">OpenStreetMap</a> contributors' },
};
const basemaps = new Map();
let baseLayer, riversLayer, riverLabels, xatraLayer, adminHighlight;
const loadedXatraBasemaps = new Map();
let basemapRequest = 0;
let defaultBasemap = '';
const atlasLabels = new Set(['Indus', 'Ganga', 'Brahmaputra', 'Narmada', 'Godavari', 'Krishna', 'Ayeyarwady']);
const PIN_LABEL = /^(?:Unnamed\b|[0-9A-Z]{4,8}\+[0-9A-Z]{2,3}\b|[-+]?\d+(?:\.\d+)?\s*[°º])/i;

// ---------- Helpers ----------
function escapeHtml(s) {
  return String(s == null ? '' : s)
    .replace(/&/g, '&amp;').replace(/</g, '&lt;').replace(/>/g, '&gt;')
    .replace(/"/g, '&quot;').replace(/'/g, '&#39;');
}
// Only http(s) URLs may become links — data files can carry URLs from
// external sources, and escapeHtml alone doesn't stop a javascript: scheme.
function safeUrl(u) {
  u = String(u == null ? '' : u).trim();
  return /^https?:\/\//i.test(u) ? u : null;
}
const { cleanName, distKm, loadSiteMedia } = SiteMedia;
function catColor(i) { return `hsl(${Math.round((i * 137.508 + 27) % 360)}, 54%, 39%)`; }

const HEAT_COLORS = ['#b66cff', '#aa4cff', '#d446c5', '#ff596f', '#ff9a43', '#ffe278'];
const HEAT_GRADIENT = Object.fromEntries(HEAT_COLORS.map((color, index) => [index / (HEAT_COLORS.length - 1), color]));

// ---------- State ----------
let allPlaces = [];
let catColors = new Map();       // category -> color
let catNames = [];
let visibleSites = [];
const RESULTS_PAGE = 24;
const selectedCats = new Set();  // empty set = all categories
let defaultCats = new Set();     // baseline selection (for URL encoding)
let heatLayer = null;
// Canvas renders individual pins when the clusters split at high zoom.
const canvasRenderer = L.canvas({ padding: 0.5 });
const cluster = L.markerClusterGroup({
  disableClusteringAtZoom: 13,
  iconCreateFunction(group) {
    const count = group.getChildCount();
    const diameter = count >= 100 ? 42 : count >= 10 ? 36 : 29;
    return L.divIcon({
      html: count.toLocaleString(), iconSize: [diameter, diameter],
      className: 'site-cluster' + (count >= 100 ? ' large' : ''),
    });
  },
});
let userLoc = null;
let userMarker = null;
let nearCircle = null;

// ---------- DOM ----------
const $ = id => document.getElementById(id);
const displayMode = $('displayMode'), weightMode = $('weightMode');
const radiusInput = $('radius'), blurInput = $('blur'), scaleInput = $('scale'), heatOpacity = $('heatOpacity');
const searchInput = $('search'), nearKmSel = $('nearKm'), eraSel = $('eraSel');
const favouritesSelect = $('favourites-list');
let favouriteLists = [];
let activeFavourites = null;
let favouritesEnabled = false;
let detailsSiteId = '';
const basemapSelect = $('basemap'), riversCheckbox = $('showRivers'), basemapStatus = $('basemapStatus');
const mapOpacityInput = $('mapOpacity');

// ---------- URL state (shareable links) ----------
// Hash params: cats (comma list, omitted when all selected), q, era, mode,
// weight, r/b/s/o (heat sliders), theme, base, rivers, mo (map overlay
// opacity), geographic filters, v (zoom/lat,lng).
const HEAT_DEFAULTS = { r: '14', b: '10', s: '1', o: '0.85' };

function parseUrlState() {
  const p = new URLSearchParams(location.hash.slice(1));
  const v = (p.get('v') || '').match(/^(\d+(?:\.\d+)?)\/(-?[\d.]+),(-?[\d.]+)$/);
  return {
    cats: p.has('cats') ? new Set(p.get('cats').split(',').filter(Boolean)) : null,
    q: p.get('q') || '',
    era: p.get('era') || 'all',
    mode: p.get('mode') || 'markers',
    weight: p.get('weight') || 'uniform',
    sliders: { r: p.get('r'), b: p.get('b'), s: p.get('s'), o: p.get('o') },
    theme: p.get('theme'), basemap: p.get('base'), rivers: p.get('rivers') !== '0',
    mapOpacity: p.get('mo'),
    geography: p,
    favourites: p.get('favourites'),
    view: v ? { z: Number(v[1]), lat: Number(v[2]), lng: Number(v[3]) } : null,
  };
}
const urlState = parseUrlState();
const adminFilter = createAdminFilter(urlState.geography, fit => {
  if (adminHighlight) map.removeLayer(adminHighlight);
  const geometry = adminFilter.geometry();
  adminHighlight = geometry ? L.geoJSON(geometry, {
    pane: 'adminHighlight', interactive: false,
    style: { color: '#547d67', weight: 2.5, fill: false, dashArray: '5 4' },
  }).addTo(map) : null;
  if (catNames.length) rebuild(fit);
});
if (urlState.view) map.setView([urlState.view.lat, urlState.view.lng], urlState.view.z);
document.body.classList.toggle('dark', urlState.theme === 'dark');
$('darkBtn').setAttribute('aria-pressed', String(urlState.theme === 'dark'));
riversCheckbox.checked = urlState.rivers;
if (urlState.mapOpacity !== null && !isNaN(Number(urlState.mapOpacity))) mapOpacityInput.value = urlState.mapOpacity;

function applyMapOpacity() {
  // The map's own annotations: region fills, boundaries, names and rivers.
  // Site markers and the heatmap follow the heat Opacity setting instead.
  for (const pane of ['xatraShapes', 'xatraLabels', 'riversPane', 'adminHighlight']) {
    map.getPane(pane).style.opacity = mapOpacityInput.value;
  }
}
applyMapOpacity();

function showTiles() {
  const requested = basemapSelect.value;
  const selected = xatraBasemaps.has(requested) ? defaultBasemap : requested;
  const detail = selected === 'Terrain' && map.getZoom() > 9 && basemaps.has('Street map');
  const next = basemaps.get(detail ? 'Street map' : selected);
  if (baseLayer === next) return;
  if (baseLayer) map.removeLayer(baseLayer);
  baseLayer = next;
  if (baseLayer) baseLayer.addTo(map);
}

function loadXatraSource(key) {
  return new Promise((resolve, reject) => {
    const worker = new Worker('xatra-source-worker.js?v=1');
    const finish = (callback, value) => {
      clearTimeout(timeout);
      worker.terminate();
      callback(value);
    };
    const timeout = setTimeout(() => finish(reject, new Error('Xatra source timed out')), 60000);
    worker.onmessage = ({ data }) => data.error
      ? finish(reject, new Error(data.error))
      : finish(resolve, data.payload);
    worker.onerror = event => finish(reject, new Error(event.message || 'Could not start the Xatra worker'));
    worker.onmessageerror = () => finish(reject, new Error('Could not read the Xatra worker response'));
    worker.postMessage(key);
  });
}

async function loadXatraBasemap(key) {
  try {
    return await loadXatraSource(key);
  } catch (error) {
    if (!['localhost', '127.0.0.1', '[::1]'].includes(location.hostname)) throw error;
    const response = await fetch(`api/xatra/${key}`, { signal: AbortSignal.timeout(30000) });
    if (!response.ok) throw error;
    return response.json();
  }
}

async function showBasemap() {
  const request = ++basemapRequest;
  const key = basemapSelect.value;
  if (xatraLayer) {
    for (const layer of [xatraLayer.shapes, xatraLayer.labels, xatraLayer.rivers]) map.removeLayer(layer);
    xatraLayer = null;
  }
  showTiles();
  updateRivers();
  basemapStatus.hidden = true;
  adminFilter.setBasemap(key);
  if (!xatraBasemaps.has(key)) return;
  basemapStatus.hidden = false;
  basemapStatus.textContent = 'Loading the Xatra map…';
  try {
    if (!loadedXatraBasemaps.has(key)) {
      loadedXatraBasemaps.set(key, loadXatraBasemap(key).then(payload => buildXatraBasemap(payload, key)).catch(error => {
        loadedXatraBasemaps.delete(key);
        throw error;
      }));
    }
    const layer = await loadedXatraBasemaps.get(key);
    if (request !== basemapRequest) return;
    xatraLayer = layer;
    xatraLayer.shapes.addTo(map);
    xatraLayer.labels.addTo(map);
    xatraLayer.updateLabels(map);
    adminFilter.setBasemap(key, layer.filters);
    basemapStatus.hidden = true;
    updateRivers();
  } catch (error) {
    if (request !== basemapRequest) return;
    console.error('Could not load Xatra', error);
    const link = document.createElement('a');
    link.href = `https://xatra.indike.org/${key}`;
    link.target = '_blank';
    link.rel = 'noopener';
    link.textContent = 'Open on Xatra';
    basemapStatus.replaceChildren('Could not load the Xatra layer. ', link);
  }
}

function updateRivers() {
  const regionsHaveRivers = xatraLayer?.rivers.getLayers().length;
  const visible = riversCheckbox.checked && map.getZoom() <= 10;
  if (regionsHaveRivers) {
    if (visible) xatraLayer.rivers.addTo(map);
    else map.removeLayer(xatraLayer.rivers);
  }
  if (!riversLayer) return;
  if (visible && !regionsHaveRivers) riversLayer.addTo(map);
  else map.removeLayer(riversLayer);
  if (visible && !regionsHaveRivers && map.getZoom() >= 5) riverLabels.addTo(map);
  else map.removeLayer(riverLabels);
}

function installAtlas(payload) {
  const options = payload?.base_options || [streetFallback];
  for (const entry of options) {
    basemaps.set(entry.name, L.tileLayer(entry.url, {
      ...entry.options, maxZoom: 19,
      ...(entry.name === 'Satellite' && { className: 'satellite-tiles' }),
    }));
    basemapSelect.append(new Option(entry.name, entry.name));
  }
  defaultBasemap = options.find(option => option.default)?.name || options[0].name;
  for (const [key, name] of xatraBasemaps) basemapSelect.append(new Option(name, key));
  basemapSelect.value = basemaps.has(urlState.basemap) || xatraBasemaps.has(urlState.basemap) ? urlState.basemap : defaultBasemap;
  basemapSelect.disabled = false;
  showBasemap();
  if (!payload) return;
  map.attributionControl.addAttribution('Atlas: <a href="https://indike.org/xatra/">Xatra</a>');
  if (!urlState.view) {
    const zoom = payload.initial_zoom - Number(matchMedia('(max-width: 720px)').matches);
    map.setView(payload.initial_focus, zoom);
  }
  riversLayer = L.layerGroup(payload.rivers.map(river => L.geoJSON(payload.geometry_registry[river.geom_id], {
    pane: 'riversPane', interactive: false,
    style: { color: '#44798a', opacity: .68, weight: 1.7 },
  })));
  riverLabels = L.layerGroup(payload.texts.filter(label => atlasLabels.has(label.label)).map(label =>
    L.marker(label.position, {
      pane: 'riversPane', interactive: false, keyboard: false,
      icon: L.divIcon({ className: 'river-label', html: escapeHtml(label.label), iconSize: null }),
    })
  ));
  riversLayer.options.attribution = 'Rivers: <a href="https://www.naturalearthdata.com/">Natural Earth</a>';
  riversCheckbox.disabled = false;
  updateRivers();
}

basemapSelect.addEventListener('change', () => { showBasemap(); syncUrl(); });
riversCheckbox.addEventListener('change', () => { updateRivers(); syncUrl(); });
mapOpacityInput.addEventListener('input', () => { applyMapOpacity(); syncUrlSoon(); });
map.on('zoomend', () => { showTiles(); updateRivers(); });
map.on('moveend', () => xatraLayer?.updateLabels(map));
fetch('atlas.json')
  .then(response => response.ok ? response.json() : null)
  .catch(() => null)
  .then(installAtlas);

function syncUrl() {
  if (!catNames.length) return;  // data not loaded yet
  const p = new URLSearchParams();
  const isDefault = selectedCats.size === defaultCats.size && [...selectedCats].every(c => defaultCats.has(c));
  if (!isDefault) p.set('cats', [...selectedCats].join(','));
  const q = searchInput.value.trim();
  if (q) p.set('q', q);
  if (eraSel.value !== 'all') p.set('era', eraSel.value);
  if (displayMode.value !== 'markers') p.set('mode', displayMode.value);
  if (weightMode.value !== 'uniform') p.set('weight', weightMode.value);
  [['r', radiusInput], ['b', blurInput], ['s', scaleInput], ['o', heatOpacity]].forEach(([k, el]) => {
    if (el.value !== HEAT_DEFAULTS[k]) p.set(k, el.value);
  });
  if (document.body.classList.contains('dark')) p.set('theme', 'dark');
  if (basemapSelect.value && basemapSelect.value !== defaultBasemap) p.set('base', basemapSelect.value);
  if (!riversCheckbox.checked) p.set('rivers', '0');
  if (mapOpacityInput.value !== '1') p.set('mo', mapOpacityInput.value);
  adminFilter.addToUrl(p);
  if (favouritesSelect.value || urlState.favourites) p.set('favourites', favouritesSelect.value || urlState.favourites);
  const c = map.getCenter();
  p.set('v', `${map.getZoom()}/${c.lat.toFixed(4)},${c.lng.toFixed(4)}`);
  history.replaceState(null, '', '#' + p.toString());
}
let urlTimer = null;
function syncUrlSoon() { clearTimeout(urlTimer); urlTimer = setTimeout(syncUrl, 250); }
map.on('moveend', syncUrlSoon);

function heatOptions(pointCount) {
  return {
    radius: Number(radiusInput.value),
    blur: Number(blurInput.value),
    // Leaflet halves intensity for each zoom level below maxZoom.
    maxZoom: 10,
    max: 4,
    // Give small result sets a stronger floor without flattening dense views.
    minOpacity: 0.26 + 0.25 / (1 + pointCount / 60),
    gradient: HEAT_GRADIENT,
  };
}

function weightOf(p) {
  let w = 1;
  if (weightMode.value === 'crosslist') w = 1 + 0.6 * (p.categories.length - 1);
  return w * Number(scaleInput.value);
}

// ---------- Filtering ----------
function getQuery() { return searchInput.value.trim().toLowerCase(); }

function filteredPlaces() {
  const q = getQuery(), nearKm = Number(nearKmSel.value), era = eraSel.value;
  const inSubdivision = adminFilter.predicate();
  return allPlaces.filter(p => {
    if (activeFavourites ? !activeFavourites.has(Favourites.siteId(p)) && !activeFavourites.has(p.ext_id)
      : !p.categories.some(c => selectedCats.has(c))) return false;
    if (era !== 'all' && !(p.eras || ['unclassified']).includes(era)) return false;
    if (q && !(p.name || '').toLowerCase().includes(q)) return false;
    if (nearKm && userLoc && distKm(userLoc.lat, userLoc.lng, p.lat, p.lng) > nearKm) return false;
    return inSubdivision(p);
  });
}

function preferredCategory(site) {
  return site.categories.find(category => selectedCats.has(category)) || site.categories[0];
}

function showMoreResults() {
  const list = $('siteResults');
  const fragment = document.createDocumentFragment();
  const start = list.childElementCount;
  for (const site of visibleSites.slice(start, start + RESULTS_PAGE)) {
    const category = preferredCategory(site);
    const row = document.createElement('li');
    const button = document.createElement('button');
    button.type = 'button';
    button.className = 'site-result';
    const dot = document.createElement('span');
    dot.className = 'dot';
    dot.style.background = catColors.get(category) || '#2c5649';
    dot.setAttribute('aria-hidden', 'true');
    const name = document.createElement('span');
    name.className = 'site-name';
    name.textContent = site.name || 'Unnamed site';
    const label = document.createElement('span');
    label.className = 'site-category';
    label.textContent = category;
    button.append(dot, name, label);
    button.addEventListener('click', () => {
      map.setView([site.lat, site.lng], Math.max(map.getZoom(), 13));
      if (matchMedia('(max-width: 720px)').matches) map.getContainer().parentElement.scrollIntoView();
      openDetails(site, button);
    });
    row.append(button);
    fragment.append(row);
  }
  list.append(fragment);
  $('moreResults').hidden = list.childElementCount >= visibleSites.length;
}

function fitSites() {
  if (visibleSites.length) {
    const bounds = L.latLngBounds(visibleSites.map(p => [p.lat, p.lng]));
    map.fitBounds(bounds, { padding: [36, 36], maxZoom: 14 });
  }
}

$('moreResults').addEventListener('click', showMoreResults);
$('fitSites').addEventListener('click', fitSites);

// ---------- Layer rebuild ----------
function rebuild(fit) {
  const pts = filteredPlaces();
  visibleSites = pts;

  const heatPts = pts.map(p => [p.lat, p.lng, weightOf(p)]);
  if (heatLayer) { map.removeLayer(heatLayer); heatLayer = null; }
  heatLayer = L.heatLayer(heatPts, heatOptions(heatPts.length));
  if (displayMode.value === 'heat') heatLayer.addTo(map);
  setHeatOpacity();

  cluster.clearLayers();
  cluster.addLayers(pts.map(p => {
    const mk = L.circleMarker([p.lat, p.lng], {
      renderer: canvasRenderer,
      radius: 6, weight: 1, opacity: 1, fillOpacity: 0.95,
      color: '#fff8e9',
      fillColor: catColors.get(preferredCategory(p)) || '#2c5649',
    });
    mk.on('click', () => openDetails(p));
    return mk;
  }));
  if (displayMode.value === 'markers') cluster.addTo(map);

  const query = getQuery();
  if (query) visibleSites.sort((a, b) => {
    const first = a.name || '', second = b.name || '';
    return Number(second.toLowerCase().startsWith(query)) - Number(first.toLowerCase().startsWith(query))
      || first.localeCompare(second);
  });
  else visibleSites.sort((a, b) => Number(!a.name || PIN_LABEL.test(a.name)) - Number(!b.name || PIN_LABEL.test(b.name)));
  $('siteResults').replaceChildren();
  showMoreResults();
  $('count').textContent = pts.length ? `${pts.length.toLocaleString()} matching` : 'No matching sites';
  $('fitSites').disabled = !pts.length;
  buildLegend();

  if (fit) fitSites();
  syncUrl();
}

function setHeatOpacity() {
  // One setting fades the sites themselves: pins and clusters in markers
  // mode, the heat canvas in heat mode. Pane opacity covers both.
  const opacity = visibleSites.length ? heatOpacity.value : '0';
  for (const pane of ['overlayPane', 'shadowPane', 'markerPane']) map.getPane(pane).style.opacity = opacity;
}

// ---------- Legend ----------
const legendControl = L.control({ position: 'bottomleft' });
legendControl.onAdd = function () {
  const div = L.DomUtil.create('details', 'legend');
  div.id = 'legendBox';
  L.DomEvent.disableClickPropagation(div);
  return div;
};
legendControl.addTo(map);

function buildLegend() {
  const box = $('legendBox');
  if (displayMode.value === 'heat') {
    box.innerHTML = `<summary>Density legend</summary>
      <div class="legend-bar"></div>
      <div class="legend-labels"><span>Lower</span><span>Higher</span></div>
      <div class="legend-weight">Weight: ${weightMode.options[weightMode.selectedIndex].text}</div>`;
    box.querySelector('.legend-bar').style.background = `linear-gradient(to right, ${HEAT_COLORS.join(', ')})`;
  } else {
    const shown = [...new Set(visibleSites.map(preferredCategory))].sort((a, b) => a.localeCompare(b));
    const rows = shown.slice(0, 7).map(c =>
      `<div class="cat-row"><span class="dot" style="background:${catColors.get(c)}"></span>${escapeHtml(c)}</div>`).join('');
    const more = shown.length > 7 ? `<p class="cat-count">+${shown.length - 7} more lists</p>` : '';
    box.innerHTML = `<summary>List colours</summary>${rows}${more}`;
  }
}

// ---------- Category panel ----------
function buildCatPanel() {
  const panel = $('catPanel');
  const counts = new Map();
  for (const place of allPlaces) {
    for (const category of place.categories) counts.set(category, (counts.get(category) || 0) + 1);
  }
  const rows = catNames.map(c => {
    return `<label class="cat-row"><input type="checkbox" data-cat="${escapeHtml(c)}"${selectedCats.has(c) ? ' checked' : ''}>
      <span class="dot" style="background:${catColors.get(c)}"></span>${escapeHtml(c)} <span class="cat-count">${counts.get(c).toLocaleString()}</span></label>`;
  }).join('');
  panel.innerHTML = `<div class="cat-links"><button id="catAll" type="button">Select all</button>
    <button id="catNone" type="button">Select none</button></div>${rows}`;

  panel.querySelectorAll('input[type=checkbox]').forEach(cb => {
    cb.addEventListener('change', () => {
      cb.checked ? selectedCats.add(cb.dataset.cat) : selectedCats.delete(cb.dataset.cat);
      rebuild(true);
    });
  });
  $('catAll').addEventListener('click', () => setAllCats(true));
  $('catNone').addEventListener('click', () => setAllCats(false));
}

function setAllCats(on) {
  selectedCats.clear();
  if (on) catNames.forEach(c => selectedCats.add(c));
  document.querySelectorAll('#catPanel input[type=checkbox]').forEach(cb => { cb.checked = on; });
  rebuild(true);
}

$('catToggle').addEventListener('click', () => {
  const panel = $('catPanel');
  panel.hidden = !panel.hidden;
  $('catToggle').setAttribute('aria-expanded', String(!panel.hidden));
});

// ---------- Events ----------
displayMode.addEventListener('change', () => {
  $('heatControls').hidden = displayMode.value !== 'heat';
  if (displayMode.value === 'heat') {
    map.removeLayer(cluster);
    if (heatLayer) heatLayer.addTo(map);
    setHeatOpacity();
  } else {
    if (heatLayer) map.removeLayer(heatLayer);
    cluster.addTo(map);
  }
  buildLegend();
  syncUrl();
});
weightMode.addEventListener('change', () => { if (displayMode.value === 'heat') rebuild(false); else { buildLegend(); syncUrl(); } });

function updateHeat() {
  if (!heatLayer) return;
  const pts = filteredPlaces().map(p => [p.lat, p.lng, weightOf(p)]);
  map.removeLayer(heatLayer);
  heatLayer = L.heatLayer(pts, heatOptions(pts.length));
  if (displayMode.value === 'heat') { heatLayer.addTo(map); setHeatOpacity(); }
  syncUrlSoon();
}
radiusInput.addEventListener('input', updateHeat);
blurInput.addEventListener('input', updateHeat);
scaleInput.addEventListener('input', updateHeat);
heatOpacity.addEventListener('input', () => { setHeatOpacity(); syncUrlSoon(); });
eraSel.addEventListener('change', () => rebuild(false));

let searchTimer = null;
searchInput.addEventListener('input', () => {
  clearTimeout(searchTimer);
  searchTimer = setTimeout(() => rebuild(false), 150);
});
nearKmSel.addEventListener('change', () => {
  if (nearCircle) { map.removeLayer(nearCircle); nearCircle = null; }
  const km = Number(nearKmSel.value);
  if (km && userLoc) {
    nearCircle = L.circle([userLoc.lat, userLoc.lng], { radius: km * 1000,
      color: '#1976d2', weight: 1.5, dashArray: '4 4', fillOpacity: 0.05 }).addTo(map);
  }
  rebuild(false);
});

$('locateBtn').addEventListener('click', () => {
  if (!navigator.geolocation) { alert('Geolocation is not supported by this browser.'); return; }
  $('locateBtn').disabled = true;
  navigator.geolocation.getCurrentPosition(pos => {
    userLoc = { lat: pos.coords.latitude, lng: pos.coords.longitude };
    if (userMarker) map.removeLayer(userMarker);
    userMarker = L.circleMarker([userLoc.lat, userLoc.lng], {
      radius: 8, fillColor: '#1976d2', color: '#fff', weight: 2, fillOpacity: 1
    }).bindPopup('You are here').addTo(map);
    map.setView([userLoc.lat, userLoc.lng], 8);
    $('locateBtn').disabled = false;
    nearKmSel.dispatchEvent(new Event('change'));
  }, err => {
    alert('Could not get your location: ' + err.message);
    $('locateBtn').disabled = false;
  }, { timeout: 10000 });
});

$('darkBtn').addEventListener('click', () => {
  const dark = document.body.classList.toggle('dark');
  $('darkBtn').setAttribute('aria-pressed', String(dark));
  syncUrl();
});

// ---------- Details panel (Wikipedia + Wikimedia Commons, no API key) ----------
function renderDetails(p, info) {
  let html = '';
  const mapsUrl = safeUrl(p.url), srcUrl = safeUrl(p.source_url);
  if (mapsUrl || srcUrl) {
    html += `<div style="margin:8px 0">`;
    if (mapsUrl) html += `<a href="${escapeHtml(mapsUrl)}" target="_blank" rel="noopener">Open in Google Maps ↗</a>`;
    if (srcUrl) html += `${mapsUrl ? ' · ' : ''}<a href="${escapeHtml(srcUrl)}" target="_blank" rel="noopener">${escapeHtml(p.source_label || 'Source')} ↗</a>`;
    html += `</div>`;
  }

  if (info.wiki) {
    if (info.wiki.extract) html += `<div class="wiki-extract">${escapeHtml(info.wiki.extract)}</div>`;
    const page = safeUrl(info.wiki.content_urls && info.wiki.content_urls.desktop.page);
    if (page) html += `<a href="${escapeHtml(page)}" target="_blank" rel="noopener">Read on Wikipedia ↗</a>`;
  }

  // Google Maps photos take precedence; Wikipedia/Commons fill in otherwise.
  const g = info.gphotos || [];
  if (g.length) {
    html += `<div class="legend-title" style="margin-top:14px">Photos</div><div class="photo-grid">`
      + g.map(ph =>
          `<figure class="google-photo"><a href="api/photo?ref=${encodeURIComponent(ph.ref)}&w=1600" target="_blank" rel="noopener">`
          + `<img loading="lazy" src="api/photo?ref=${encodeURIComponent(ph.ref)}&w=500" alt=""></a>`
          + '<figcaption class="photo-credit"></figcaption></figure>').join('')
      + `</div>`;
  } else if (info.photos.length) {
    const wiki_photos = info.photos
      .map(ph => ({ href: safeUrl(ph.page || ph.full), thumb: safeUrl(ph.thumb) }))
      .filter(ph => ph.href && ph.thumb);
    if (wiki_photos.length) {
      html += `<div class="legend-title" style="margin-top:14px">Photos</div><div class="photo-grid">`
        + wiki_photos.map(ph =>
            `<a href="${escapeHtml(ph.href)}" target="_blank" rel="noopener"><img loading="lazy" src="${escapeHtml(ph.thumb)}" alt=""></a>`).join('')
        + `</div><div class="photo-credit">Photos from Wikimedia Commons — click to view the file page.</div>`;
    }
  }
  if (!info.wiki && !g.length && !info.photos.length) {
    html += `<p style="color:#999">No Wikipedia article or photos found for “${escapeHtml(cleanName(p.name))}” — see the map below or the Google Maps link above.</p>`;
  }
  // Interactive Google Map of the exact spot (keyless embed). The Layers
  // button on it switches to Satellite/3D; the marker pins the place.
  html += `<div class="legend-title" style="margin-top:14px">Map view</div>`
    + `<iframe class="map-embed" loading="lazy" allowfullscreen referrerpolicy="no-referrer-when-downgrade"`
    + ` src="https://www.google.com/maps?q=${p.lat},${p.lng}&z=18&hl=en&output=embed"></iframe>`
    + `<div class="photo-credit">Interactive Google Map — use the Layers button for Satellite view.</div>`;
  $('detailsBody').innerHTML = html;
  $('detailsBody').querySelectorAll('.google-photo .photo-credit').forEach((credit, index) => {
    credit.append(SiteMedia.googlePhotoCredit(g[index].authors));
  });
}

let detailRequest = 0;
let detailsTrigger;

async function openDetails(p, trigger) {
  const request = ++detailRequest;
  detailsSiteId = Favourites.siteId(p);
  detailsTrigger = trigger;
  const panel = $('detailsPanel');
  panel.inert = false;
  panel.setAttribute('aria-hidden', 'false');
  panel.classList.add('open');
  const chips = p.categories.map(c =>
    `<span class="chip" style="background:${catColors.get(c) || '#888'}">${escapeHtml(c)}</span>`).join('');
  const note = p.note ? `<div class="popup-note">${escapeHtml(p.note)}</div>` : '';
  const selectedList = preferredCategory(p);
  const viewer = new URLSearchParams({
    list: favouritesSelect.value ? Favourites.prefix + favouritesSelect.value : selectedList, site: p.pid || p.ext_id || p.lat.toFixed(4) + ',' + p.lng.toFixed(4),
  });
  $('detailsHeading').innerHTML =
    `<h2 class="popup-name">${escapeHtml(p.name || 'Unnamed site')}</h2>${chips}${note}
     <p><a href="viewer.html?${escapeHtml(viewer.toString())}">Open in Site Viewer</a></p>`;
  $('detailsPost').replaceChildren(SitePost.button(p, selectedList));
  const save = document.createElement('button');
  save.id = 'detailsFavourite';
  save.type = 'button';
  save.textContent = 'Save to favourites';
  save.hidden = !favouritesEnabled || !detailsSiteId;
  save.addEventListener('click', () => Favourites.open(Favourites.siteId(p)));
  $('detailsPost').append(save);
  $('detailsBody').innerHTML = `<p style="color:#999">Loading details and photos…</p>`;
  if (trigger) $('detailsClose').focus({ preventScroll: true });

  const info = await loadSiteMedia(p, undefined, { includeBoth: true });
  if (request !== detailRequest) return;
  SitePost.update(p, info);
  renderDetails(p, info);
}

function closeDetails() {
  const panel = $('detailsPanel');
  if (!panel.classList.contains('open')) return;
  detailRequest++;
  panel.classList.remove('open');
  panel.setAttribute('aria-hidden', 'true');
  panel.inert = true;
  detailsTrigger?.focus({ preventScroll: true });
}

$('detailsClose').addEventListener('click', closeDetails);
document.addEventListener('keydown', e => {
  if (e.key === 'Escape' && !e.target.closest('dialog')) closeDetails();
});

// ---------- Load data ----------
const dataFile = 'processed/all.json?v=2';

// Era options come from eras.json (written by convert.py, in chronological
// order). Fall back to keys found in the data itself, and hide the filter
// entirely for old data files without eras.
function buildEraOptions(eras) {
  if (!eras.length) { eraSel.parentElement.style.display = 'none'; return; }
  eras.forEach(e => {
    const opt = document.createElement('option');
    opt.value = e.key;
    opt.textContent = e.label;
    eraSel.appendChild(opt);
  });
  if ([...eraSel.options].some(o => o.value === urlState.era)) eraSel.value = urlState.era;
}

Promise.all([
  fetch(dataFile, { cache: 'no-cache' }).then(r => {
    if (!r.ok) throw new Error(`HTTP ${r.status}`);
    return r.json();
  }),
  fetch('processed/eras.json').then(r => r.ok ? r.json() : []).catch(() => []),
])
  .then(([data, eras]) => {
    allPlaces = data.filter(p => Number.isFinite(p.lat) && Number.isFinite(p.lng));
    for (const site of allPlaces) site.categories = (site.categories || []).filter(Favourites.isPublicList);
    catNames = [...new Set(allPlaces.flatMap(p => p.categories))].sort((a, b) => a.localeCompare(b));
    catNames.forEach((c, i) => catColors.set(c, catColor(i)));

    // URL state: restore categories, search, era and control values.
    // Bulk OSM categories are default-off — they add tens of thousands of
    // markers; enable them from the category panel when needed.
    const nonBulk = catNames.filter(c => !c.startsWith('osm '));
    defaultCats = new Set(nonBulk.length ? nonBulk : catNames);
    const wanted = urlState.cats ? catNames.filter(c => urlState.cats.has(c)) : [...defaultCats];
    wanted.forEach(c => selectedCats.add(c));
    searchInput.value = urlState.q;
    if (['markers', 'heat'].includes(urlState.mode)) displayMode.value = urlState.mode;
    $('heatControls').hidden = displayMode.value !== 'heat';
    if (['uniform', 'crosslist'].includes(urlState.weight)) weightMode.value = urlState.weight;
    [['r', radiusInput], ['b', blurInput], ['s', scaleInput], ['o', heatOpacity]].forEach(([k, el]) => {
      if (urlState.sliders[k] !== null && !isNaN(Number(urlState.sliders[k]))) el.value = urlState.sliders[k];
    });
    if (!eras.length) {
      const keys = [...new Set(allPlaces.flatMap(p => p.eras || []))];
      eras = keys.map(k => ({ key: k, label: k }));
    }
    buildEraOptions(eras);

    buildCatPanel();
    rebuild(false);
  })
  .catch(err => {
    console.error('Failed to load data file', dataFile, err);
    $('count').textContent = 'Could not load the site list.';
  });


function refreshFavouriteFilter(fit) {
  const chosen = favouriteLists.find(item => item.id === favouritesSelect.value);
  activeFavourites = chosen ? new Set(chosen.siteIds) : null;
  if (catNames.length) rebuild(fit);
}

Favourites.subscribe(state => {
  favouritesEnabled = state.available;
  const save = $('detailsFavourite');
  if (save) save.hidden = !favouritesEnabled || !detailsSiteId;
  if (state.lists === favouriteLists) return;
  const previous = favouritesSelect.value;
  favouriteLists = state.lists;
  favouritesSelect.replaceChildren(new Option('All public sites', ''),
    ...favouriteLists.map(item => new Option(item.name, item.id)));
  const requested = favouriteLists.find(item => item.id === (previous || urlState.favourites));
  favouritesSelect.value = requested?.id || '';
  if (requested) urlState.favourites = null;
  $('favourites-filter').hidden = !favouriteLists.length;
  if (previous || requested) refreshFavouriteFilter(false);
});
favouritesSelect.addEventListener('change', () => {
  urlState.favourites = null;
  refreshFavouriteFilter(true);
});
