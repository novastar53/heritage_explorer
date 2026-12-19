'use strict';

// ---------- Map setup ----------
const map = L.map('map', { zoomControl: false, maxZoom: 19, zoomSnap: 0.25, zoomDelta: 0.5 }).setView([22.6, 79], 5);
L.control.zoom({ position: 'bottomright' }).addTo(map);
L.control.scale({ imperial: false }).addTo(map);
new ResizeObserver(() => map.invalidateSize({ pan: false })).observe(map.getContainer());
for (const [name, order] of Object.entries({
  xatraShapes: 310, timelineShapes: 315, adminHighlight: 320, riversPane: 330, xatraLabels: 340, timelineLabels: 342,
})) {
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
let timeline = null;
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
const { distKm, loadSiteMedia } = SiteMedia;
function catColor(i) { return `hsl(${Math.round((i * 137.508 + 27) % 360)}, 54%, 39%)`; }

const HEAT_COLORS = ['#b66cff', '#aa4cff', '#d446c5', '#ff596f', '#ff9a43', '#ffe278'];
const HEAT_GRADIENT = Object.fromEntries(HEAT_COLORS.map((color, index) => [index / (HEAT_COLORS.length - 1), color]));

// ---------- State ----------
let catalog;
let includeOutside = false;
let rebuildRequest = 0;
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
const searchScope = $('searchScope'), browseResults = $('browseResults');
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
  const rawYear = p.get('year');
  const parsedYear = rawYear !== null && rawYear.trim() !== '' ? Number(rawYear) : null;
  return {
    cats: p.has('cats') ? new Set(p.get('cats').split(',').filter(Boolean)) : null,
    q: p.get('q') || '', outside: p.get('outside') === '1',
    era: p.get('era') || 'all',
    year: Number.isInteger(parsedYear) ? parsedYear : null,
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
includeOutside = urlState.outside;
const returnContext = Catalogue.savedResults(new URLSearchParams(location.search).get('results'));
if (returnContext?.near) {
  userLoc = returnContext.near.point;
  nearKmSel.value = returnContext.near.radius;
}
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
  for (const pane of ['xatraShapes', 'xatraLabels', 'timelineShapes', 'timelineLabels', 'riversPane', 'adminHighlight']) {
    map.getPane(pane).style.opacity = mapOpacityInput.value;
  }
}
applyMapOpacity();

function showTiles() {
  const requested = basemapSelect.value;
  // The timeline draws over the default physical map, never over another Xatra layer.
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
  if (key === 'timeline') {
    await timeline?.setEnabled(true);
    return;
  }
  timeline?.setEnabled(false);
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
  basemapSelect.value = basemaps.has(urlState.basemap) || xatraBasemaps.has(urlState.basemap)
    ? urlState.basemap
    : urlState.year !== null ? 'timeline' : defaultBasemap;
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
map.on('moveend', () => { xatraLayer?.updateLabels(map); timeline?.updateLabels(); });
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
  if (q && includeOutside) p.set('outside', '1');
  if (eraSel.value !== 'all') p.set('era', eraSel.value);
  if (timeline?.enabled) p.set('year', String(timeline.year));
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
function matchesFilters(site, inSubdivision, nearKm, era) {
  if (activeFavourites
    ? !activeFavourites.has(site.identity || Favourites.siteId(site)) && !activeFavourites.has(site.ext_id)
    : !site.categories.some(category => selectedCats.has(category))) return false;
  if (era !== 'all' && !(site.eras || ['unclassified']).includes(era)) return false;
  if (nearKm && userLoc && distKm(userLoc.lat, userLoc.lng, site.lat, site.lng) > nearKm) return false;
  return inSubdivision(site);
}

function haveCoordinates(site) {
  return Number.isFinite(site.lat) && Number.isFinite(site.lng);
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
    label.textContent = Catalogue.label(category);
    if (site.preview) {
      const recorded = site.address || (site.note && site.note.length <= 65 ? site.note : '');
      const parts = [recorded, site.area].filter(Boolean).join(', ').split(/,\s*/);
      const location = [...new Map(parts.filter(Boolean).map(part => [part.toLowerCase(), part])).values()].join(', ');
      if (location) label.textContent += ' · ' + location;
    }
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
searchScope.addEventListener('click', () => {
  includeOutside = !includeOutside;
  rebuild(includeOutside);
});
browseResults.addEventListener('click', () => {
  syncUrl();
  try {
    const key = Catalogue.saveResults({
      revision: catalog.revision, hash: location.hash,
      indices: visibleSites.map(site => site._id),
      packs: [...new Set(visibleSites.map(site => site._pack))],
      near: userLoc && nearKmSel.value !== '0' ? { point: userLoc, radius: nearKmSel.value } : null,
    });
    location.href = 'viewer.html?' + new URLSearchParams({ results: key });
  } catch {
    $('count').textContent = 'Could not open these results. Check browser storage and try again.';
  }
});

// ---------- Layer rebuild ----------
async function rebuild(fit) {
  if (!catalog) return;
  const turn = ++rebuildRequest;
  const query = searchInput.value.trim();
  const searching = Boolean(Catalogue.normalize(query));
  browseResults.disabled = true;
  searchScope.disabled = true;
  $('count').textContent = searching ? 'Searching…' : 'Loading sites…';
  let pts;
  try {
    const sites = searching ? await Catalogue.search(query)
      : activeFavourites ? await Catalogue.byIdentity(activeFavourites) : await Catalogue.forLists(selectedCats);
    if (turn !== rebuildRequest) return;
    const mapped = sites.filter(haveCoordinates);
    const inSubdivision = adminFilter.predicate();
    const nearKm = Number(nearKmSel.value), era = eraSel.value;
    const filtered = mapped.filter(site => matchesFilters(site, inSubdivision, nearKm, era));
    const outside = mapped.length - filtered.length;
    searchScope.hidden = !searching || (!includeOutside && !outside);
    searchScope.disabled = false;
    searchScope.textContent = includeOutside ? 'Use map filters' : 'Include ' + outside.toLocaleString() + ' outside filters';
    pts = searching && includeOutside ? mapped : filtered;
  } catch (error) {
    if (turn === rebuildRequest) {
      console.error(error);
      $('count').textContent = 'Could not load sites. Try changing a filter or refreshing.';
    }
    return;
  }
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

  if (!searching) visibleSites.sort((a, b) => Number(!a.name || PIN_LABEL.test(a.name))
    - Number(!b.name || PIN_LABEL.test(b.name)) || a._id - b._id);
  $('siteResults').replaceChildren();
  showMoreResults();
  $('count').textContent = pts.length ? `${pts.length.toLocaleString()} matching` : 'No matching sites';
  $('fitSites').disabled = browseResults.disabled = !pts.length;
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
      `<div class="cat-row"><span class="dot" style="background:${catColors.get(c)}"></span>${escapeHtml(Catalogue.label(c))}</div>`).join('');
    const more = shown.length > 7 ? `<p class="cat-count">+${shown.length - 7} more lists</p>` : '';
    box.innerHTML = `<summary>List colours</summary>${rows}${more}`;
  }
}

// ---------- Category panel ----------
function buildCatPanel() {
  const panel = $('catPanel');
  const groups = ['Curated collections', 'Public datasets'].map(group => {
    const items = catalog.lists.filter(item => item.group === group && item.key && item.mapped)
      .sort((a, b) => a.label.localeCompare(b.label));
    if (!items.length) return '';
    const rows = items.map(({ key, label, mapped }) =>
      `<label class="cat-row"><input type="checkbox" data-cat="${escapeHtml(key)}"${selectedCats.has(key) ? ' checked' : ''}>
      <span class="dot" style="background:${catColors.get(key)}"></span>${escapeHtml(label)} <span class="cat-count">${mapped.toLocaleString()}</span></label>`).join('');
    return `<fieldset class="category-group"><legend>${group}</legend>${rows}</fieldset>`;
  }).join('');
  panel.innerHTML = `<div class="cat-links"><button id="catAll" type="button">Select all</button>
    <button id="catNone" type="button">Select none</button></div>${groups}`;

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
  const pts = visibleSites.map(p => [p.lat, p.lng, weightOf(p)]);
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
  rebuildRequest++;
  browseResults.disabled = searchScope.disabled = true;
  includeOutside = false;
  searchTimer = setTimeout(() => rebuild(false), 150);
});
function updateNearCircle() {
  if (nearCircle) { map.removeLayer(nearCircle); nearCircle = null; }
  const km = Number(nearKmSel.value);
  if (km && userLoc) {
    nearCircle = L.circle([userLoc.lat, userLoc.lng], { radius: km * 1000,
      color: '#1976d2', weight: 1.5, dashArray: '4 4', fillOpacity: 0.05 }).addTo(map);
  }
}
nearKmSel.addEventListener('change', () => {
  updateNearCircle();
  rebuild(false);
});
updateNearCircle();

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

// ---------- Site details ----------
function renderDetails(p, info, photos) {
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

  const body = $('detailsBody');
  body.innerHTML = html;
  const title = document.createElement('h3');
  title.className = 'legend-title sidebar-photos-title';
  title.textContent = 'Photos';
  const grid = document.createElement('div');
  grid.className = 'photo-grid';
  const empty = document.createElement('p');
  empty.className = 'photo-credit';
  empty.textContent = 'No sourced photos available for this site.';
  empty.hidden = Boolean(photos.length);
  body.append(title, grid, empty);
  // Photo URLs come from external APIs: keep the https?/local-proxy allowlist
  // even though loadSiteMedia already filters, so a future caller can't slip
  // a javascript: URL into href/src.
  const photoUrl = u => safeUrl(u) || (String(u || '').startsWith('api/photo?') ? u : null);
  for (const photo of photos) {
    const thumb = photoUrl(photo.thumb);
    if (!thumb) continue;
    const figure = document.createElement('figure');
    const link = document.createElement('a');
    link.href = photoUrl(photo.page || photo.full) || thumb;
    link.target = '_blank';
    link.rel = 'noopener noreferrer';
    const image = document.createElement('img');
    image.loading = 'lazy';
    image.alt = photo.name;
    image.addEventListener('error', () => {
      figure.remove();
      empty.hidden = Boolean(grid.childElementCount);
    }, { once: true });
    image.src = thumb;
    const credit = document.createElement('figcaption');
    credit.className = 'photo-credit';
    credit.append(SiteMedia.photoCredit(photo));
    link.append(image);
    figure.append(link, credit);
    grid.append(figure);
  }
}

function setDetailsMap(site) {
  const frame = $('detailsMapFrame');
  const embed = site ? SiteMedia.satelliteMapUrl(site, true) : '';
  $('detailsMap').hidden = !embed;
  if (embed) {
    frame.title = 'Google Maps satellite view of ' + (site.name || 'Unnamed site');
    frame.src = embed;
  } else {
    frame.removeAttribute('src');
  }
}

let detailRequest = 0;
let detailsTrigger;
let detailsMediaController;

async function openDetails(p, trigger) {
  const request = ++detailRequest;
  detailsMediaController?.abort();
  setDetailsMap(p);
  detailsSiteId = '';
  detailsTrigger = trigger;
  const panel = $('detailsPanel');
  panel.inert = false;
  panel.setAttribute('aria-hidden', 'false');
  panel.classList.add('open');
  panel.scrollTop = 0;
  $('detailsHeading').textContent = p.name || 'Unnamed site';
  $('detailsPost').replaceChildren();
  $('detailsNearby').replaceChildren();
  $('detailsBody').textContent = 'Loading details and photos…';
  if (trigger) $('detailsClose').focus({ preventScroll: true });
  try {
    p = await Catalogue.fullSite(p);
  } catch {
    if (request === detailRequest) $('detailsBody').textContent = 'Could not load site details. Open the site again to retry.';
    return;
  }
  if (request !== detailRequest) return;
  detailsSiteId = Favourites.siteId(p);
  const chips = p.categories.map(c =>
    `<span class="chip" style="background:${catColors.get(c) || '#888'}">${escapeHtml(Catalogue.label(c))}</span>`).join('');
  const note = p.note ? `<div class="popup-note">${escapeHtml(p.note)}</div>` : '';
  const selectedList = preferredCategory(p);
  const ownList = favouritesSelect.value && (activeFavourites?.has(detailsSiteId) || activeFavourites?.has(p.ext_id));
  const viewer = Catalogue.siteHref(p, ownList ? Favourites.prefix + favouritesSelect.value : selectedList);
  $('detailsHeading').innerHTML =
    `<h2 class="popup-name">${escapeHtml(p.name || 'Unnamed site')}</h2>${chips}${note}
     <p><a href="${escapeHtml(viewer)}">Open in Site Viewer</a></p>`;
  Catalogue.nearbyPanel($('detailsNearby'), p);
  $('detailsPost').replaceChildren(SitePost.button(p, selectedList));
  const save = document.createElement('button');
  save.id = 'detailsFavourite';
  save.type = 'button';
  save.textContent = 'Save to favourites';
  save.hidden = !favouritesEnabled || !detailsSiteId;
  save.addEventListener('click', () => Favourites.open(Favourites.siteId(p)));
  $('detailsPost').append(save);
  const controller = new AbortController();
  detailsMediaController = controller;
  try {
    const info = await loadSiteMedia(p, controller.signal, { includeBoth: true, includeNearby: true });
    if (request !== detailRequest) return;
    const photos = SiteMedia.galleryPhotos(p, info);
    SitePost.update(p, info, photos);
    renderDetails(p, info, photos);
  } catch (error) {
    if (request !== detailRequest) return;
    console.error('Could not load site photos', error);
    $('detailsBody').textContent = 'Could not load site photos. Open the site again to retry.';
  }
}

function closeDetails() {
  const panel = $('detailsPanel');
  if (!panel.classList.contains('open')) return;
  detailRequest++;
  detailsMediaController?.abort();
  setDetailsMap();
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

timeline = XatraTimeline.create({
  map,
  escapeHtml,
  initialYear: urlState.year ?? -600,
  onChange({ enabled, era }) {
    if (enabled && era !== 'all' && eraSel.value !== era && [...eraSel.options].some(o => o.value === era)) {
      eraSel.value = era;
      rebuild(false);
    }
    syncUrl();
  },
  onClose() {
    basemapSelect.value = defaultBasemap;
    showBasemap();
    syncUrl();
  },
});

Catalogue.manifest()
  .then(data => {
    catalog = data;
    catNames = data.lists.filter(item => item.key && item.mapped).map(item => item.key);
    catNames.forEach((name, i) => catColors.set(name, catColor(i)));
    defaultCats = new Set(data.lists.filter(item => item.mapped && item.default).map(item => item.key));
    const wanted = urlState.cats ? catNames.filter(c => urlState.cats.has(c)) : [...defaultCats];
    wanted.forEach(c => selectedCats.add(c));
    searchInput.value = urlState.q;
    if (['markers', 'heat'].includes(urlState.mode)) displayMode.value = urlState.mode;
    $('heatControls').hidden = displayMode.value !== 'heat';
    if (['uniform', 'crosslist'].includes(urlState.weight)) weightMode.value = urlState.weight;
    [['r', radiusInput], ['b', blurInput], ['s', scaleInput], ['o', heatOpacity]].forEach(([k, el]) => {
      if (urlState.sliders[k] !== null && !isNaN(Number(urlState.sliders[k]))) el.value = urlState.sliders[k];
    });
    buildEraOptions(data.eras);
    // Re-apply the timeline's era filter now that era options exist.
    if (timeline.enabled) timeline.setYear(timeline.year);

    buildCatPanel();
    rebuild(false);
  })
  .catch(err => {
    console.error('Failed to load the site catalogue', err);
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
