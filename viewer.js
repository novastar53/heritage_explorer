'use strict';

const byId = id => document.getElementById(id);
const list = byId('list');
const randomize = byId('randomize');
const previous = byId('previous');
const next = byId('next');
const viewer = byId('site');
const status = byId('status');
const retry = byId('retry');
const sitesByList = new Map();
const collator = new Intl.Collator(undefined, { numeric: true, sensitivity: 'base' });
let eraLabels = new Map();
let deck = [];
let position = 0;
let mediaController;
let gallery = [];
let photoPosition = 0;
const satelliteZoom = '21';

async function getJson(path) {
  const response = await fetch(path);
  if (!response.ok) throw new Error('Could not load ' + path);
  return response.json();
}

function displayName(site) {
  return site.name?.trim() || 'Unnamed site';
}

function makeLink(label, href) {
  if (!href) return null;
  const a = document.createElement('a');
  a.textContent = label;
  a.href = href;
  a.target = '_blank';
  a.rel = 'noopener noreferrer';
  return a;
}

function safeUrl(url) {
  const value = (url || '').trim();
  return /^https?:\/\//i.test(value) ? value : '';
}

function coordinate(value, positive, negative) {
  return Math.abs(value).toFixed(5) + '° ' + (value < 0 ? negative : positive);
}

function renderAddress(address) {
  byId('address').textContent = address;
  byId('address-details').hidden = !address;
  if (address) byId('details').hidden = false;
}

function renderDetails(site, hasPoint) {
  renderAddress('');
  const fields = byId('facts');
  fields.replaceChildren();
  function field(label, value) {
    if (!value) return;
    const name = document.createElement('dt');
    const body = document.createElement('dd');
    name.textContent = label;
    body.textContent = value;
    const row = document.createElement('div');
    row.append(name, body);
    fields.append(row);
  }

  const eras = (site.eras || []).filter(era => era !== 'unclassified')
    .map(era => eraLabels.get(era) || era.replaceAll('-', ' '));
  field('Era tags', eras.join(' · '));
  field('Notes', site.note);
  field('Source tags', site.tags);
  field('Lists', (site.categories || []).join(' · '));
  byId('details').hidden = !fields.childElementCount;

  const links = byId('site-links');
  links.replaceChildren();
  if (hasPoint) {
    const view = '17/' + site.lat.toFixed(6) + ',' + site.lng.toFixed(6);
    const state = new URLSearchParams({ cats: list.value, v: view });
    if (site.name?.trim()) state.set('q', site.name.trim());
    links.append(makeLink('Show in Explorer', 'explorer.html#' + state));
  }
  const satelliteUrl = hasPoint
    ? 'https://www.google.com/maps/@?' + new URLSearchParams({
      api: '1', map_action: 'map', center: site.lat + ',' + site.lng, zoom: satelliteZoom, basemap: 'satellite',
    })
    : '';
  const locationLink = makeLink(satelliteUrl ? 'Open satellite view in Google Maps' : 'Open in Google Maps',
    satelliteUrl || safeUrl(site.url));
  const sourceLink = makeLink(site.source_label ? 'Source · ' + site.source_label : 'Open source',
    safeUrl(site.source_url));
  if (locationLink) links.append(locationLink);
  if (sourceLink) links.append(sourceLink);
}

function renderMap(site, hasPoint) {
  const frame = byId('site-map');
  frame.hidden = !hasPoint;
  byId('map-status').hidden = hasPoint;
  byId('map-status').textContent = hasPoint ? '' : 'No coordinates recorded.';
  byId('coordinates').textContent = hasPoint
    ? coordinate(site.lat, 'N', 'S') + ', ' + coordinate(site.lng, 'E', 'W')
    : '';
  if (!hasPoint) {
    frame.removeAttribute('src');
    return;
  }

  frame.title = 'Google Maps satellite view of ' + displayName(site);
  const point = site.lat + ',' + site.lng;
  // Use the same keyless Google Maps embed as the Explorer's details panel.
  const embed = 'https://www.google.com/maps?' + new URLSearchParams({
    q: point, ll: point, t: 'k', z: satelliteZoom, output: 'embed',
  });
  if (frame.getAttribute('src') !== embed) frame.src = embed;
}

function showPhoto() {
  const photo = gallery[photoPosition];
  const stage = byId('photo-stage');
  const galleryPanel = byId('photo-gallery');
  const photoStatus = byId('photo-status');
  stage.replaceChildren();
  galleryPanel.hidden = !photo;
  photoStatus.hidden = !!photo;
  byId('visuals').dataset.photos = photo ? 'available' : 'unavailable';
  if (!photo) {
    photoStatus.textContent = 'No sourced photos available for this site.';
    return;
  }

  const anchor = makeLink('Open photo source', photo.page || photo.full);
  anchor.className = 'photo';
  const img = document.createElement('img');
  img.alt = photo.name;
  img.addEventListener('error', () => {
    if (!stage.contains(img)) return;
    gallery.splice(photoPosition, 1);
    photoPosition = Math.max(0, Math.min(photoPosition, gallery.length - 1));
    showPhoto();
  });
  img.src = photo.thumb;
  anchor.replaceChildren(img);
  stage.append(anchor);
  byId('gallery-controls').hidden = gallery.length < 2;
  byId('photo-previous').disabled = photoPosition === 0;
  byId('photo-next').disabled = photoPosition === gallery.length - 1;
  byId('photo-position').textContent = (photoPosition + 1) + ' of ' + gallery.length;

  const credit = byId('photo-credit');
  credit.replaceChildren();
  if (photo.google) {
    credit.append(SiteMedia.googlePhotoCredit(photo.authors));
    if (photo.nearby) {
      const { name, distance_m, source_url } = photo.nearby;
      const label = name + ' (' + distance_m.toLocaleString() + ' m away)';
      credit.append(' · Nearby spot · ', makeLink(label, safeUrl(source_url)) || label);
    }
  } else {
    if (photo.artist) credit.append(photo.artist + ' · ');
    credit.append(makeLink(photo.license || 'Photo source', photo.page || photo.full));
  }
}

function movePhoto(delta) {
  const target = photoPosition + delta;
  if (target >= 0 && target < gallery.length) {
    photoPosition = target;
    showPhoto();
  }
}

async function renderMedia(site) {
  const controller = new AbortController();
  mediaController = controller;
  const background = byId('background');
  background.hidden = true;
  byId('visuals').dataset.photos = 'loading';
  byId('photo-gallery').hidden = true;
  byId('photo-stage').replaceChildren();
  const photoStatus = byId('photo-status');
  photoStatus.hidden = false;
  photoStatus.textContent = 'Looking for photos…';
  gallery = [];
  photoPosition = 0;
  try {
    const info = await SiteMedia.loadSiteMedia(site, controller.signal, {
      includeBoth: true, includeAddress: true, includeNearby: true,
    });
    if (controller.signal.aborted) return;
    renderAddress(info.address);
    if (info.wiki?.extract) {
      byId('summary').textContent = info.wiki.extract;
      const article = makeLink('Read on Wikipedia', safeUrl(info.wiki.content_urls?.desktop?.page));
      byId('summary-source').replaceChildren(...(article ? [article] : []));
      background.hidden = false;
    }

    const google = info.gphotos.map((photo, index) => ({
      name: (info.nearby?.name || displayName(site)) + ' · Google Maps photo ' + (index + 1),
      google: true, authors: photo.authors, nearby: info.nearby,
      thumb: 'api/photo?ref=' + encodeURIComponent(photo.ref) + '&w=650',
      full: 'api/photo?ref=' + encodeURIComponent(photo.ref) + '&w=1600',
    }));
    const wiki = info.photos.map(photo => ({
      name: photo.name || displayName(site), thumb: safeUrl(photo.thumb),
      full: safeUrl(photo.full), page: safeUrl(photo.page), artist: photo.artist, license: photo.license,
    })).filter(photo => photo.thumb && (photo.page || photo.full));
    gallery = [...google, ...wiki];
    showPhoto();
  } catch (error) {
    if (!controller.signal.aborted) {
      console.error(error);
      byId('visuals').dataset.photos = 'unavailable';
      photoStatus.textContent = 'Photos could not be loaded.';
    }
  }
}

function showSite() {
  mediaController?.abort();
  const site = deck[position];
  viewer.hidden = byId('counter').hidden = !site;
  status.hidden = !!site;
  previous.disabled = position === 0;
  next.disabled = position >= deck.length - 1;
  randomize.disabled = deck.length < 2;
  if (!site) {
    status.textContent = list.value ? 'This list has no mapped sites yet.' : 'There are no heritage lists to browse.';
    return;
  }

  byId('site-name').textContent = displayName(site);
  byId('progress').max = deck.length;
  byId('progress').value = position + 1;
  byId('position').textContent = (position + 1).toLocaleString() + ' of ' + deck.length.toLocaleString();
  const hasPoint = Number.isFinite(site.lat) && Number.isFinite(site.lng);
  renderDetails(site, hasPoint);
  renderMap(site, hasPoint);
  renderMedia(site);
}

function selectList() {
  deck = [...(sitesByList.get(list.value) || [])];
  position = 0;
  const url = new URL(window.location.href);
  if (list.value) url.searchParams.set('list', list.value);
  history.replaceState(null, '', url);
  showSite();
}

function move(delta) {
  const target = position + delta;
  if (target < 0 || target >= deck.length) return;
  position = target;
  showSite();
}

function shuffle() {
  if (deck.length < 2) return;
  const current = deck[position];
  for (let i = deck.length - 1; i > 0; i--) {
    const j = Math.floor(Math.random() * (i + 1));
    [deck[i], deck[j]] = [deck[j], deck[i]];
  }
  if (deck[0] === current) {
    const j = 1 + Math.floor(Math.random() * (deck.length - 1));
    [deck[0], deck[j]] = [deck[j], deck[0]];
  }
  position = 0;
  showSite();
}

function buildLists(places, curated) {
  sitesByList.clear();
  for (const name of curated) sitesByList.set(name, []);
  places.sort((a, b) => collator.compare(displayName(a), displayName(b)));
  for (const site of places) {
    for (const name of new Set(site.categories || [])) {
      if (!sitesByList.has(name)) sitesByList.set(name, []);
      sitesByList.get(name).push(site);
    }
  }

  list.replaceChildren();
  const curatedNames = new Set(curated);
  for (const [label, names] of [
    ['Curated lists', curated],
    ['Source lists', [...sitesByList.keys()].filter(name => !curatedNames.has(name))],
  ]) {
    if (!names.length) continue;
    const group = document.createElement('optgroup');
    group.label = label;
    for (const name of names.sort(collator.compare)) {
      const count = sitesByList.get(name).length.toLocaleString();
      group.append(new Option(name + ' (' + count + ')', name));
    }
    list.append(group);
  }
}

async function load() {
  status.hidden = false;
  status.textContent = 'Loading heritage sites…';
  retry.hidden = true;
  try {
    const [places, curated, eras] = await Promise.all([
      getJson('processed/all.json'),
      getJson('processed/lists.json').catch(() => []),
      getJson('processed/eras.json').catch(() => []),
    ]);
    eraLabels = new Map(eras.map(era => [era.key, era.label]));
    buildLists(places, curated);
    const requested = new URLSearchParams(window.location.search).get('list');
    if (sitesByList.has(requested)) {
      list.value = requested;
    } else if (sitesByList.get('favourite stepwells')?.length) {
      list.value = 'favourite stepwells';
    } else {
      const firstAvailable = [...list.options].findIndex(option => sitesByList.get(option.value).length);
      list.selectedIndex = Math.max(0, firstAvailable);
    }
    list.disabled = !list.options.length;
    selectList();
  } catch (error) {
    console.error(error);
    status.textContent = 'Could not load the heritage lists.';
    retry.hidden = false;
  }
}

list.addEventListener('change', selectList);
previous.addEventListener('click', () => move(-1));
next.addEventListener('click', () => move(1));
randomize.addEventListener('click', shuffle);
byId('photo-previous').addEventListener('click', () => movePhoto(-1));
byId('photo-next').addEventListener('click', () => movePhoto(1));
retry.addEventListener('click', load);
document.addEventListener('keydown', event => {
  if (event.altKey || event.ctrlKey || event.metaKey || event.shiftKey) return;
  if (event.target instanceof Element && event.target.closest('select, input, textarea, a, [contenteditable], #photo-gallery')) return;
  if ((event.key === 'ArrowLeft' || event.key === 'ArrowRight') && deck.length > 1) {
    event.preventDefault();
    move(event.key === 'ArrowLeft' ? -1 : 1);
  }
});
load();
