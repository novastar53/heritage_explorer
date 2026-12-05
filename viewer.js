'use strict';

const byId = id => document.getElementById(id);
const list = byId('list');
const randomize = byId('randomize');
const previous = byId('previous');
const next = byId('next');
const viewer = byId('site');
const status = byId('status');
const retry = byId('retry');
const listEditor = byId('list-editor');
const listFilter = byId('list-filter');
const listOptions = byId('list-options');
const saveLists = byId('save-lists');
const unlisted = ':unlisted';
const sitesByList = new Map();
const collator = new Intl.Collator(undefined, { numeric: true, sensitivity: 'base' });
let places = [];
let favouritesState = { available: false, lists: [] };
const initialList = new URLSearchParams(location.search).get('list');
let pendingPrivateList = initialList?.startsWith(Favourites.prefix) ? initialList : null;
let sitesById = new Map();
let curatedLists = [];
let editableLists;
let listChoices = [];
let savingLists = false;
let eraLabels = new Map();
let deck = [];
let position = 0;
let mediaController;
let gallery = [];
let photoPosition = 0;
const satelliteZoom = '21';

async function getJson(path) {
  const response = await fetch(path, { cache: 'no-cache' });
  if (!response.ok) throw new Error('Could not load ' + path);
  return response.json();
}

function displayName(site) {
  return site.name?.trim() || (site.google_place_id && site.lat == null ? 'Google Maps link' : 'Unnamed site');
}

function siteIdentifier(site) {
  return Favourites.siteId(site);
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
  byId('details').hidden = !fields.childElementCount && byId('address-details').hidden;

  const links = byId('site-links');
  links.replaceChildren();
  if (hasPoint && site.categories?.length) {
    const view = '17/' + site.lat.toFixed(6) + ',' + site.lng.toFixed(6);
    const state = new URLSearchParams({ v: view });
    if (list.value.startsWith(Favourites.prefix)) state.set('favourites', list.value.slice(Favourites.prefix.length));
    else state.set('cats', list.value);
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

function renderLists(site) {
  const identity = siteIdentifier(site);
  const saved = favouritesState.lists.filter(list => list.siteIds.includes(identity) || list.siteIds.includes(site.ext_id));
  const names = [...new Set([...(site.categories || []), ...saved.map(list => list.name)])];
  byId('site-lists').replaceChildren(...names.map(name => {
    const item = document.createElement('li');
    item.textContent = name;
    return item;
  }));
  byId('no-site-lists').hidden = Boolean(names.length);
  byId('edit-lists').hidden = !editableLists;
}

function chooseLists() {
  const site = deck[position];
  const existing = new Set(site.categories || []);
  const names = [...new Set([...existing, ...editableLists])];
  names.sort((a, b) => Number(existing.has(b)) - Number(existing.has(a)) || collator.compare(a, b));
  listChoices = names.map(name => {
    const row = document.createElement('label');
    row.className = 'list-option';
    const box = document.createElement('input');
    box.type = 'checkbox';
    box.value = name;
    box.checked = box.defaultChecked = existing.has(name);
    row.append(box, document.createTextNode(name));
    return { row, box };
  });
  listOptions.replaceChildren(...listChoices.map(({row}) => row));
  listOptions.scrollTop = 0;
  byId('list-editor-site').textContent = displayName(site);
  byId('list-edit-error').textContent = '';
  listFilter.value = '';
  filterLists();
  saveLists.disabled = true;
  listEditor.showModal();
}

function filterLists() {
  const query = listFilter.value.trim().toLowerCase();
  let matches = 0;
  for (const {row, box} of listChoices) {
    row.hidden = !box.value.toLowerCase().includes(query);
    if (!row.hidden) matches += 1;
  }
  byId('list-no-matches').hidden = matches > 0;
}

async function saveMemberships(event) {
  event.preventDefault();
  if (savingLists || saveLists.disabled) return;
  const site = deck[position];
  const changed = listChoices.map(({box}) => box).filter(box => box.defaultChecked !== box.checked);
  const add = changed.filter(box => box.checked).map(box => box.value);
  const remove = changed.filter(box => !box.checked).map(box => box.value);
  const { pid, ext_id, lat, lng, google_place_id } = site;
  savingLists = true;
  saveLists.disabled = true;
  byId('cancel-list-edit').disabled = true;
  listOptions.inert = true;
  saveLists.textContent = 'Saving…';
  byId('list-edit-error').textContent = '';
  try {
    const response = await fetch('api/site-lists', {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({ site: { pid, ext_id, lat, lng, ...(lat == null && { google_place_id }) }, add, remove }),
    });
    const result = await response.json().catch(() => null);
    if (!response.ok || !result) throw new Error(result?.error || 'Unable to save list changes.');
    const currentList = list.value;
    site.categories = result.categories;
    site.eras = result.eras;
    buildLists();
    const sameList = site.categories.includes(currentList) || (currentList === unlisted && !site.categories.length);
    list.value = sameList ? currentList : (site.categories[0] || unlisted);
    listEditor.close();
    if (sameList) showSite(false);
    else selectList(site);
    byId('lists-status').textContent = 'List memberships saved.';
  } catch (error) {
    byId('list-edit-error').textContent = error.message || 'Unable to save list changes.';
  } finally {
    savingLists = false;
    saveLists.disabled = false;
    byId('cancel-list-edit').disabled = false;
    listOptions.inert = false;
    saveLists.textContent = 'Save lists';
  }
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
    gallery = SiteMedia.galleryPhotos(site, info);
    SitePost.update(site, info, gallery);
    renderAddress(info.address);
    if (info.wiki?.extract) {
      byId('summary').textContent = info.wiki.extract;
      const article = makeLink('Read on Wikipedia', safeUrl(info.wiki.content_urls?.desktop?.page));
      byId('summary-source').replaceChildren(...(article ? [article] : []));
      background.hidden = false;
    }

    showPhoto();
  } catch (error) {
    if (!controller.signal.aborted) {
      console.error(error);
      SitePost.update(site, { photos: [] });
      byId('visuals').dataset.photos = 'unavailable';
      photoStatus.textContent = 'Photos could not be loaded.';
    }
  }
}

function syncSiteUrl(site) {
  const url = new URL(window.location.href);
  if (pendingPrivateList) return;
  if (list.value) url.searchParams.set('list', list.value);
  else url.searchParams.delete('list');
  const id = site && siteIdentifier(site);
  if (id) url.searchParams.set('site', id);
  else url.searchParams.delete('site');
  if (url.href !== window.location.href) history.replaceState(null, '', url);
}

function showSite(refreshMedia = true) {
  if (refreshMedia) mediaController?.abort();
  const site = deck[position];
  syncSiteUrl(site);
  viewer.hidden = byId('counter').hidden = !site;
  status.hidden = !!site;
  previous.disabled = position === 0;
  next.disabled = position >= deck.length - 1;
  randomize.disabled = deck.length < 2;
  if (!site) {
    status.textContent = list.value ? 'This list has no mapped sites yet.' : 'There are no heritage lists to browse.';
    return;
  }

  byId('lists-status').textContent = '';
  byId('save-favourite').hidden = !favouritesState.available || !siteIdentifier(site);
  byId('site-name').textContent = displayName(site);
  const postList = list.value.startsWith(Favourites.prefix) ? site.categories?.[0] : list.value;
  byId('site-post-action').replaceChildren(SitePost.button(site, postList));
  byId('progress').max = deck.length;
  byId('progress').value = position + 1;
  byId('position').textContent = (position + 1).toLocaleString() + ' of ' + deck.length.toLocaleString();
  const hasPoint = Number.isFinite(site.lat) && Number.isFinite(site.lng);
  if (refreshMedia) renderAddress('');
  renderDetails(site, hasPoint);
  renderLists(site);
  if (refreshMedia) {
    renderMap(site, hasPoint);
    renderMedia(site);
  }
}

function selectList(siteToKeep = null) {
  const sameSite = siteToKeep === deck[position];
  deck = [...(sitesByList.get(list.value) || [])];
  const index = deck.indexOf(siteToKeep);
  position = Math.max(0, index);
  showSite(!sameSite || index < 0);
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

function buildLists() {
  sitesByList.clear();
  for (const name of new Set([...curatedLists, ...(editableLists || [])])) sitesByList.set(name, []);
  const unlistedSites = [];
  places.sort((a, b) => collator.compare(displayName(a), displayName(b)));
  for (const site of places) {
    if (!site.categories?.length) unlistedSites.push(site);
    for (const name of new Set(site.categories || [])) {
      if (!sitesByList.has(name)) sitesByList.set(name, []);
      sitesByList.get(name).push(site);
    }
  }

  list.replaceChildren();
  for (const saved of favouritesState.lists) {
    const members = [...new Set(saved.siteIds.map(id => sitesById.get(id)).filter(Boolean))];
    sitesByList.set(Favourites.prefix + saved.id, members);
  }
  const privateNames = new Map(favouritesState.lists.map(saved => [Favourites.prefix + saved.id, saved.name]));
  const curatedNames = new Set(curatedLists);
  for (const [label, names] of [
    ['Curated lists', curatedLists],
    ['Source lists', [...sitesByList.keys()].filter(name => !curatedNames.has(name) && !privateNames.has(name))],
    ['My favourites', [...privateNames.keys()]],
  ]) {
    if (!names.length) continue;
    const group = document.createElement('optgroup');
    group.label = label;
    for (const name of names.sort(collator.compare)) {
      const count = sitesByList.get(name).length.toLocaleString();
      group.append(new Option((privateNames.get(name) || name) + ' (' + count + ')', name));
    }
    list.append(group);
  }
  if (unlistedSites.length) {
    sitesByList.set(unlisted, unlistedSites);
    list.append(new Option('Unlisted sites (' + unlistedSites.length.toLocaleString() + ')', unlisted));
  }
}

async function load() {
  status.hidden = false;
  status.textContent = 'Loading heritage sites…';
  retry.hidden = true;
  try {
    const [records, curated, eras, catalog] = await Promise.all([
      getJson('processed/all.json?v=2'),
      getJson('processed/lists.json?v=2').catch(() => []),
      getJson('processed/eras.json').catch(() => []),
      getJson('api/site-lists').catch(() => null),
    ]);
    places = records;
    for (const site of places) site.categories = (site.categories || []).filter(Favourites.isPublicList);
    sitesById = new Map(places.map(site => [siteIdentifier(site), site]));
    for (const site of places) if (site.ext_id && !sitesById.has(site.ext_id)) sitesById.set(site.ext_id, site);
    curatedLists = curated.filter(Favourites.isPublicList);
    editableLists = Array.isArray(catalog?.lists) ? catalog.lists.filter(Favourites.isPublicList) : null;
    eraLabels = new Map(eras.map(era => [era.key, era.label]));
    buildLists();
    const params = new URLSearchParams(window.location.search);
    const requestedList = params.get('list');
    const requestedId = params.get('site');
    const requestedSite = requestedId && (
      places.find(site => siteIdentifier(site) === requestedId) ||
      places.find(site => String(site.ext_id ?? '') === requestedId)
    );
    if (requestedSite) {
      const inRequestedList = sitesByList.get(requestedList)?.includes(requestedSite);
      list.value = inRequestedList ? requestedList : (requestedSite.categories?.[0] || unlisted);
    } else if (sitesByList.has(requestedList)) {
      list.value = requestedList;
    } else if (sitesByList.get('stepwells')?.length) {
      list.value = 'stepwells';
    } else {
      const firstAvailable = [...list.options].findIndex(option => sitesByList.get(option.value).length);
      list.selectedIndex = Math.max(0, firstAvailable);
    }
    list.disabled = !list.options.length;
    if (list.value === pendingPrivateList) pendingPrivateList = null;
    selectList(requestedSite || null);
  } catch (error) {
    console.error(error);
    status.textContent = 'Could not load the heritage lists.';
    retry.hidden = false;
  }
}

Favourites.subscribe(state => {
  const old = favouritesState.lists;
  favouritesState = state;
  if (!places.length || old === state.lists) {
    if (deck[position]) byId('save-favourite').hidden = !state.available || !siteIdentifier(deck[position]);
    return;
  }
  const chosen = list.value;
  const site = deck[position];
  buildLists();
  if (pendingPrivateList && sitesByList.has(pendingPrivateList)) {
    list.value = pendingPrivateList;
    pendingPrivateList = null;
    selectList(sitesById.get(new URLSearchParams(location.search).get('site')));
  } else if (sitesByList.has(chosen)) {
    list.value = chosen;
    if (chosen.startsWith(Favourites.prefix)) selectList(site);
    else if (site) {
      byId('save-favourite').hidden = !state.available || !siteIdentifier(site);
      renderLists(site);
    }
  } else {
    selectList();
  }
});
byId('save-favourite').addEventListener('click', () => {
  if (deck[position]) Favourites.open(siteIdentifier(deck[position]));
});
list.addEventListener('change', () => { pendingPrivateList = null; selectList(); });
previous.addEventListener('click', () => move(-1));
next.addEventListener('click', () => move(1));
randomize.addEventListener('click', shuffle);
byId('photo-previous').addEventListener('click', () => movePhoto(-1));
byId('photo-next').addEventListener('click', () => movePhoto(1));
retry.addEventListener('click', load);
byId('edit-lists').addEventListener('click', chooseLists);
byId('cancel-list-edit').addEventListener('click', () => listEditor.close());
listFilter.addEventListener('input', filterLists);
listOptions.addEventListener('change', () => {
  saveLists.disabled = !listChoices.some(({box}) => box.defaultChecked !== box.checked);
});
byId('list-editor-form').addEventListener('submit', saveMemberships);
listEditor.addEventListener('cancel', event => {
  if (savingLists) event.preventDefault();
});
document.addEventListener('keydown', event => {
  if (event.altKey || event.ctrlKey || event.metaKey || event.shiftKey) return;
  if (event.target instanceof Element && event.target.closest('select, input, textarea, a, dialog, [contenteditable], #photo-gallery')) return;
  if ((event.key === 'ArrowLeft' || event.key === 'ArrowRight') && deck.length > 1) {
    event.preventDefault();
    move(event.key === 'ArrowLeft' ? -1 : 1);
  }
});
load();
