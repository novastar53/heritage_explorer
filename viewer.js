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
const localViewer = ['localhost', '127.0.0.1', '[::1]'].includes(location.hostname);
const unlisted = ':unlisted';
const mapResults = ':map-results';
const collator = new Intl.Collator(undefined, { numeric: true, sensitivity: 'base' });

let favouritesState = { available: false, lists: [] };
const initialParams = new URLSearchParams(location.search);
const initialList = initialParams.get('list');
const resultKey = initialParams.get('results');
const snapshot = Catalogue.savedResults(resultKey);
let pendingPrivateList = initialList?.startsWith(Favourites.prefix) ? initialList : null;
let catalog;
let editableLists;
let listRequest = 0;
let resultDeck;
const back = byId('return-to-map');
if (snapshot) {
  back.href = 'explorer.html?' + new URLSearchParams({ results: resultKey }) + snapshot.hash;
  back.textContent = 'Return to map results';
}
let listChoices = [];
let listEditTarget;
let listEditRequest = 0;
let savingLists = false;
let eraLabels = new Map();
let deck = [];
let position = 0;
let mediaController;
let gallery = [];
let photoPosition = 0;

async function getJson(path, signal) {
  const response = await fetch(path, { signal, cache: 'no-cache' });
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
    else state.set('cats', site.categories.includes(list.value) ? list.value : site.categories[0]);
    if (site.name?.trim()) state.set('q', site.name.trim());
    links.append(makeLink('Show in Explorer', 'explorer.html#' + state));
  }
  const satelliteUrl = SiteMedia.satelliteMapUrl(site);
  const locationLink = makeLink(satelliteUrl ? 'Open satellite view in Google Maps' : 'Open in Google Maps',
    satelliteUrl || safeUrl(site.url));
  const sourceLink = makeLink(site.source_label ? 'Source · ' + site.source_label : 'Open source',
    safeUrl(site.source_url));
  if (locationLink) links.append(locationLink);
  if (sourceLink) links.append(sourceLink);
}

function favouriteContains(list, site) {
  return list.siteIds.includes(siteIdentifier(site)) || list.siteIds.includes(site.ext_id);
}

function renderLists(site) {
  const saved = favouritesState.lists.filter(list => favouriteContains(list, site));
  const names = [...new Set([...(site.categories || []).map(Catalogue.label), ...saved.map(item => item.name)])];
  byId('site-lists').replaceChildren(...names.map(name => {
    const item = document.createElement('li');
    item.textContent = name;
    return item;
  }));
  byId('no-site-lists').hidden = Boolean(names.length);
  byId('edit-lists').hidden = !localViewer || !siteIdentifier(site);
}

async function loadEditableLists() {
  const data = await getJson('api/site-lists', AbortSignal.timeout(5000));
  if (!Array.isArray(data.lists)) throw new Error('List editing requires the local Explorer server.');
  return data.lists.filter(Favourites.isPublicList);
}

async function chooseLists() {
  const site = deck[position];
  if (!localViewer || !site || !siteIdentifier(site)) return;
  const request = ++listEditRequest;
  listEditTarget = site;
  listChoices = [];
  listOptions.replaceChildren();
  listOptions.hidden = true;
  listFilter.value = '';
  listFilter.disabled = true;
  byId('list-no-matches').hidden = true;
  byId('list-editor-site').textContent = displayName(site);
  byId('list-edit-error').textContent = '';
  byId('list-edit-loading').hidden = false;
  saveLists.disabled = true;
  listEditor.showModal();
  const initialFocus = document.activeElement;

  try {
    const available = await loadEditableLists();
    if (request !== listEditRequest || !listEditor.open) return;
    editableLists = available;
    const existing = new Set(site.categories || []);
    const names = [...new Set([...existing, ...editableLists])];
    names.sort((a, b) => Number(existing.has(b)) - Number(existing.has(a))
      || collator.compare(Catalogue.label(a), Catalogue.label(b)));
    listChoices = names.map(name => {
      const row = document.createElement('label');
      row.className = 'list-option';
      const box = document.createElement('input');
      box.type = 'checkbox';
      box.value = name;
      box.checked = box.defaultChecked = existing.has(name);
      row.append(box, document.createTextNode(Catalogue.label(name)));
      return { row, box };
    });
    listOptions.replaceChildren(...listChoices.map(({ row }) => row));
    listOptions.hidden = false;
    listOptions.scrollTop = 0;
    listFilter.disabled = false;
    filterLists();
    if (document.activeElement === initialFocus) listFilter.focus();
  } catch {
    if (request === listEditRequest && listEditor.open) {
      byId('list-edit-error').textContent = 'Could not load shared lists. Check that the local Explorer server is running, then reopen this editor.';
    }
  } finally {
    if (request === listEditRequest) byId('list-edit-loading').hidden = true;
  }
}

function filterLists() {
  const query = listFilter.value.trim().toLowerCase();
  let matches = 0;
  for (const {row, box} of listChoices) {
    row.hidden = !Catalogue.label(box.value).toLowerCase().includes(query) && !box.value.toLowerCase().includes(query);
    if (!row.hidden) matches += 1;
  }
  byId('list-no-matches').hidden = matches > 0;
}

async function saveMemberships(event) {
  event.preventDefault();
  const site = listEditTarget;
  if (savingLists || saveLists.disabled || !site) return;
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
    const id = siteIdentifier(site);
    site.categories = result.categories;
    site.eras = result.eras;
    const current = deck[position];
    const sameSite = current && siteIdentifier(current) === id;
    const currentList = list.value;
    if (sameSite) {
      current.categories = result.categories;
      current.eras = result.eras;
      showSite(false);
    }

    let notice = 'List memberships saved.';
    try {
      Catalogue.reset();
      catalog = await Catalogue.manifest();
      eraLabels = new Map(catalog.eras.map(era => [era.key, era.label]));
      buildLists();
      if (sameSite && currentList !== mapResults && deck[position] === current) {
        const keepList = currentList.startsWith(Favourites.prefix)
          || current.categories.includes(currentList) || (currentList === unlisted && !current.categories.length);
        list.value = keepList ? currentList : (current.categories[0] || unlisted);
        await selectList(id);
      }
    } catch {
      notice = 'List memberships saved. Reload the viewer to refresh the collection.';
    }
    listEditor.close();
    if (deck[position] && siteIdentifier(deck[position]) === id) byId('lists-status').textContent = notice;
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
  const embed = SiteMedia.satelliteMapUrl(site, true);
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

  byId('photo-credit').replaceChildren(SiteMedia.photoCredit(photo));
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
    status.textContent = list.value ? 'This list has no sites yet.' : 'There are no heritage lists to browse.';
    return;
  }

  byId('lists-status').textContent = '';
  byId('save-favourite').hidden = !favouritesState.available || !siteIdentifier(site);
  byId('site-name').textContent = displayName(site);
  const postList = site.categories?.includes(list.value) ? list.value : site.categories?.[0];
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
    const nearby = byId('site-nearby');
    nearby.hidden = !hasPoint;
    Catalogue.nearbyPanel(nearby, site);
  }
}

function showLoading() {
  mediaController?.abort();
  deck = [];
  position = 0;
  previous.disabled = next.disabled = randomize.disabled = true;
  viewer.hidden = byId('counter').hidden = true;
  status.hidden = false;
  status.textContent = 'Loading heritage sites…';
  retry.hidden = true;
}

async function selectList(wantedId = '', followMovedSite = false) {
  const turn = ++listRequest;
  const key = list.value;
  showLoading();
  try {
    let records;
    if (key === mapResults) {
      resultDeck ||= await Catalogue.resultSites(snapshot);
      records = [...resultDeck];
    } else if (key.startsWith(Favourites.prefix)) {
      const member = favouritesState.lists.find(item => Favourites.prefix + item.id === key);
      records = member ? await Catalogue.byIdentity(new Set(member.siteIds)) : [];
    } else {
      records = await Catalogue.forLists(new Set([key === unlisted ? '' : key]));
    }
    if (turn !== listRequest) return;
    if (followMovedSite && wantedId && key !== mapResults && !key.startsWith(Favourites.prefix)
        && !records.some(site => siteIdentifier(site) === wantedId || site.ext_id === wantedId)) {
      const [site] = await Catalogue.byIdentity(new Set([wantedId]));
      if (turn !== listRequest) return;
      const destination = site && (site.categories[0] || unlisted);
      if (destination && destination !== key && hasList(destination)) {
        list.value = destination;
        return selectList(wantedId);
      }
    }
    deck = records;
    if (key !== mapResults) deck.sort((a, b) => collator.compare(displayName(a), displayName(b)));
    position = Math.max(0, deck.findIndex(site => siteIdentifier(site) === wantedId || site.ext_id === wantedId));
    showSite();
  } catch (error) {
    if (turn !== listRequest) return;
    console.error(error);
    status.textContent = key === mapResults && snapshot?.revision !== catalog.revision
      ? 'These map results have expired. Return to the map and open them again.'
      : 'Could not load this collection.';
    retry.hidden = false;
  }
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
  const selected = list.value;
  list.replaceChildren();
  if (snapshot || resultKey) {
    const count = snapshot ? ' (' + snapshot.indices.length.toLocaleString() + ')' : '';
    list.append(new Option('Map results' + count, mapResults));
  }
  for (const group of ['Curated collections', 'Public datasets', 'My favourites']) {
    const entries = group === 'My favourites'
      ? favouritesState.lists.map(item => [Favourites.prefix + item.id, item.name, item.siteIds.length])
      : catalog.lists.filter(item => item.group === group && item.key).map(item => [item.key, item.label, item.count]);
    if (group === 'Public datasets') {
      for (const key of editableLists || []) {
        if (!catalog.byList.has(key)) entries.push([key, Catalogue.label(key), 0]);
      }
    }
    if (!entries.length) continue;
    const options = document.createElement('optgroup');
    options.label = group;
    entries.sort((a, b) => collator.compare(a[1], b[1]));
    for (const [key, label, count] of entries) {
      options.append(new Option(label + ' (' + count.toLocaleString() + ')', key));
    }
    list.append(options);
  }
  const count = catalog.byList.get('').count;
  if (count) list.append(new Option('Unlisted sites (' + count.toLocaleString() + ')', unlisted));
  if ([...list.options].some(option => option.value === selected)) list.value = selected;
  list.disabled = !list.options.length;
}

function hasList(key) {
  return [...list.options].some(option => option.value === key);
}

async function openRequested() {
  const params = new URLSearchParams(location.search);
  const requestedId = params.get('site') || '';
  const requestedList = params.get('list');
  if (pendingPrivateList && !hasList(pendingPrivateList)) {
    status.textContent = favouritesState.signedIn ? 'This favourite list is unavailable.'
      : 'Sign in with the account that owns this favourite list.';
    return;
  }
  pendingPrivateList = null;
  if (hasList(requestedList) && (requestedList !== mapResults || snapshot)) {
    list.value = requestedList;
  } else if (resultKey && !requestedId) {
    list.value = mapResults;
  } else if (requestedId) {
    const turn = ++listRequest;
    const [site] = await Catalogue.byIdentity(new Set([requestedId]));
    if (turn !== listRequest) return;
    if (site) list.value = site.categories[0] || unlisted;
    else if (hasList('stepwells')) list.value = 'stepwells';
  } else if (hasList('stepwells')) {
    list.value = 'stepwells';
  }
  await selectList(requestedId, true);
}

async function load() {
  showLoading();
  try {
    const [data, local] = await Promise.all([
      Catalogue.manifest(),
      localViewer ? loadEditableLists().catch(() => null) : null,
    ]);
    catalog = data;
    editableLists = local;
    eraLabels = new Map(data.eras.map(era => [era.key, era.label]));
    buildLists();
    await openRequested();
  } catch (error) {
    console.error(error);
    status.textContent = 'Could not load the heritage lists.';
    retry.hidden = false;
  }
}

Favourites.subscribe(state => {
  const old = favouritesState.lists;
  favouritesState = state;
  if (deck[position]) byId('save-favourite').hidden = !state.available || !siteIdentifier(deck[position]);
  if (!catalog || old === state.lists) return;
  const chosen = list.value;
  const site = deck[position];
  buildLists();
  if (pendingPrivateList && hasList(pendingPrivateList)) {
    list.value = pendingPrivateList;
    pendingPrivateList = null;
    selectList(new URLSearchParams(location.search).get('site') || '');
  } else if (pendingPrivateList && state.signedIn && !site) {
    status.textContent = 'This favourite list is unavailable.';
  } else if (chosen.startsWith(Favourites.prefix)) {
    const member = state.lists.find(item => Favourites.prefix + item.id === chosen);
    if (site && member && !favouriteContains(member, site)) {
      list.value = site.categories[0] || unlisted;
    }
    selectList(site ? siteIdentifier(site) : '');
  } else if (site) {
    renderLists(site);
  }
});
byId('save-favourite').addEventListener('click', () => {
  if (deck[position]) Favourites.open(deck[position]);
});
list.addEventListener('change', () => { pendingPrivateList = null; selectList(); });
previous.addEventListener('click', () => move(-1));
next.addEventListener('click', () => move(1));
randomize.addEventListener('click', shuffle);
byId('photo-previous').addEventListener('click', () => movePhoto(-1));
byId('photo-next').addEventListener('click', () => movePhoto(1));
retry.addEventListener('click', () => catalog ? selectList(new URLSearchParams(location.search).get('site') || '') : load());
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
