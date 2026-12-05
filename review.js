const byId = id => document.getElementById(id);
const category = byId('category');
const items = byId('items');
const scan = byId('scan');
const search = byId('search');
const googleSearch = byId('search-maps');
const sampleMaps = byId('sample-maps');
const mapsQuery = byId('maps-query');
const lookupButton = byId('lookup-maps');
const coordinateButton = byId('lookup-coordinates');
const lookupResult = byId('lookup-result');
const sourceFilter = byId('candidate-source');
const possible = byId('possible');
let page = 1;
let revision = 0;
let rendered = '';
let poll;
let googleAvailable = false;
let lookupData;
let lookupBusy = false;
let lookupController;
let mediaController = new AbortController();
let loadingMedia = 0;
const photoTargets = new WeakMap();
const pendingMedia = [];
const photosInView = new IntersectionObserver(entries => {
  for (const entry of entries) {
    if (!entry.isIntersecting) continue;
    photosInView.unobserve(entry.target);
    const task = photoTargets.get(entry.target);
    if (task) pendingMedia.push(task);
  }
  loadVisibleMedia();
}, { rootMargin: '240px' });

async function request(path = '', body) {
  const response = await fetch('api/discovery' + path, body === undefined ? {} : {
    method: 'POST',
    headers: { 'Content-Type': 'application/json' },
    body: JSON.stringify(body),
  });
  if (!response.headers.get('Content-Type')?.includes('application/json')) {
    throw new Error('Start Heritage Explorer with python3 serve.py to use the review page.');
  }
  const data = await response.json();
  if (!response.ok) throw new Error(data.error || 'The local server could not complete the request.');
  return data;
}

function element(tag, text, className) {
  const node = document.createElement(tag);
  if (text) node.textContent = text;
  if (className) node.className = className;
  return node;
}

function link(label, url) {
  const node = element('a', label);
  node.href = url;
  node.target = '_blank';
  node.rel = 'noopener noreferrer';
  return node;
}

function listChoice(name, checked = false, evidence = '', evidenceId = '') {
  const label = element('label', '', 'suggestion');
  const checkbox = element('input');
  checkbox.type = 'checkbox';
  checkbox.value = name;
  checkbox.checked = checked;
  label.append(checkbox, element('span', name));
  if (evidence) {
    const note = element('span', evidence, 'note');
    note.id = evidenceId;
    checkbox.setAttribute('aria-describedby', evidenceId);
    label.append(note);
  }
  return label;
}

function siteField(parent, label, type, maxLength, { required = false, placeholder = '', value = '' } = {}) {
  const row = element('label', label);
  const input = element(type === 'textarea' ? 'textarea' : 'input');
  if (type !== 'textarea') input.type = type;
  input.required = required;
  input.maxLength = maxLength;
  input.placeholder = placeholder;
  input.value = value;
  row.append(input);
  parent.append(row);
  return input;
}

function listPicker(item, filter, categories) {
  const lists = element('fieldset', '', 'suggestions');
  lists.append(element('legend', 'Suggested lists'));
  const defaultList = item.suggestions.find(s => s.category === filter && !filter.startsWith('favourite '))
    || item.suggestions.find(s => !s.category.startsWith('favourite '));
  for (const suggestion of item.suggestions) {
    const evidence = [suggestion.reason, suggestion.review].filter(Boolean).join(' ');
    lists.append(listChoice(suggestion.category, suggestion === defaultList, evidence, suggestion.id + '-evidence'));
  }

  const suggestions = new Set(item.suggestions.map(suggestion => suggestion.category));
  const otherCategories = categories.filter(name => !suggestions.has(name));
  if (otherCategories.length) {
    const disclosure = element('details', '', 'other-lists');
    const summary = element('summary', 'Other lists');
    const options = element('div', '', 'other-list-options');
    disclosure.append(summary, options);
    disclosure.addEventListener('toggle', () => {
      if (disclosure.open && !options.childElementCount) {
        options.append(...otherCategories.map(name => listChoice(name)));
      }
    });
    options.addEventListener('change', () => {
      const count = options.querySelectorAll('input:checked').length;
      summary.textContent = count ? 'Other lists (' + count + ' selected)' : 'Other lists';
    });
    lists.append(disclosure);
  }
  return lists;
}

function verifiedSiteFields(item, place) {
  const fields = element('fieldset', '', 'suggestions source-details');
  fields.append(element('legend', 'Site details'));
  fields.append(element('p', 'The name and coordinates come from Google Maps. You can edit them before saving.', 'note'));
  const { name, lat, lng } = place || item.record;
  const inputs = {};
  for (const [key, label, type, value, placeholder] of [
    ['name', 'Site name', 'text', name, ''],
    ['point', 'Latitude, longitude', 'text', lat + ', ' + lng, 'e.g. 26.923, 75.825'],
    ['url', 'Independent source URL (optional)', 'url', '', 'https://…'],
  ]) {
    inputs[key] = siteField(fields, label, type, key === 'url' ? 1200 : 250, {
      required: key !== 'url', placeholder, value,
    });
  }
  const lookup = element('button', 'Find on OpenStreetMap');
  lookup.type = 'button';
  const status = element('p', '', 'note');
  status.setAttribute('role', 'status');
  function fill(details) {
    for (const [key, input] of Object.entries(inputs)) input.value = details[key];
    inputs.name.dispatchEvent(new Event('input', { bubbles: true }));
  }
  const findSource = async (apply = false) => {
    lookup.disabled = true;
    status.textContent = 'Looking for a matching site on OpenStreetMap…';
    const original = Object.values(inputs).map(input => input.value);
    try {
      const { source } = await request('/source', { id: item.id });
      if (!source) {
        status.textContent = 'No matching OpenStreetMap site nearby.';
        return;
      }
      const match = link('OpenStreetMap match', source.url);
      status.replaceChildren(match, ` · ${source.meters} m from the Google Maps pin.`);
      if (apply && !fields.disabled && Object.values(inputs).every((input, i) => input.value === original[i])) {
        fill(source);
      } else {
        const use = element('button', 'Use OpenStreetMap details');
        use.type = 'button';
        use.addEventListener('click', () => fill(source));
        status.append(' ', use);
      }
    } catch (error) {
      status.textContent = error.message;
    } finally {
      lookup.disabled = false;
    }
  };
  lookup.addEventListener('click', () => findSource(true));
  fields.append(lookup, status);
  return { fields, inputs, fill, findSource };
}

function validateSource({ inputs }) {
  const [lat, lng, ...extra] = inputs.point.value.split(',').map(value => value.trim());
  const decimal = /^[+-]?(?:\d+(?:\.\d*)?|\.\d+)(?:e[+-]?\d+)?$/i;
  const validPoint = decimal.test(lat) && decimal.test(lng) && !extra.length
    && Math.abs(Number(lat)) <= 90 && Math.abs(Number(lng)) <= 180;
  inputs.point.setCustomValidity(validPoint ? '' : 'Enter latitude and longitude separated by a comma.');
  const source = inputs.url.value.trim();
  let validSource = !source;
  if (source) {
    try {
      const url = new URL(source);
      validSource = ['http:', 'https:'].includes(url.protocol)
        && !/(?:^|\.)google\.|(?:^|\.)(?:goo\.gl|g\.co)$/.test(url.hostname);
    } catch { /* The URL field reports invalid links. */ }
  }
  inputs.url.setCustomValidity(validSource ? '' : 'Use a link from OpenStreetMap, Wikipedia, or another independent source.');
  return Object.values(inputs).every(input => input.reportValidity());
}

function offerWikipediaDetails(item, wiki, verified) {
  const { point, title } = wiki || {};
  const url = wiki?.content_urls?.desktop?.page;
  const site = item.record;
  if (!verified || !url || !Number.isFinite(point?.lat) || !Number.isFinite(point?.lon)
      || /^(?:city|town|village|country|state|region|adm\d)$/i.test(point.type || '')
      || SiteMedia.cleanName(title).toLowerCase() !== SiteMedia.cleanName(site.name).toLowerCase()
      || SiteMedia.distKm(site.lat, site.lng, point.lat, point.lon) > 0.2) return;
  const use = element('button', 'Use matching Wikipedia details');
  use.type = 'button';
  use.addEventListener('click', () => verified.fill({ name: title, point: point.lat + ', ' + point.lon, url }));
  verified.fields.append(use);
}

function photoPreview(photo) {
  const figure = element('figure');
  const image = element('img');
  image.alt = photo.name;
  image.src = photo.thumb;
  image.loading = 'lazy';
  const open = link('Open photo', photo.page || photo.full);
  open.setAttribute('aria-label', 'Open photo · ' + photo.name);
  open.replaceChildren(image);
  const credit = element('figcaption', '', 'note');
  if (photo.google) {
    credit.append(SiteMedia.googlePhotoCredit(photo.authors));
  } else {
    credit.append([photo.artist, photo.license].filter(Boolean).join(' · ') || 'Wikimedia');
    credit.append(' · ', link('Photo source', photo.page || photo.full));
  }
  figure.append(open, credit);
  return { figure, image };
}

async function loadCardMedia({ container, item, verified, signal, details, context }) {
  const status = element('p', 'Looking for photos…', 'note');
  container.append(status);
  const site = {
    ...item.record,
    ...(details && { name: details.name, lat: details.lat, lng: details.lng }),
    source_url: item.record.wikipedia_url || item.record.source_url,
    google_place_id: item.google?.id || item.record.google_place_id,
  };
  try {
    const info = await SiteMedia.loadSiteMedia(site, signal, {
      includeBoth: true, cacheWikimedia: !details && !item.needs_source,
      googleInfo: details ? { photos: details.photos || [] } : undefined,
    });
    if (signal.aborted || !container.isConnected) return;
    offerWikipediaDetails(item, info.wiki, verified);
    if (context && info.wiki?.extract) {
      context.append(element('h3', 'Wikipedia'), element('p', info.wiki.extract));
      const article = info.wiki.content_urls?.desktop?.page;
      if (article) context.append(link('Read on Wikipedia', article));
    }
    const photos = SiteMedia.galleryPhotos(site, info);
    const previews = [...photos.filter(photo => photo.google).slice(0, 2),
                      ...photos.filter(photo => !photo.google).slice(0, 2)];
    if (!previews.length) {
      status.textContent = 'No photos found.';
      return;
    }
    const figures = previews.map(photo => {
      const { figure, image } = photoPreview(photo);
      image.addEventListener('error', () => {
        figure.remove();
        if (!container.childElementCount) container.append(element('p', 'Photos could not be loaded.', 'note'));
      }, { once: true });
      return figure;
    });
    container.replaceChildren(...figures);
  } catch {
    if (!signal.aborted) status.textContent = 'Photos could not be loaded.';
  }
}

function loadVisibleMedia() {
  while (loadingMedia < 3 && pendingMedia.length) {
    const task = pendingMedia.shift();
    if (task.signal.aborted || !task.container.isConnected) continue;
    loadingMedia += 1;
    loadCardMedia(task).finally(() => {
      loadingMedia -= 1;
      loadVisibleMedia();
    });
  }
}

function mapsDetails(details) {
  const section = element('div', '', 'lookup-details');
  const facts = [details.lat.toFixed(5) + ', ' + details.lng.toFixed(5)];
  if (Number.isFinite(details.meters)) facts.push(details.meters + ' m from the lookup point');
  facts.push(...[details.category, details.address, details.phone].filter(Boolean));
  if (Number.isFinite(details.rating)) {
    const reviews = Number.isFinite(details.ratings) ? ' (' + details.ratings.toLocaleString() + ' ratings)' : '';
    facts.push(details.rating.toFixed(1) + ' / 5 on Google Maps' + reviews);
  }
  section.append(element('p', facts.join(' · '), 'meta'));
  if (details.description) section.append(element('p', details.description));
  if (details.website) section.append(link('Official website', details.website));
  if (details.hours?.length) {
    const hours = element('details');
    const days = element('ul');
    days.append(...details.hours.map(day => element('li', day)));
    hours.append(element('summary', 'Opening hours'), days);
    section.append(hours);
  }
  if (details.osm) {
    const osm = details.osm;
    const links = element('div', '', 'links');
    links.append(link(osm.saved ? 'Saved OpenStreetMap location' : 'OpenStreetMap record', osm.url));
    if (osm.website && osm.website !== details.website) links.append(link('Website listed on OpenStreetMap', osm.website));
    if (/^Q\d+$/.test(osm.wikidata)) links.append(link('Wikidata', 'https://www.wikidata.org/wiki/' + osm.wikidata));
    section.append(links);
    const fields = [osm.category, osm.address, osm.phone, osm.hours].filter(Boolean);
    if (fields.length) section.append(element('p', fields.join(' · '), 'meta'));
    if (osm.description) section.append(element('p', osm.description));
  }
  const map = element('iframe');
  const point = details.lat + ',' + details.lng;
  map.title = 'Google Maps satellite view of ' + details.name;
  map.loading = 'lazy';
  map.src = 'https://www.google.com/maps?' + new URLSearchParams({ q: point, ll: point, t: 'k', z: '21', output: 'embed' });
  section.append(map);
  return section;
}

function renderCard(item, filter, categories, details) {
  const record = item.record;
  const card = element('article');
  card.append(element('h2', record.name));
  const sources = details && [item.google && 'Google Maps', details.osm && 'OpenStreetMap'].filter(Boolean).join(' · ');
  const notes = [sources || record.source_label, record.note, record.tags].filter(Boolean).join(' · ');
  if (notes) card.append(element('p', notes, 'note'));
  if (item.mapped) card.append(element('p', 'In the Explorer’s source data.', 'meta'));
  if (item.nearby) {
    const near = element('p', 'Possible existing site · ', 'notice');
    const label = item.nearby.name + ' (' + item.nearby.meters + ' m)';
    near.append(item.nearby.url ? link(label, item.nearby.url) : label);
    card.append(near);
  }

  const links = element('div', '', 'links');
  links.append(link('Check location', record.url));
  if (record.source_url && record.source_url !== record.url && record.source_url !== details?.osm?.url) {
    links.append(link('Open source', record.source_url));
  }
  if (item.google && item.google.url !== record.url) links.append(link('Google Maps result', item.google.url));
  if (item.listed) {
    const params = new URLSearchParams({ site: item.listed.id, list: item.listed.categories[0] });
    links.append(link('Open in the Site Viewer', 'viewer.html?' + params));
    card.append(element('p', 'In your lists · ' + item.listed.categories.join(', '), 'meta'));
  }
  card.append(links);
  if (details) card.append(mapsDetails(details));
  const photos = element('div', '', 'site-photos');
  const verified = item.needs_source ? verifiedSiteFields(item, details) : null;
  card.append(photos);
  if (details) {
    const context = element('div', '', 'lookup-details');
    card.append(context);
    const signal = lookupController.signal;
    requestAnimationFrame(() => {
      if (signal.aborted) return;
      loadCardMedia({ container: photos, item, verified, signal, details, context });
      if (!Number.isFinite(details.meters)) verified?.findSource();
    });
  } else {
    photoTargets.set(photos, { container: photos, item, verified, signal: mediaController.signal });
    photosInView.observe(photos);
  }
  if (item.listed) return card;
  const lists = listPicker(item, filter, categories);
  card.append(lists);
  if (verified) card.append(verified.fields);

  const actions = element('div', '', 'actions');
  const add = element('button', 'Add to selected lists', 'primary');
  const dismiss = element('button', 'Dismiss');
  const known = element('button', 'Already listed');
  add.type = dismiss.type = known.type = 'button';
  add.setAttribute('aria-label', 'Add ' + record.name + ' to selected lists');
  dismiss.setAttribute('aria-label', 'Dismiss ' + record.name);
  known.setAttribute('aria-label', 'Mark ' + record.name + ' as already listed');
  const buttons = [add, dismiss, known];
  const decisionError = element('p', '', 'notice');
  decisionError.hidden = true;
  decisionError.setAttribute('role', 'alert');
  const selected = () => Array.from(lists.querySelectorAll('input:checked'), choice => choice.value);
  const bookmark = verified && element('button', 'Save Google Maps link');
  const bookmarkLabel = verified && element('input');
  if (bookmark) {
    const disclosure = element('details', '', 'suggestions source-details');
    const label = element('label', 'Display label (optional)');
    bookmarkLabel.maxLength = 250;
    label.append(bookmarkLabel);
    bookmark.type = 'button';
    disclosure.append(element('summary', 'Save a link without coordinates'),
      element('p', 'The link will appear in the Site Viewer under the selected lists.', 'note'), label, bookmark);
    card.append(disclosure);
    buttons.push(bookmark);
    bookmark.addEventListener('click', () => {
      decide(item, 'link', buttons, lists, selected(), update, decisionError, verified, bookmarkLabel.value.trim());
    });
  }
  const update = () => {
    add.disabled = selected().length === 0 || Boolean(verified && (
      !verified.inputs.name.value.trim() || !verified.inputs.point.value.trim()
    ));
    if (bookmark) bookmark.disabled = selected().length === 0;
  };
  lists.addEventListener('change', update);
  verified?.fields.addEventListener('input', () => {
    Object.values(verified.inputs).forEach(input => input.setCustomValidity(''));
    decisionError.hidden = true;
    update();
  });
  update();
  add.addEventListener('click', () => {
    if (verified && !validateSource(verified)) return;
    decide(item, 'approve', buttons, lists, selected(), update, decisionError, verified);
  });
  dismiss.addEventListener('click', () => decide(item, 'dismiss', buttons, lists, [], update, decisionError));
  known.addEventListener('click', () => decide(item, 'known', buttons, lists, [], update, decisionError));
  actions.append(add, dismiss, known);
  card.append(actions, decisionError);
  return card;
}

async function refresh() {
  const token = ++revision;
  clearTimeout(poll);
  const filter = category.value;
  const source = sourceFilter.value;
  try {
    const params = new URLSearchParams({ category: filter, source, page, possible: possible.checked ? '1' : '0' });
    const data = await request('?' + params);
    if (token !== revision) return;
    if (byId('status').textContent !== data.job.message) byId('status').textContent = data.job.message;
    googleAvailable = data.google_available;
    lookupButton.disabled = lookupBusy || !googleAvailable;
    coordinateButton.disabled = lookupBusy;
    scan.disabled = search.disabled = data.job.running;
    googleSearch.disabled = sampleMaps.disabled = data.job.running || !googleAvailable;
    googleSearch.title = sampleMaps.title = googleAvailable ? '' : 'Configure the Google Places API key on the local server.';
    const options = [new Option('All lists (' + data.site_total.toLocaleString() + ')', '')];
    for (const [name, count] of Object.entries(data.counts)) {
      options.push(new Option(name + ' (' + count.toLocaleString() + ')', name));
    }
    category.replaceChildren(...options);
    category.value = filter;
    page = data.page;
    byId('possible-filter').hidden = !data.possible && !possible.checked;
    byId('possible-label').textContent = 'Show possible matches (' + data.possible.toLocaleString() + ')';
    byId('summary').textContent = data.total
      ? data.total.toLocaleString() + ' awaiting review'
      : filter ? 'No candidates for this list yet.' : 'No candidates awaiting review.';
    const categories = Object.keys(data.counts);
    const signature = JSON.stringify([filter, categories, data.items]);
    if (rendered !== signature) {
      photosInView.disconnect();
      mediaController.abort();
      pendingMedia.length = 0;
      mediaController = new AbortController();
      items.replaceChildren(...data.items.map(item => renderCard(item, filter, categories)));
      rendered = signature;
    }
    byId('pages').hidden = data.pages <= 1;
    byId('page').textContent = 'Page ' + data.page + ' of ' + data.pages;
    byId('prev').disabled = page <= 1;
    byId('next').disabled = page >= data.pages;
    if (data.job.running) poll = setTimeout(refresh, 1100);
  } catch (error) {
    if (token !== revision) return;
    byId('error').textContent = error.message;
    scan.disabled = search.disabled = googleSearch.disabled = sampleMaps.disabled = true;
    lookupButton.disabled = coordinateButton.disabled = true;
  }
}

async function start(source, query = '') {
  byId('error').textContent = '';
  scan.disabled = search.disabled = googleSearch.disabled = sampleMaps.disabled = true;
  try {
    await request('/scan', {
      online: source === 'wikipedia', maps: source === 'google',
      category: query ? '' : category.value, region: query ? '' : byId('region').value, query,
    });
    if (query) category.value = '';
    sourceFilter.value = source === 'google' ? 'google' : '';
    page = 1;
    await refresh();
  } catch (error) {
    byId('error').textContent = error.message;
    scan.disabled = search.disabled = false;
    googleSearch.disabled = sampleMaps.disabled = !googleAvailable;
  }
}

function renderLookup() {
  lookupController?.abort();
  lookupResult.replaceChildren();
  lookupResult.hidden = !lookupData;
  if (!lookupData) return;

  const data = lookupData;
  const { results, lists, point, manual } = data;
  if (point) {
    const [lat, lng] = point;
    const locations = element('div', '', 'links');
    locations.append(link('Open entered point in Google Maps', 'https://www.google.com/maps?q=' + point.join(',')),
      link('Open entered point in OpenStreetMap', 'https://www.openstreetmap.org/#map=20/' + lat + '/' + lng));
    lookupResult.append(locations);
  }
  if (!results.length) {
    if (manual) lookupResult.append(manualSiteForm(data));
    return;
  }

  const card = element('div');
  let form;
  const show = choice => {
    lookupController?.abort();
    if (choice === 'manual') {
      form ||= manualSiteForm(data);
      card.replaceChildren(form);
      return;
    }
    lookupController = new AbortController();
    const { item, details } = results[Number(choice)];
    card.replaceChildren(renderCard(item, '', lists, details));
  };
  if (results.length > 1 || manual) {
    const label = element('label', 'Nearby site');
    const select = element('select');
    select.append(...results.map(({ item, details }, index) => {
      const providers = [item.google && 'Google Maps', details.osm && 'OpenStreetMap'].filter(Boolean);
      return new Option(item.record.name + ' · ' + details.meters + ' m · ' + providers.join(' and '), index);
    }));
    if (manual) select.append(new Option('Add a site manually', 'manual'));
    select.addEventListener('change', () => show(select.value));
    label.append(select);
    lookupResult.append(label);
  }
  lookupResult.append(card);
  show(0);
}

function manualSiteForm(data) {
  const card = element('article');
  card.append(element('h2', 'Add a site manually'));
  const form = element('form', '', 'source-details');
  const name = siteField(form, 'Name of building, complex, or site', 'text', 250, { required: true });
  const point = siteField(form, 'Site coordinates', 'text', 80, { required: true, value: data.point.join(', ') });
  const note = siteField(form, 'Notes (optional)', 'textarea', 2000);
  const url = siteField(form, 'Source URL (optional)', 'url', 1200);
  const lists = element('fieldset', '', 'suggestions');
  const options = element('div', '', 'other-list-options');
  options.append(...data.lists.map(list => listChoice(list)));
  lists.append(element('legend', 'Choose lists'), options);
  const submit = element('button', 'Add to selected lists', 'primary');
  submit.type = 'submit';
  const error = element('p', '', 'notice');
  error.setAttribute('role', 'alert');
  error.hidden = true;
  form.append(lists, submit, error);
  card.append(form);
  form.addEventListener('submit', async event => {
    event.preventDefault();
    const categories = Array.from(lists.querySelectorAll('input:checked'), choice => choice.value);
    if (!categories.length) {
      error.textContent = 'Choose at least one list.';
      error.hidden = false;
      return;
    }
    const controls = [submit, lists, name, point, note, url];
    const details = { name: name.value, point: point.value, note: note.value, url: url.value, categories };
    controls.forEach(control => { control.disabled = true; });
    error.hidden = true;
    try {
      const saved = await request('/manual', details);
      await refresh();
      const current = lookupData === data;
      if (current) {
        data.manual = data.results.length > 0;
        renderLookup();
      }
      const status = byId(current ? 'lookup-status' : 'status');
      const params = new URLSearchParams({ list: categories[0] });
      if (saved.id) params.set('site', saved.id);
      status.replaceChildren('Added ' + saved.name + ' to ' + categories.join(', ') + '. ',
        link('Open in the Site Viewer', 'viewer.html?' + params));
    } catch (failure) {
      error.textContent = failure.message;
      error.hidden = false;
      controls.forEach(control => { control.disabled = false; });
    }
  });
  return card;
}

async function lookup(event) {
  event.preventDefault();
  const byCoordinates = event.currentTarget.id === 'coordinate-search';
  if ((byCoordinates ? coordinateButton : lookupButton).disabled) return;
  lookupBusy = coordinateButton.disabled = lookupButton.disabled = true;
  const status = byId('lookup-status');
  status.textContent = byCoordinates ? 'Looking for sites near those coordinates…' : 'Looking up the Google Maps link…';
  lookupData = null;
  renderLookup();
  try {
    if (byCoordinates) {
      lookupData = await request('/coordinates', { point: byId('coordinate-point').value.trim() });
      const { results, radius, unavailable, saved_osm } = lookupData;
      lookupData.manual = true;
      const summary = results.length ? results.length + ' nearby ' + (results.length === 1 ? 'site' : 'sites')
        : 'No named sites found';
      status.textContent = summary + ' within ' + radius + ' m.' +
        (unavailable.length ? ' Live lookup unavailable for ' + unavailable.join(' and ') + '.' : '') +
        (saved_osm ? ' Showing saved OpenStreetMap matches.' : '');
    } else {
      const { item, lists, details } = await request('/lookup', { url: byId('maps-link').value.trim() });
      lookupData = { results: [{ item, details }], lists };
      status.textContent = '';
    }
    renderLookup();
  } catch (error) {
    status.textContent = error.message;
  } finally {
    lookupBusy = coordinateButton.disabled = false;
    lookupButton.disabled = !googleAvailable;
  }
}

async function decide(item, action, buttons, lists, categories, update, errorMessage, source, label) {
  errorMessage.hidden = true;
  buttons.forEach(button => { button.disabled = true; });
  lists.disabled = true;
  if (source) source.fields.disabled = true;
  const saveLink = action === 'link';
  const approve = action === 'approve' || saveLink;
  const known = action === 'known';
  try {
    const verified = source && Object.fromEntries(Object.entries(source.inputs).map(([key, input]) => [key, input.value]));
    await request('/decision', {
      id: item.id, approve, known, ...(approve && { categories }),
      ...(saveLink ? { save_link: true, label } : approve && { verified }),
    });
    await refresh();
    const results = lookupData?.results;
    const matches = result => result.item.id === item.id || (item.google && item.google.id === result.item.google?.id);
    const fromLookup = results?.some(matches);
    const status = byId(fromLookup ? 'lookup-status' : 'status');
    if (fromLookup) {
      lookupData.results = results.filter(result => !matches(result));
      if (!lookupData.point) lookupData = null;
      renderLookup();
    }
    status.textContent = saveLink ? 'Saved a Google Maps link in ' + categories.join(', ') + '.'
      : approve ? 'Added ' + item.record.name + ' to ' + categories.join(', ') + '.'
      : known ? 'Marked ' + item.record.name + ' as already listed.' : 'Candidate dismissed.';
    if (saveLink) {
      const params = new URLSearchParams({ list: categories[0], site: item.google.id });
      status.append(' ', link('Open in the Site Viewer', 'viewer.html?' + params));
    }
  } catch (error) {
    errorMessage.textContent = error.message;
    errorMessage.hidden = false;
    buttons.forEach(button => { button.disabled = false; });
    lists.disabled = false;
    if (source) source.fields.disabled = false;
    update();
  }
}

localReviewAvailable.then(available => {
  if (!available) return;
  byId('review-availability').hidden = true;
  scan.addEventListener('click', () => start('saved'));
  search.addEventListener('click', () => start('wikipedia'));
  googleSearch.addEventListener('click', () => start('google'));
  byId('maps-link-search').addEventListener('submit', lookup);
  byId('coordinate-search').addEventListener('submit', lookup);
  byId('random-maps-search').addEventListener('submit', event => {
    event.preventDefault();
    const query = mapsQuery.value.trim();
    if (query && !sampleMaps.disabled) start('google', query);
  });
  sourceFilter.addEventListener('change', () => { page = 1; refresh(); });
  category.addEventListener('change', () => { page = 1; refresh(); });
  possible.addEventListener('change', () => { page = 1; refresh(); });
  byId('prev').addEventListener('click', () => { page--; refresh(); });
  byId('next').addEventListener('click', () => { page++; refresh(); });
  refresh();
});
