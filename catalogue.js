'use strict';

const Catalogue = (() => {
  const root = 'processed/browse/';
  const cache = new Map();
  const packs = new Map();
  const sessionPrefix = 'heritage-map-results:';
  let index;
  let searchPromise;

  function asset(file) {
    if (!cache.has(file)) {
      const request = fetch(root + file, file.endsWith('.gz') ? {} : { cache: 'no-cache' })
        .then(response => {
          if (!response.ok) throw new Error('Could not load ' + file);
          if (!file.endsWith('.gz')) return response.json();
          return new Response(response.body.pipeThrough(new DecompressionStream('gzip'))).json();
        }).catch(error => {
          cache.delete(file);
          throw error;
        });
      cache.set(file, request);
    }
    return cache.get(file);
  }

  async function manifest() {
    if (!index) {
      const data = await asset('manifest.json');
      index = { ...data, byList: new Map(data.lists.map(item => [item.key, item])) };
    }
    return index;
  }

  function reset() {
    index = undefined;
    searchPromise = undefined;
    cache.clear();
    packs.clear();
  }

  function label(key) {
    return index?.byList.get(key)?.label || key || 'Unlisted sites';
  }

  async function pack(id) {
    const data = await manifest();
    const file = data.packs[id];
    if (!file) return [];
    const records = await asset(file);
    if (!packs.has(file)) packs.set(file, new Map(records.map(site => [site._id, site])));
    return records;
  }

  async function fromPacks(packIds) {
    const results = await Promise.all([...new Set(packIds)].map(pack));
    return results.flat();
  }

  async function forLists(lists) {
    const data = await manifest();
    const records = await fromPacks([...lists].flatMap(key => data.byList.get(key)?.packs || []));
    return records.filter(site => site.categories.length
      ? site.categories.some(key => lists.has(key)) : lists.has(''));
  }

  function hydrate(row, data) {
    const [_id, _pack, name, lat, lng, identity, cats, eras, note, aliases, ext_id, address, area] = row;
    return { _id, _pack, name, lat, lng, identity, categories: cats.map(i => data.lists[i].key),
      eras, note, aliases, ext_id, address, area, preview: true };
  }

  async function searchIndex() {
    const data = await manifest();
    if (!searchPromise) {
      searchPromise = asset(data.search).then(rows => rows.map(row => hydrate(row, data)))
        .catch(error => { searchPromise = undefined; throw error; });
    }
    return searchPromise;
  }

  async function fullSite(site) {
    if (!site.preview) return site;
    await pack(site._pack);
    const full = packs.get((await manifest()).packs[site._pack])?.get(site._id);
    if (!full) throw new Error('The site is missing from its collection.');
    return full;
  }

  async function byIdentity(ids) {
    if (!ids.size) return [];
    const matches = (await searchIndex()).filter(site => ids.has(site.identity) || (site.ext_id && ids.has(site.ext_id)));
    return Promise.all(matches.map(fullSite));
  }

  const normalize = text => (text || '').toLowerCase().normalize('NFKD')
    .replace(/(\p{Script=Latin})\p{M}+/gu, '$1').replace(/[^\p{L}\p{N}\p{M}]+/gu, ' ').trim();
  // The Brahmic Unicode blocks share offsets for their basic letters and
  // vowel signs. Use these as a low-ranking search form alongside source names.
  const indicBlocks = /[\u0900-\u0D7F]/u;
  const vowels = ['a', 'aa', 'i', 'ii', 'u', 'uu', 'ri', 'li', 'e', 'e', 'e', 'ai', 'o', 'o', 'o', 'au'];
  const consonants = ['k', 'kh', 'g', 'gh', 'ng', 'ch', 'chh', 'j', 'jh', 'ny',
    't', 'th', 'd', 'dh', 'n', 't', 'th', 'd', 'dh', 'n', 'n',
    'p', 'ph', 'b', 'bh', 'm', 'y', 'r', 'r', 'l', 'l', 'l', 'v', 'sh', 'sh', 's', 'h'];

  function romanize(text) {
    if (!indicBlocks.test(text)) return text;
    const chars = [...text];
    return chars.map((char, index) => {
      if (!indicBlocks.test(char)) return char;
      const offset = char.charCodeAt(0) % 128;
      if (offset >= 5 && offset <= 20) return vowels[offset - 5];
      if (offset >= 0x15 && offset <= 0x39) {
        const next = chars[index + 1]?.charCodeAt(0);
        const marker = (next >> 7) === (char.charCodeAt(0) >> 7) ? next % 128 : 0;
        return consonants[offset - 0x15] + (marker >= 0x3e && marker <= 0x4d ? '' : 'a');
      }
      if (offset >= 0x3e && offset <= 0x4c) return vowels[offset - 0x3d];
      if (offset === 1 || offset === 2) return 'n';
      return '';
    }).join('');
  }

  const spellings = new Map(Object.entries({
    bangalore: 'bengaluru', mysore: 'mysuru', orissa: 'odisha', banaras: 'varanasi',
    benares: 'varanasi', kashi: 'varanasi', pondicherry: 'puducherry',
    tanjore: 'thanjavur', calcutta: 'kolkata', bombay: 'mumbai',
    madras: 'chennai', mandir: 'temple', masjid: 'mosque',
    baoli: 'stepwell', baori: 'stepwell', bawdi: 'stepwell', vav: 'stepwell',
  }));
  const spelling = text => romanize(text).split(' ').map(word => (spellings.get(word) || word)
    .replace(/aa/g, 'a').replace(/ee/g, 'i').replace(/oo/g, 'u')
    .replace(/chh?|sh/g, 's').replace(/th|dh/g, 't').replace(/ph|bh/g, 'p').replace(/kh|gh/g, 'k')
    .replace(/[gw]/g, char => char === 'g' ? 'k' : 'v')
    .replace(/([a-z])\1/g, '$1')).join(' ');
  const forms = new WeakMap();
  const addressLabels = new Set([
    'village', 'town', 'city', 'district', 'county', 'state', 'province', 'division',
    'region', 'country', 'taluk', 'tehsil', 'pincode', 'postcode',
  ]);
  const padded = value => ' ' + value + ' ';

  function searchForms(site) {
    if (!forms.has(site)) {
      const names = [normalize(site.name), ...(site.aliases || []).map(normalize)];
      const places = [site.address, site.area, site.note].map(normalize).filter(Boolean);
      const words = [names.join(' '), ...places].join(' ');
      forms.set(site, { names, places: padded(places.join(' ')), words: padded(words),
        alternate: padded(spelling(words)) });
    }
    return forms.get(site);
  }

  function rank(site, query, terms, localityTerms, alternateTerms) {
    const { names, places, words, alternate } = searchForms(site);
    if (names[0] === query) return 0;
    if (names.includes(query)) return 1;
    if (names.some(name => name.startsWith(query + ' '))) return 2;
    if (names.some(name => padded(name).includes(padded(query)))) return 3;
    if (places.includes(padded(query))) return 4;
    if (terms.every(term => words.includes(' ' + term))) return 5;
    if (localityTerms.length && localityTerms.length < terms.length
        && localityTerms.some(term => places.includes(' ' + term))
        && localityTerms.every(term => words.includes(' ' + term))) return 5;
    if (names.some(name => name.includes(query))) return 6;
    if (alternateTerms.length && alternateTerms.every(term => alternate.includes(' ' + term))) return 7;
    return -1;
  }

  async function search(text) {
    const query = normalize(text);
    if (!query) return [];
    const terms = query.split(' ');
    const localityTerms = terms.filter(term => !addressLabels.has(term));
    const alternate = spelling((localityTerms.length ? localityTerms : terms).join(' ')).split(' ').filter(Boolean);
    const results = Array.from({ length: 8 }, () => []);
    for (const site of await searchIndex()) {
      const score = rank(site, query, terms, localityTerms, alternate);
      if (score >= 0) results[score].push(site);
    }
    const collator = new Intl.Collator(undefined, { sensitivity: 'base', numeric: true });
    return results.flatMap(group => group.sort((a, b) => collator.compare(a.name || '', b.name || '')));
  }

  function saveResults(snapshot) {
    const storage = window.sessionStorage;
    const previous = Object.keys(storage).filter(key => key.startsWith(sessionPrefix));
    if (previous.length >= 3) {
      const byAge = previous.sort((a, b) => Number(a.split(':')[1]) - Number(b.split(':')[1]));
      byAge.slice(0, previous.length - 2).forEach(key => storage.removeItem(key));
    }
    const key = Date.now() + ':' + Math.random().toString(36).slice(2);
    storage.setItem(sessionPrefix + key, JSON.stringify(snapshot));
    return key;
  }

  function savedResults(key) {
    if (!/^\d+:[a-z0-9]+$/.test(key || '')) return null;
    try { return JSON.parse(sessionStorage.getItem(sessionPrefix + key)); }
    catch { return null; }
  }

  async function resultSites(snapshot) {
    if (!snapshot || snapshot.revision !== (await manifest()).revision) {
      throw new Error('These map results have expired. Return to the map and open them again.');
    }
    const byIndex = new Map((await fromPacks(snapshot.packs)).map(site => [site._id, site]));
    return snapshot.indices.map(id => byIndex.get(id)).filter(Boolean);
  }

  function siteHref(site, category) {
    const key = category ?? site.categories[0] ?? '';
    const target = new URLSearchParams({ list: key || ':unlisted', site: site.identity || Favourites.siteId(site) });
    return 'viewer.html?' + target;
  }

  async function nearby(site, radius) {
    const data = await manifest();
    const latSpan = radius / 110.5;
    const maxLat = Math.min(89.9, Math.abs(site.lat) + latSpan);
    const lngSpan = radius / (110.5 * Math.cos(maxLat * Math.PI / 180));
    const files = [];
    for (let y = Math.floor((site.lat - latSpan) / 2); y <= Math.floor((site.lat + latSpan) / 2); y++) {
      for (let x = Math.floor((site.lng - lngSpan) / 2); x <= Math.floor((site.lng + lngSpan) / 2); x++) {
        const file = data.cells[y + ',' + (((x + 90) % 180 + 180) % 180 - 90)];
        if (file) files.push(file);
      }
    }
    const rows = (await Promise.all([...new Set(files)].map(asset))).flat();
    return rows.filter(row => row[0] !== site._id).map(row => {
      const item = hydrate(row, data);
      return { item, distance: SiteMedia.distKm(site.lat, site.lng, item.lat, item.lng) };
    }).filter(row => row.distance <= radius).sort((a, b) => a.distance - b.distance);
  }

  function nearbyPanel(container, site) {
    container.replaceChildren();
    if (!Number.isFinite(site.lat) || !Number.isFinite(site.lng)) return;
    const make = (tag, text) => Object.assign(document.createElement(tag), { textContent: text });
    const panel = document.createElement('details');
    const summary = make('summary', 'What’s nearby?');
    const options = document.createElement('div');
    options.className = 'nearby-options';
    const radius = document.createElement('select');
    radius.replaceChildren(...[5, 15, 25, 50].map(km => new Option(km + ' km', km, km === 15, km === 15)));
    const filter = document.createElement('select');
    filter.append(new Option('All lists', ''));
    const labelRadius = make('label', 'Radius');
    const labelFilter = make('label', 'List');
    labelRadius.append(radius);
    labelFilter.append(filter);
    options.append(labelRadius, labelFilter);
    const list = make('ul', '');
    const note = make('p', '');
    note.setAttribute('role', 'status');
    const more = make('button', 'Show more nearby sites');
    more.type = 'button';
    more.hidden = true;
    panel.append(summary, options, note, list, more);
    container.append(panel);
    let rows = [];
    let limit = 12;
    let request = 0;
    let loaded = false;

    function render() {
      const matches = filter.value ? rows.filter(({ item }) => item.categories.includes(filter.value)) : rows;
      note.textContent = matches.length
        ? matches.length.toLocaleString() + ' nearby · straight-line distances'
        : 'No sites found within this radius.';
      list.replaceChildren(...matches.slice(0, limit).map(({ item, distance }) => {
        const row = make('li', '');
        const link = make('a', item.name || 'Unnamed site');
        link.href = siteHref(item, filter.value || undefined);
        const value = distance < 1 ? Math.round(distance * 1000) + ' m' : distance.toFixed(1) + ' km';
        row.append(link, ' · ' + value);
        return row;
      }));
      more.hidden = matches.length <= limit;
    }

    async function load() {
      const turn = ++request;
      note.textContent = 'Looking for nearby sites…';
      list.replaceChildren();
      more.hidden = true;
      try {
        const found = await nearby(site, Number(radius.value));
        if (turn !== request) return;
        loaded = true;
        rows = found;
        const previous = filter.value;
        const keys = [...new Set(rows.flatMap(({ item }) => item.categories))];
        keys.sort((a, b) => label(a).localeCompare(label(b)));
        filter.replaceChildren(new Option('All lists', ''), ...keys.map(key => new Option(label(key), key)));
        filter.value = keys.includes(previous) ? previous : '';
        limit = 12;
        render();
      } catch {
        if (turn === request) note.textContent = 'Could not load nearby sites. Change the radius or reopen this section to retry.';
      }
    }

    panel.addEventListener('toggle', () => { if (panel.open && !loaded) load(); });
    radius.addEventListener('change', load);
    filter.addEventListener('change', () => { limit = 12; render(); });
    more.addEventListener('click', () => { limit += 12; render(); });
  }

  return { manifest, reset, label, forLists, fullSite, byIdentity, search, normalize,
    saveResults, savedResults, resultSites, siteHref, nearbyPanel };
})();
