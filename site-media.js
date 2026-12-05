const SiteMedia = (() => {
'use strict';

function wikiApi(params, host = 'en.wikipedia.org') {
  return `https://${host}/w/api.php?` + new URLSearchParams({ ...params, format: 'json', origin: '*' });
}

function readJson(url, signal) {
  return fetch(url, { signal }).then(response => {
    if (!response.ok) throw new Error(`Media request failed (${response.status})`);
    return response.json();
  });
}

function preferredArticle(source) {
  try {
    const link = new URL(source);
    if (link.hostname === 'en.wikipedia.org' && link.pathname.startsWith('/wiki/')) {
      return decodeURIComponent(link.pathname.slice(6)).replaceAll('_', ' ');
    }
  } catch { /* the record has no usable Wikipedia link */ }
  return '';
}

function distKm(lat1, lng1, lat2, lng2) {
  const R = 6371, toRad = d => d * Math.PI / 180;
  const a = Math.sin(toRad(lat2 - lat1) / 2) ** 2 +
            Math.cos(toRad(lat1)) * Math.cos(toRad(lat2)) * Math.sin(toRad(lng2 - lng1) / 2) ** 2;
  return 2 * R * Math.asin(Math.sqrt(a));
}
// Golden-angle hue stepping gives well-separated, stable colors.
// Google list titles often mix scripts and suffixes — reduce to a searchable name.
function cleanName(name) {
  let s = String(name || '').split(/[,|–—]/)[0];
  s = s.replace(/[^A-Za-z0-9\s'&().-]/g, ' ').replace(/\s+/g, ' ').trim();
  if (s.length < 3) s = String(name || '').replace(/[^A-Za-z0-9\s'&().-]/g, ' ').trim();
  return s.slice(0, 80);
}

// Words that carry no location-specific signal — matching only these means "no match".
const GENERIC_WORDS = new Set(('temple temples fort forts mandir masjid mosque mosques palace palaces ' +
  'site sites ancient old ruin ruins cave caves kila qila garh church tomb tombs dargah gurudwara ' +
  'monument monastery stupa vav baoli bawri stepwell kund lake bridge bridges arch arches gate ghat ' +
  'tank tower minar chhatri samadhi shrine rock hill statue memorial museum park garden house building ' +
  'shiva shiv mahadev vishnu laxmi lakshmi narayan narayana hanuman ganesh ganesha ram rama krishna ' +
  'devi mata parvati durga khandoba mallanna mallikarjuna venkateswara balaji tirupati jagannath ' +
  'vithoba panduranga ayyappa mahalakshmi padmavati dattatreya guruvayur yallamma yellamma mailar ' +
  'mailara virabhadra bhadrakali mariamman angalamman ' +
  'swami baba sant shi sri shri sree ji thakur maharaj rani raja king queen ' +
  'kingdom north south east west new the and for near').split(' '));

// A text-search match this far from the place (km) is considered a different
// place that happens to share a name — reject it. Correct matches are almost
// always within a few km; 25 km leaves generous slack for coordinate drift.
const MAX_MATCH_KM = 25;

// Titles like "Kapal Kundala (1939 film)" or "X (novel)" are works of art,
// not places — never match them, even when the name overlaps.
const NON_PLACE_TITLE = /\((?:19|20)\d\d film\)|\b(?:film|movie|novel|novella|book|song|album|tv series|television series|opera|play|comic|manga)\b/i;

function nameTokens(q) {
  return q.toLowerCase().split(/[^a-z0-9]+/).filter(w => w.length > 2);
}
function matchScore(title, tokens) {
  // full-word matching: "kund" must NOT match inside "kundala"
  const words = new Set(title.toLowerCase().split(/[^a-z0-9]+/));
  let d = 0, g = 0;
  tokens.forEach(w => { if (words.has(w)) (GENERIC_WORDS.has(w) ? g++ : d++); });
  return { d, g };
}
// A nearby/shared-distinctive-word match is trustworthy; a text match needs more agreement.
const okNearby = s => s.d >= 1 || (s.d === 0 && s.g >= 2);
const okText = s => s.d >= 2 || (s.d >= 1 && s.g >= 1);

async function wikiSummary(q, lat, lng, preferred, request) {
  const tokens = nameTokens(q);
  const rank = s => s.d * 2 + s.g;

  async function summary(title) {
    const data = await request(wikiApi({
      action: 'query', prop: 'extracts|pageimages|pageprops|info|coordinates', ppprop: 'disambiguation',
      coprimary: 'primary', coprop: 'type',
      exintro: '1', explaintext: '1', exsentences: '3', piprop: 'name|thumbnail',
      pithumbsize: '700', inprop: 'url', redirects: '1', titles: title, formatversion: '2',
    })).catch(() => null);
    const page = data?.query?.pages?.[0];
    if (!page || page.missing || 'disambiguation' in (page.pageprops || {})
        || (!page.extract && !page.thumbnail)) return null;
    return {
      title: page.title, extract: page.extract, thumbnail: page.thumbnail, pageimage: page.pageimage,
      point: page.coordinates?.[0],
      content_urls: { desktop: { page: page.fullurl } },
    };
  }

  if (preferred) {
    const exact = await summary(preferred);
    if (exact) return exact;
  }
  if (!tokens.length || !Number.isFinite(lat) || !Number.isFinite(lng)) return null;

  // 1) Articles NEAR the place — proximity disambiguates generic names like "Shiv Mandir".
  try {
    const geo = await request(`https://en.wikipedia.org/w/api.php?action=query&list=geosearch`
      + `&gscoord=${lat}|${lng}&gsradius=10000&gslimit=10&format=json&origin=*`);
    const cands = (geo.query && geo.query.geosearch || [])
      .map(g => ({ title: g.title, distm: g.dist, s: matchScore(g.title, tokens) }))
      .filter(c => okNearby(c.s) && !NON_PLACE_TITLE.test(c.title))
      .sort((a, b) => rank(b.s) - rank(a.s) || a.distm - b.distm);
    for (const c of cands) { const sum = await summary(c.title); if (sum) return sum; }
  } catch (e) { /* fall through to text search */ }

  // 2) Full-text fallback, with a stricter bar so obscure names match nothing rather than the wrong thing.
  const searchTitles = async qs => {
    const out = [];
    for (const query of qs) {
      try {
        const s = await request(`https://en.wikipedia.org/w/api.php?action=query&list=search`
          + `&srsearch=${encodeURIComponent(query)}&srlimit=10&format=json&origin=*`);
        (s.query && s.query.search || []).forEach(h => out.push(h.title));
      } catch (e) { /* try next query */ }
    }
    return [...new Set(out)];
  };

  const dist = tokens.filter(w => !GENERIC_WORDS.has(w));
  const intitle = [];
  if (dist.length) {
    intitle.push(dist.map(w => 'intitle:' + w).join(' '));
    if (dist.length > 1) intitle.push('intitle:' + dist[0]);
  }
  const textCands = (await searchTitles([q, ...intitle]))
    .map(title => ({ title, s: matchScore(title, tokens) }))
    .filter(c => okText(c.s) && !NON_PLACE_TITLE.test(c.title))
    .sort((a, b) => rank(b.s) - rank(a.s));

  // Verify by geography: the matched article must actually be near the place
  // (a Karachi temple must not match a Maharashtra one). Articles without
  // coordinates are accepted only on a very strong name match.
  const coords = await fetchCoords(textCands.map(c => c.title), request).catch(() => ({}));
  const verified = textCands.filter(c => {
    const co = coords[c.title];
    if (co) return distKm(co.lat, co.lon, lat, lng) <= MAX_MATCH_KM;
    return okText(c.s); // no coordinates to check: trust the strict name bar
  });
  for (const c of verified) { const sum = await summary(c.title); if (sum) return sum; }

  return null;
}

// Coordinates of Wikipedia articles, keyed by (normalized) title.
async function fetchCoords(titles, request) {
  if (!titles.length) return {};
  const d = await request(`https://en.wikipedia.org/w/api.php?action=query&prop=coordinates&colimit=max`
    + `&titles=${titles.map(encodeURIComponent).join('|')}&format=json&origin=*`);
  const out = {};
  Object.values(d.query && d.query.pages || {}).forEach(pg => {
    if (pg.coordinates && pg.coordinates[0]) out[pg.title] = pg.coordinates[0];
  });
  return out;
}


const PHOTO_FILE = /\.(jpe?g|png|webp)$/i;
const NON_PHOTO = /(?:logo|icon|symbol|seal|flag|locator map|location map|map of)/i;
const imageProps = {
  prop: 'imageinfo', iiprop: 'url|size|extmetadata',
  iiextmetadatafilter: 'Artist|Attribution|LicenseShortName|LicenseUrl', iiurlwidth: '640',
};

function safeText(html) {
  const parsed = new DOMParser().parseFromString(html || '', 'text/html');
  return (parsed.body.textContent || '').replace(/\s+/g, ' ').trim();
}

function imageRecords(data) {
  return Object.values(data?.query?.pages || {}).flatMap(page => {
    const image = page.imageinfo?.[0];
    if (!image || !PHOTO_FILE.test(page.title) || NON_PHOTO.test(page.title)) return [];
    return [{
      name: page.title.replace(/^File:/, '').replace(/\.[a-z0-9]+$/i, '').replaceAll('_', ' '),
      thumb: image.thumburl || image.url,
      full: image.url,
      size: image.size,
      page: image.descriptionurl,
      artist: safeText(image.extmetadata?.Artist?.value),
      attribution: safeText(image.extmetadata?.Attribution?.value),
      license: safeText(image.extmetadata?.LicenseShortName?.value),
      licenseUrl: image.extmetadata?.LicenseUrl?.value,
    }];
  });
}

async function articleImages(wiki, request) {
  const data = await request(wikiApi({ action: 'query', prop: 'images', titles: wiki.title, imlimit: 'max' }));
  const articleFiles = Object.values(data?.query?.pages || {}).flatMap(page => (page.images || []).map(im => im.title));
  const cover = wiki.pageimage && 'File:' + wiki.pageimage;
  const names = [...new Set([cover, ...articleFiles].filter(name => name && PHOTO_FILE.test(name) && !NON_PHOTO.test(name)))].slice(0, 8);
  if (!names.length) return [];
  const files = await request(wikiApi({ action: 'query', titles: names.join('|'), ...imageProps }));
  const photos = imageRecords(files);
  const coverName = cover?.replace(/^File:/, '').replace(/\.[a-z0-9]+$/i, '');
  return photos.sort((a, b) => Number(b.name === coverName) - Number(a.name === coverName));
}

async function commonsPhotos(q, request) {
  const data = await request(wikiApi({
    action: 'query', generator: 'search', gsrnamespace: '6', gsrsearch: q, gsrlimit: '8', ...imageProps,
  }, 'commons.wikimedia.org'));
  return imageRecords(data);
}

// Key by coordinates and identifier as well as name so similarly named sites share no photos.
const detailsCache = new Map();
const CACHE_VERSION = 'he-site-media-wiki-4:';
function cacheGet(key) {
  if (detailsCache.has(key)) return detailsCache.get(key);
  try { return JSON.parse(localStorage.getItem(CACHE_VERSION + key)); } catch { return null; }
}
function cacheSet(key, data) {
  if (detailsCache.size >= 80) detailsCache.delete(detailsCache.keys().next().value);
  detailsCache.set(key, data);
  try { localStorage.setItem(CACHE_VERSION + key, JSON.stringify(data)); } catch { /* storage unavailable */ }
}

let googlePhotosAvailable = true;

async function googlePlace(site, pid, signal, includeAddress, includeNearby) {
  if (!googlePhotosAvailable) return {};
  if (!pid && (!site.name || !Number.isFinite(site.lat) || !Number.isFinite(site.lng))) return {};
  const params = new URLSearchParams({
    pid: pid || '', name: site.name || '', lat: site.lat ?? '', lng: site.lng ?? '',
  });
  if (includeAddress) params.set('address', '1');
  if (includeNearby) params.set('nearby', '1');
  try {
    const response = await fetch('api/place-photos?' + params, { signal, cache: 'no-store' });
    if ([404, 501].includes(response.status)) googlePhotosAvailable = false;
    if (!response.ok || !response.headers.get('Content-Type')?.includes('application/json')) return {};
    return await response.json();
  } catch {
    return {};
  }
}

function googlePhotoCredit(authors = []) {
  const credit = document.createDocumentFragment();
  credit.append('Google Maps');
  for (const author of authors) {
    if (!author.displayName) continue;
    credit.append(' · ');
    const raw = author.uri || '';
    const url = raw.startsWith('//') ? 'https:' + raw : raw;
    if (/^https?:\/\//i.test(url)) {
      const link = document.createElement('a');
      link.href = url;
      link.textContent = author.displayName;
      link.target = '_blank';
      link.rel = 'noopener noreferrer';
      credit.append(link);
    } else {
      credit.append(author.displayName);
    }
  }
  return credit;
}

async function loadSiteMedia(site, signal, {
  includeBoth = false, includeAddress = false, includeNearby = false, cacheWikimedia = true, googleInfo,
} = {}) {
  const query = cleanName(site.name);
  const pid = site.google_place_id || site.pid || site.place_id || site.url?.match(/1s(0x[0-9a-fA-F]+:0x[0-9a-fA-F]+)/)?.[1];
  const key = JSON.stringify([site.ext_id || pid, site.lat, site.lng, query, site.source_url]);
  const cached = cacheWikimedia ? cacheGet(key) : null;
  const request = url => readJson(url, signal);
  const [wiki, google] = await Promise.all([
    cached?.wiki || wikiSummary(query, site.lat, site.lng, preferredArticle(site.source_url), request).catch(() => null),
    googleInfo || googlePlace(site, pid, signal, includeAddress, includeNearby),
  ]);
  const gphotos = (google.photos || []).slice(0, 8);
  let photos = cached?.photos || null;
  if ((includeBoth || !gphotos.length) && !photos && !signal?.aborted) {
    photos = wiki ? await articleImages(wiki, request).catch(() => []) : [];
    if (!photos.length) {
      const distinctive = nameTokens(query).filter(word => !GENERIC_WORDS.has(word));
      if (wiki || distinctive.length >= 2) {
        photos = await commonsPhotos(wiki?.title || query, request).catch(() => []);
      }
    }
    if (!photos.length && wiki?.thumbnail?.source) {
      const file = wiki.pageimage?.replaceAll(' ', '_');
      photos = [{ name: wiki.title, thumb: wiki.thumbnail.source, full: wiki.thumbnail.source,
        page: file ? 'https://commons.wikimedia.org/wiki/File:' + encodeURIComponent(file)
          : wiki.content_urls.desktop.page }];
    }
  }
  if (cacheWikimedia && !signal?.aborted && (wiki || photos?.length)) cacheSet(key, { wiki, photos });
  return { wiki, photos: photos || [], gphotos, address: google.address || '', nearby: google.nearby };
}

function galleryPhotos(site, info) {
  const imageUrl = url => /^https?:\/\//i.test(url || '') ? url : '';
  const siteName = site.name?.trim() || 'Unnamed site';
  let mapsSource = imageUrl(info.nearby?.source_url);
  if (!info.nearby && Number.isFinite(site.lat) && Number.isFinite(site.lng)) {
    const params = new URLSearchParams({ api: '1', query: site.lat + ',' + site.lng });
    mapsSource = 'https://www.google.com/maps/search/?' + params;
  }
  const google = (info.gphotos || []).map((photo, index) => {
    const ref = encodeURIComponent(photo.ref);
    return {
      id: photo.ref,
      name: (info.nearby?.name || siteName) + ' · Google Maps photo ' + (index + 1),
      google: true, authors: photo.authors, nearby: info.nearby, source: mapsSource,
      thumb: 'api/photo?ref=' + ref + '&w=650',
      full: 'api/photo?ref=' + ref + '&w=1600',
    };
  });
  const wiki = (info.photos || []).map(photo => ({
    ...photo,
    id: photo.full || photo.thumb,
    name: photo.name || siteName,
    thumb: imageUrl(photo.thumb), full: imageUrl(photo.full), page: imageUrl(photo.page),
  })).filter(photo => photo.thumb && (photo.page || photo.full));
  return [...google, ...wiki];
}

function satelliteMapUrl(site, embed = false) {
  if (!Number.isFinite(site.lat) || !Number.isFinite(site.lng)) return '';
  const point = site.lat + ',' + site.lng;
  const zoom = '21';
  if (embed) {
    return 'https://www.google.com/maps?' + new URLSearchParams({
      q: point, ll: point, t: 'k', z: zoom, output: 'embed',
    });
  }
  return 'https://www.google.com/maps/@?' + new URLSearchParams({
    api: '1', map_action: 'map', center: point, zoom, basemap: 'satellite',
  });
}

function photoCredit(photo) {
  const credit = photo.google ? googlePhotoCredit(photo.authors) : document.createDocumentFragment();
  function appendSource(label, url) {
    if (!/^https?:\/\//i.test(url || '')) {
      credit.append(label);
      return;
    }
    const link = document.createElement('a');
    link.href = url;
    link.textContent = label;
    link.target = '_blank';
    link.rel = 'noopener noreferrer';
    credit.append(link);
  }

  if (photo.nearby) {
    const { name, distance_m, source_url } = photo.nearby;
    credit.append(' · Nearby spot · ');
    const label = Number.isFinite(distance_m) ? name + ' (' + distance_m.toLocaleString() + ' m away)' : name;
    appendSource(label, source_url);
  } else if (!photo.google) {
    if (photo.artist) credit.append(photo.artist + ' · ');
    appendSource(photo.license || 'Photo source', photo.page || photo.full);
  }
  return credit;
}

return { cleanName, distKm, loadSiteMedia, googlePhotoCredit, galleryPhotos, satelliteMapUrl, photoCredit };
})();
