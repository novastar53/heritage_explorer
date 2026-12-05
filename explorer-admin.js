'use strict';

const subdivisionLabels = {
  AFG: ['Province', 'District'], BGD: ['Division', 'District'], BTN: ['Dzongkhag', 'Gewog'],
  IND: ['State or union territory', 'District'], LKA: ['Province', 'District'],
  NPL: ['Province', 'Local unit'], PAK: ['Province or territory', 'District'],
};
const modernCountries = [
  ['AFG', 'Afghanistan'], ['BGD', 'Bangladesh'], ['BTN', 'Bhutan'], ['IND', 'India'],
  ['NPL', 'Nepal'], ['PAK', 'Pakistan'], ['LKA', 'Sri Lanka'],
].map(([id, name]) => ({ id, name }));
const xatraSubdivisionLabels = {
  Afghanistan: subdivisionLabels.AFG, Bangladesh: subdivisionLabels.BGD, Bhutan: subdivisionLabels.BTN,
  India: subdivisionLabels.IND, Nepal: ['Development region', 'District'], Pakistan: subdivisionLabels.PAK,
  SriLanka: ['District', 'Divisional secretariat'],
};
const geographyParams = {
  modern: { country: 'country', region: 'region', district: 'district' },
  nations_indic: { region: 'nation' },
  admin_india_2: { country: 'xCountry', region: 'xRegion', district: 'xDistrict' },
};

function insideBounds(bounds, x, y) {
  return x >= bounds[0] && y >= bounds[1] && x <= bounds[2] && y <= bounds[3];
}

function insideRing(ring, x, y) {
  let inside = false;
  for (let i = 0, previous = ring.length - 1; i < ring.length; previous = i++) {
    const [ax, ay] = ring[previous], [bx, by] = ring[i];
    if ((ay > y) !== (by > y) && x < ax + (bx - ax) * (y - ay) / (by - ay)) inside = !inside;
  }
  return inside;
}

function containsSite(region, site) {
  const { lng, lat } = site;
  if (!insideBounds(region.bounds, lng, lat)) return false;
  if (!region.geometry) return region.subdivisions.some(item => containsSite(item, site));
  const { type, coordinates } = region.geometry;
  const polygons = type === 'Polygon' ? [coordinates] : coordinates;
  return polygons.some(([outer, ...holes]) => insideRing(outer, lng, lat)
    && !holes.some(hole => insideRing(hole, lng, lat)));
}

function createAdminFilter(savedParams, onChange) {
  const country = document.getElementById('adminCountry');
  const state = document.getElementById('adminRegion');
  const district = document.getElementById('adminDistrict');
  const status = document.getElementById('adminStatus');
  const credit = document.getElementById('adminCredit');
  const modernData = new Map();
  const selections = new Map(Object.entries(geographyParams).map(([mode, params]) => [mode,
    Object.fromEntries(Object.entries(params).map(([field, param]) => [field, savedParams.get(param) || ''])),
  ]));
  let mode = 'modern';
  let catalog = null;
  let active = selections.get(mode);
  let regions = [];
  let selected = [];
  let members = new WeakMap();
  let request = 0;

  function optionsFor(select, items, description, chosen, allLabel = 'All') {
    select.previousElementSibling.textContent = description;
    select.replaceChildren(new Option(allLabel, ''), ...[...items]
      .sort((a, b) => a.name.localeCompare(b.name))
      .map(item => new Option(item.name, item.id)));
    select.value = items.some(item => item.id === chosen) ? chosen : '';
    select.parentElement.hidden = !items.length;
    return select.value;
  }

  function changed(fit) {
    const region = regions.find(item => item.id === active.region);
    const leaf = region?.subdivisions?.find(item => item.id === active.district);
    selected = leaf ? [leaf] : region ? [region] : active.country ? regions : [];
    members = new WeakMap();
    onChange(fit);
  }

  function updateDistrict(chosen) {
    const region = regions.find(item => item.id === state.value);
    const labels = mode === 'modern' ? subdivisionLabels[active.country] : xatraSubdivisionLabels[active.country];
    active.district = optionsFor(district, region?.subdivisions || [], labels?.[1] || 'Subdivision', chosen);
  }

  function showRegions(chosen, sub) {
    const labels = mode === 'modern' ? subdivisionLabels[active.country] : xatraSubdivisionLabels[active.country];
    active.region = optionsFor(state, regions, labels?.[0] || 'Region', chosen);
    updateDistrict(sub);
  }

  async function selectCountry(chosen, sub, fit) {
    const id = ++request;
    regions = [];
    state.parentElement.hidden = district.parentElement.hidden = credit.hidden = true;
    status.textContent = '';
    const code = active.country;
    if (!code) {
      changed(fit);
      return;
    }
    if (mode === 'admin_india_2') {
      regions = catalog.countries.find(item => item.id === code)?.subdivisions || [];
      showRegions(chosen, sub);
      changed(fit);
      return;
    }
    status.textContent = 'Loading boundaries…';
    if (!modernData.has(code)) {
      modernData.set(code, fetch(`admin-boundaries/${code}.json`).then(response => {
        if (!response.ok) throw new Error(`HTTP ${response.status}`);
        return response.json();
      }).catch(error => {
        modernData.delete(code);
        throw error;
      }));
    }
    try {
      const data = await modernData.get(code);
      if (id !== request) return;
      regions = data.regions;
      showRegions(chosen, sub);
      credit.hidden = false;
      status.textContent = '';
    } catch (error) {
      if (id !== request) return;
      console.error('Could not load subdivisions', error);
      country.value = '';
      Object.assign(active, { country: '', region: '', district: '' });
      status.textContent = 'Boundaries unavailable. Select the country again to retry.';
    }
    changed(fit);
  }

  country.addEventListener('change', () => {
    active.country = country.value;
    active.region = active.district = '';
    selectCountry('', '', Boolean(country.value));
  });
  state.addEventListener('change', () => {
    active.region = state.value;
    if (mode !== 'nations_indic') updateDistrict('');
    changed(Boolean(state.value) || Boolean(active.country));
  });
  district.addEventListener('change', () => {
    active.district = district.value;
    changed(true);
  });

  return {
    setBasemap(key, data = null) {
      const next = Object.hasOwn(geographyParams, key) ? key : 'modern';
      if (next === mode && catalog === data && request) return;
      ++request;
      mode = next;
      catalog = data;
      active = selections.get(mode);
      regions = [];
      country.parentElement.hidden = state.parentElement.hidden = district.parentElement.hidden = credit.hidden = true;
      status.textContent = '';
      if (mode === 'nations_indic' && data) {
        regions = data.nations;
        active.region = optionsFor(state, regions, 'Historical region', active.region, 'All historical regions');
        changed(false);
      } else if (mode === 'modern' || data) {
        active.country = optionsFor(country, data?.countries || modernCountries, 'Country', active.country, 'All countries');
        selectCountry(active.region, active.district, false);
        if (mode === 'modern' && active.country) changed(false);
      } else {
        changed(false);
      }
    },
    addToUrl(params) {
      for (const [field, param] of Object.entries(geographyParams[mode])) {
        if (active[field]) params.set(param, active[field]);
      }
    },
    predicate() {
      if (!selected.length) return () => true;
      return site => {
        if (!members.has(site)) members.set(site, selected.some(region => containsSite(region, site)));
        return members.get(site);
      };
    },
    geometry() {
      return active.region ? selected[0]?.geometry : null;
    },
  };
}
