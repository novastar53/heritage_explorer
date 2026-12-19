'use strict';

const xatraBasemaps = new Map([
  ['timeline', 'Xatra · Timeline (600 BCE–1947 CE)'],
  ['nations_indic', 'Xatra · Ancient nations'],
  ['admin_india_2', 'Xatra · Districts'],
]);

function xatraRegion(id, name, bounds, geometry) {
  return { id, name, bounds: [bounds.getWest(), bounds.getSouth(), bounds.getEast(), bounds.getNorth()], geometry };
}

function xatraGroup(id, name, subdivisions) {
  const bounds = [Infinity, Infinity, -Infinity, -Infinity];
  for (const region of subdivisions) {
    bounds[0] = Math.min(bounds[0], region.bounds[0]);
    bounds[1] = Math.min(bounds[1], region.bounds[1]);
    bounds[2] = Math.max(bounds[2], region.bounds[2]);
    bounds[3] = Math.max(bounds[3], region.bounds[3]);
  }
  return { id, name, bounds, subdivisions };
}

function xatraName(name) {
  return name.replace(/([a-z])([A-Z])/g, '$1 $2');
}

function buildXatraBasemap(payload, key) {
  const shapes = L.layerGroup();
  const labels = L.layerGroup();
  const labelLocations = [];
  const nations = [];
  const countries = new Map();
  const renderer = L.canvas({ pane: 'xatraShapes', padding: .4 });
  const geometry = payload.geometry_registry;
  const sources = {
    nations_indic: '<a href="https://xatra.indike.org/nations_indic">Ancient nations by srajma · Xatra</a>',
    admin_india_2: '<a href="https://xatra.indike.org/admin_india_2">Districts by srajma · Xatra</a>',
  };
  shapes.options.attribution = `${sources[key]} · <a href="https://gadm.org/">GADM</a>`;
  const options = { pane: 'xatraShapes', renderer, interactive: false };

  for (const flag of payload.flags.flags) {
    if (!geometry[flag.geom_id]) continue;
    const mutedFill = flag.classes?.includes('wild-tracts') ? '#999' : flag.classes?.includes('names-unknown') ? '#777' : null;
    const layer = L.geoJSON(geometry[flag.geom_id], {
      ...options,
      style: { color: '#634f47', fillColor: mutedFill || flag.color, weight: 1, fillOpacity: .46 },
    }).addTo(shapes);
    const bounds = layer.getBounds();
    if (!bounds.isValid()) continue;
    const name = flag.display_label || flag.label;
    nations.push(xatraRegion(flag.label, name, bounds, geometry[flag.geom_id]));
    const location = flag.centroid ? L.latLng(flag.centroid) : bounds.getCenter();
    labelLocations.push({ location, bounds, name });
  }

  for (const admin of payload.admins) {
    L.geoJSON(geometry[admin.geom_id], {
      ...options,
      style: feature => ({ color: '#69574a', weight: .8, fillColor: feature.properties._color, fillOpacity: .32 }),
      onEachFeature(feature, layer) {
        const bounds = layer.getBounds();
        const props = feature.properties;
        const name = props[`NAME_${admin.level}`];
        if (!name || !bounds.isValid()) return;
        labelLocations.push({ location: bounds.getCenter(), bounds, name: xatraName(name) });

        if (!countries.has(props.COUNTRY)) countries.set(props.COUNTRY, new Map());
        const groups = countries.get(props.COUNTRY);
        if (!groups.has(props.GID_1)) groups.set(props.GID_1, { name: xatraName(props.NAME_1), districts: new Map() });
        const group = groups.get(props.GID_1);
        const id = props[`GID_${admin.level}`];
        group.districts.set(id, xatraRegion(id, xatraName(name), bounds, feature.geometry));
      },
    }).addTo(shapes);
  }

  const rivers = L.layerGroup(payload.rivers.filter(river => geometry[river.geom_id]).map(river =>
    L.geoJSON(geometry[river.geom_id], {
      pane: 'riversPane', interactive: false,
      style: { color: '#44798a', opacity: .68, weight: 1.7 },
    })));

  function updateLabels(map) {
    labels.clearLayers();
    const districtMap = key === 'admin_india_2';
    if (map.getZoom() < (districtMap ? 7 : 4)) return;
    const viewport = map.getBounds();
    const used = [];
    for (const { location, bounds, name } of labelLocations) {
      if (!viewport.contains(location)) continue;
      const width = Math.min(190, 12 + name.length * 6);
      const span = map.project(bounds.getNorthEast()).subtract(map.project(bounds.getSouthWest()));
      if (span.x < width * .7 || Math.abs(span.y) < 14) continue;
      const p = map.latLngToContainerPoint(location);
      if (used.some(([other, otherWidth]) => Math.abs(p.y - other.y) < 16 && Math.abs(p.x - other.x) < (width + otherWidth) / 2)) continue;
      used.push([p, width]);
      const text = document.createElement('span');
      text.textContent = name;
      L.marker(location, {
        pane: 'xatraLabels', interactive: false, keyboard: false,
        icon: L.divIcon({ className: 'xatra-region-label', html: text, iconSize: [0, 0] }),
      }).addTo(labels);
    }
  }

  const districts = Array.from(countries, ([country, states]) => xatraGroup(country, xatraName(country),
    Array.from(states, ([id, state]) => xatraGroup(id, state.name, [...state.districts.values()]))));
  return { shapes, labels, rivers, updateLabels, filters: { nations, countries: districts } };
}
