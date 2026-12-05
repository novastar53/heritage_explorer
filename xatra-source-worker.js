'use strict';

const clippingUrl = 'https://cdn.jsdelivr.net/npm/polygon-clipping@0.15.7/dist/polygon-clipping.umd.min.js';
const clippingIntegrity = 'sha384-2gzcIyrtB96QDjrxsFcJ1O461CWiXJ8fiHgIkJLwTgy4WTktHXTOXt4dviXz9Y5Q';

async function fetchSource(url, options) {
  const response = await fetch(url, { signal: AbortSignal.timeout(45000), ...options });
  if (!response.ok) throw new Error(`HTTP ${response.status} loading ${url}`);
  return response;
}

async function loadFiles(base, names) {
  const files = new Map();
  const pending = [...new Set(names)];
  async function loadNext() {
    while (pending.length) {
      const name = pending.shift();
      const response = await fetchSource(new URL(name, base));
      const source = await response.json();
      if (!Array.isArray(source.features)) throw new Error(`Invalid Xatra boundary file ${name}`);
      files.set(name, source.features);
    }
  }
  await Promise.all(Array.from({ length: Math.min(pending.length, 6) }, loadNext));
  return files;
}

function matchesGadm(id, key) {
  return id === key || id?.startsWith(`${key}_`) || id?.startsWith(`${key}.`);
}

function buildDistricts(definition, files, geometry) {
  const assignedColors = new Map();
  return definition.admins.map(({ gadm_key, level, file, color_by_level }, index) => {
    const geom_id = `districts-${index}`;
    const idField = `GID_${level}`;
    const colorField = `GID_${Math.min(level, color_by_level)}`;
    const features = files.get(file).filter(({ properties }) =>
      level === 0 || !gadm_key.includes('.') || matchesGadm(properties[idField], gadm_key));
    if (features.length === 0) throw new Error(`Missing Xatra districts for ${gadm_key}`);
    for (const { properties } of features) {
      const group = properties[colorField];
      if (!group) continue;
      if (!assignedColors.has(group)) {
        assignedColors.set(group, definition.colors[assignedColors.size % definition.colors.length]);
      }
      properties._color = assignedColors.get(group);
    }
    geometry[geom_id] = { type: 'FeatureCollection', features };
    return { gadm_key, level, geom_id };
  });
}

async function loadClipping() {
  const response = await fetchSource(clippingUrl, { integrity: clippingIntegrity });
  const url = URL.createObjectURL(await response.blob());
  try {
    importScripts(url);
    return self.polygonClipping;
  } finally {
    URL.revokeObjectURL(url);
  }
}

function gadmPolygons(features, key, level) {
  const coordinates = [];
  for (const feature of features) {
    if (level && !matchesGadm(feature.properties[`GID_${level}`], key)) continue;
    const { type, coordinates: rings } = feature.geometry;
    if (type === 'Polygon') coordinates.push(rings);
    else if (type === 'MultiPolygon') coordinates.push(...rings);
  }
  return coordinates;
}

function buildNations(definition, files, geometry, clipping) {
  // Each expression follows its operands in the compiled Xatra territory definitions.
  const values = [];
  for (const [index, [operator, first, second, third]] of definition.nodes.entries()) {
    if (operator === 'gadm') {
      const polygons = gadmPolygons(files.get(first), second, third);
      if (!polygons.length) throw new Error(`Missing Xatra territory ${second}`);
      values[index] = polygons;
    } else if (operator === 'polygon') {
      values[index] = [first];
    } else {
      const a = values[first];
      const b = values[second];
      if (!a.length || !b.length) {
        values[index] = operator === 'intersection' ? [] : operator === 'union' && !a.length ? b : a;
      } else {
        values[index] = clipping[operator](a, b);
      }
    }
  }
  return definition.flags.flatMap(({ geometry: index, ...flag }) => {
    const coordinates = values[index];
    if (!coordinates.length) return [];
    const geom_id = `nation-${index}`;
    geometry[geom_id] = { type: 'MultiPolygon', coordinates };
    return [{ ...flag, geom_id }];
  });
}

async function buildXatraSource(key) {
  const manifest = await (await fetchSource('xatra-sources.json?v=1')).json();
  const definition = manifest[key];
  const geometry_registry = {};
  const payload = { flags: { flags: [] }, admins: [], rivers: [], geometry_registry };
  if (key === 'nations_indic') {
    const names = definition.nodes.filter(node => node[0] === 'gadm').map(node => node[1]);
    const [files, clipping] = await Promise.all([loadFiles(manifest.data, names), loadClipping()]);
    payload.flags.flags = buildNations(definition, files, geometry_registry, clipping);
  } else if (key === 'admin_india_2') {
    const files = await loadFiles(manifest.data, definition.admins.map(admin => admin.file));
    payload.admins = buildDistricts(definition, files, geometry_registry);
  } else {
    throw new Error(`Unknown Xatra basemap ${key}`);
  }
  return payload;
}

self.onmessage = async ({ data: key }) => {
  try {
    self.postMessage({ payload: await buildXatraSource(key) });
  } catch (error) {
    self.postMessage({ error: error.message });
  }
};
