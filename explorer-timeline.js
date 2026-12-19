'use strict';

// Xatra political timeline (600 BCE–1947 CE), drawn as the Timeline basemap.
// Data comes from processed/xatra-timeline.json.gz (built by build_xatra_timeline.py).
const XatraTimeline = (() => {
  const PALETTE = [
    '#d77554', '#4baba5', '#9ea94b', '#b978ae', '#7e93d4',
    '#d1ac47', '#5bb582', '#ca6573', '#4c98cc', '#ab874b',
    '#9d77c5', '#cf7642', '#76a65a', '#d5969c', '#5894a8',
  ];
  const STATUS_LABELS = {
    control: 'Direct control', contested: 'Contested', claimed: 'Claimed',
    influence: 'Sphere of influence', ascendancy: 'Wider ascendancy',
    interpolated: 'Interpolated territory', region: 'Historical region',
    sphere: 'Cultural / political sphere', revenue: 'Revenue rights', occupation: 'Occupation',
  };
  const PRIORITY = { region: -3, sphere: -2, interpolated: -1, revenue: 1, ascendancy: 2, occupation: 3 };

  function hashColor(id) {
    let hash = 0;
    for (const char of id || '') hash = (hash * 31 + char.charCodeAt(0)) >>> 0;
    return PALETTE[hash % PALETTE.length];
  }

  function yearLabel(year) {
    return `${Math.abs(year).toLocaleString()} ${year < 0 ? 'BCE' : 'CE'}`;
  }

  function rangeLabel([start, end]) {
    const last = (end - 1) || -1;
    return start === last ? yearLabel(start) : `${yearLabel(start)} – ${yearLabel(last)}`;
  }

  function eraForYear(year) {
    if (year < 600) return 'ancient';
    if (year < 1200) return 'early-medieval';
    if (year < 1750) return 'late-medieval';
    return 'colonial';
  }

  function pointInRing(lat, lng, ring) {
    let inside = false;
    for (let i = 0, j = ring.length - 1; i < ring.length; j = i++) {
      const [xi, yi] = ring[i], [xj, yj] = ring[j];
      if ((yi > lat) !== (yj > lat) && lng < ((xj - xi) * (lat - yi)) / (yj - yi) + xi) inside = !inside;
    }
    return inside;
  }

  function decodeShape(shape) {
    const [, , path, units = 100] = shape;
    const coordinates = [];
    for (const part of path.split('Z')) {
      const body = part.replace(/^M/, '').trim();
      if (!body) continue;
      const ring = body.split(' ').map(pair => {
        const [x, y] = pair.split(',');
        // GeoJSON coordinates are [lng, lat]; Xatra's SVG path stores [lng*1000, -lat*1000].
        return [Number(x) / units, -Number(y) / units];
      });
      if (ring.length >= 3) coordinates.push(ring);
    }
    return coordinates.length ? { type: 'Polygon', coordinates } : null;
  }

  async function loadTimeline() {
    const response = await fetch('processed/xatra-timeline.json.gz');
    if (!response.ok) throw new Error('Could not load the Xatra timeline pack');
    return new Response(response.body.pipeThrough(new DecompressionStream('gzip'))).json();
  }

  function create({ map, escapeHtml, initialYear, initialFilterSites = true, onChange, onClose }) {
    const $ = id => document.getElementById(id);
    const bar = $('timelineBar');
    const playBtn = $('timelinePlay');
    const prevBtn = $('timelinePrev');
    const nextBtn = $('timelineNext');
    const dateLabel = $('timelineDate');
    const chapterSelect = $('timelineChapter');
    const filterSites = $('timelineFilterSites');
    const closeBtn = $('timelineClose');
    const slider = $('timelineYear');
    const status = $('timelineStatus');

    const shapesLayer = L.layerGroup().addTo(map);
    const capitalsLayer = L.layerGroup().addTo(map);
    const labelsLayer = L.layerGroup().addTo(map);
    const renderer = L.svg({ pane: 'timelineShapes', padding: 0.25 });
    const popup = L.popup({ maxWidth: 320 });
    const shapeCache = new Map();

    let data = null;
    let loadPromise = null;
    let enabled = false;
    let year = Number.isInteger(initialYear) ? initialYear : -600;
    let lastRegionKey = '';
    let currentRegions = [];
    let currentHeads = new Map();
    let playing = false;
    let playTimer = null;
    let playDue = 0;

    filterSites.checked = initialFilterSites;
    slider.value = String(year);
    shapesLayer.options.pane = 'timelineShapes';
    capitalsLayer.options.pane = 'timelineShapes';
    labelsLayer.options.pane = 'timelineLabels';

    function load() {
      if (!loadPromise) {
        status.textContent = 'Loading the Xatra timeline…';
        loadPromise = loadTimeline().then(bundle => {
          bundle.regions.forEach((region, index) => { region._i = index; });
          data = bundle;
          slider.min = String(bundle.start);
          slider.max = String(bundle.end);
          year = Math.max(bundle.start, Math.min(bundle.end, year));
          slider.value = String(year);
          chapterSelect.replaceChildren(
            new Option('Jump to a period…', ''),
            ...bundle.chapters.map((chapter, index) =>
              new Option(`${rangeLabel(chapter.period)} · ${chapter.name}`, String(index))),
          );
          status.textContent = '';
        }).catch(error => {
          loadPromise = null;
          throw error;
        });
      }
      return loadPromise;
    }

    function colorOf(id) {
      return data.colors[id] || hashColor(id);
    }

    function blendColors(baseHex, ownHex) {
      const channel = index => Math.round(0.87 * parseInt(baseHex.slice(index, index + 2), 16)
        + 0.13 * parseInt(ownHex.slice(index, index + 2), 16));
      return `rgb(${channel(1)}, ${channel(3)}, ${channel(5)})`;
    }

    function buildHeads(regions) {
      const heads = new Map();
      const divided = new Set();
      for (const region of regions) {
        if (region.status === 'control' || region.status === 'occupation') divided.add(region.id);
        if (!region.status.startsWith('vassal-of:')) continue;
        const parent = region.status.slice(10);
        if (heads.has(region.id) && heads.get(region.id) !== parent) divided.add(region.id);
        heads.set(region.id, parent);
      }
      for (const id of divided) heads.delete(id);
      return heads;
    }

    function headOf(region) {
      let id = region.status.startsWith('vassal-of:') ? region.status.slice(10) : region.id;
      const seen = new Set();
      while (currentHeads.has(id) && !seen.has(id)) {
        seen.add(id);
        id = currentHeads.get(id);
      }
      return id;
    }

    function regionColor(region) {
      const own = colorOf(region.color || region.id);
      const parent = headOf(region);
      return parent === region.id ? own : blendColors(colorOf(parent), own);
    }

    function getShape(index) {
      if (!shapeCache.has(index)) shapeCache.set(index, decodeShape(data.shapes[index]));
      return shapeCache.get(index);
    }

    function regionPosition(region) {
      if (region.pos) return region.pos;
      return region.shape != null ? data.shapes[region.shape][1] : null;
    }

    function regionArea(region) {
      return region.shape != null ? data.shapes[region.shape][0] : 0;
    }

    function statusLabel(region) {
      if (region.status.startsWith('vassal-of:')) {
        const overlord = data.names[region.status.slice(10)] || region.status.slice(10);
        return `Vassal of ${overlord}`;
      }
      return STATUS_LABELS[region.status] || region.status;
    }

    function popupHtml(region) {
      const rulers = data.rulers
        .filter(ruler => ruler.id === region.id && ruler.period[0] <= year && year < ruler.period[1])
        .map(ruler => `<li><b>${escapeHtml(ruler.name)}</b> · ${escapeHtml(rangeLabel(ruler.period))}${ruler.note ? ` <span class="popup-note">${escapeHtml(ruler.note)}</span>` : ''}</li>`)
        .join('');
      const note = region.note ? `<p class="popup-note">${escapeHtml(region.note)}</p>` : '';
      const link = `https://xatra.indike.org/india#${year}`;
      return `<div class="timeline-popup">
        <strong>${escapeHtml(region.name)}</strong>
        <div class="popup-note">${escapeHtml(statusLabel(region))} · ${escapeHtml(region.confidence)} confidence</div>
        <div class="popup-note">${escapeHtml(rangeLabel(region.period))}</div>
        ${note}
        ${rulers ? `<div class="timeline-rulers"><b>Rulers in ${yearLabel(year)}</b><ul>${rulers}</ul></div>` : ''}
        <a href="${link}" target="_blank" rel="noopener">Open ${yearLabel(year)} on Xatra ↗</a>
      </div>`;
    }

    function drawShapes(regions) {
      const key = regions.map(region => region._i).join(',');
      if (key === lastRegionKey) return;
      lastRegionKey = key;
      shapesLayer.clearLayers();
      for (const region of regions) {
        if (region.shape == null) {
          const pos = regionPosition(region);
          if (pos) {
            L.circleMarker(pos, {
              pane: 'timelineShapes', interactive: false, radius: 4, weight: 1.2,
              color: '#fff5d6', fillColor: regionColor(region), fillOpacity: 1,
            }).addTo(shapesLayer);
          }
          continue;
        }
        const geometry = getShape(region.shape);
        if (!geometry) continue;
        const disputed = ['claimed', 'contested', 'influence', 'revenue'].includes(region.status);
        const faint = region.confidence === 'low';
        const fillOpacity = region.status === 'region' ? 0.45
          : region.status === 'ascendancy' ? (faint ? 0.5 : 0.62)
          : disputed ? (region.status === 'revenue' ? 0.42 : faint ? 0.12 : 0.28)
          : faint ? 0.52 : region.confidence === 'medium' ? 0.74 : 0.86;
        const dashArray = region.status === 'ascendancy' ? '7 4'
          : ['region', 'sphere', 'interpolated'].includes(region.status) ? '1 3'
          : disputed ? '4 3'
          : region.status.startsWith('vassal') ? '2 2' : null;
        L.geoJSON(geometry, {
          pane: 'timelineShapes', renderer, interactive: false,
          style: {
            color: disputed ? '#8a5a34' : '#30221f',
            weight: region.status.startsWith('vassal') ? 0.9 : 1.2,
            opacity: 0.82, dashArray,
            fillColor: regionColor(region), fillOpacity,
          },
        }).addTo(shapesLayer);
      }
    }

    function hitRegion(latlng) {
      // Site markers sit above the timeline; if a click reaches the map, pick the topmost polity there.
      for (let i = currentRegions.length - 1; i >= 0; i--) {
        const region = currentRegions[i];
        if (region.shape == null) {
          const pos = regionPosition(region);
          if (pos && map.distance(latlng, pos) <= 8) return region;
          continue;
        }
        const geometry = getShape(region.shape);
        if (geometry && geometry.coordinates.reduce(
          (odd, ring) => pointInRing(latlng.lat, latlng.lng, ring) ? !odd : odd, false,
        )) return region;
      }
      return null;
    }

    function drawCapitals() {
      capitalsLayer.clearLayers();
      for (const capital of data.capitals) {
        if (!(capital.period[0] <= year && year < capital.period[1])) continue;
        L.circleMarker(capital.pos, {
          pane: 'timelineShapes', radius: 2.8, weight: 1.2, color: '#342119', fillColor: '#fff6ca', fillOpacity: 1,
          interactive: false, keyboard: false,
        }).addTo(capitalsLayer);
      }
    }

    function updateLabels() {
      labelsLayer.clearLayers();
      if (!enabled || !data || map.getZoom() < 4) return;
      const viewport = map.getBounds();
      const zoom = map.getZoom();
      const used = [];
      const fits = (point, width) => {
        if (!viewport.contains(point)) return false;
        const px = map.latLngToContainerPoint(point);
        if (used.some(([other, w]) => Math.abs(px.y - other.y) < 16 && Math.abs(px.x - other.x) < (width + w) / 2)) return false;
        used.push([px, width]);
        return true;
      };
      const addLabel = (pos, name, { major = false, capital = false } = {}) => {
        const text = name.split(' (')[0];
        const width = Math.min(200, 12 + text.length * 6.2);
        if (!fits(pos, width)) return false;
        const span = document.createElement('span');
        span.textContent = text;
        L.marker(pos, {
          pane: 'timelineLabels', interactive: false, keyboard: false,
          icon: L.divIcon({
            className: 'xatra-region-label' + (major ? ' timeline-major' : '') + (capital ? ' timeline-capital' : ''),
            html: span, iconSize: [0, 0],
          }),
        }).addTo(labelsLayer);
        return true;
      };

      const groups = new Map();
      for (const region of currentRegions) {
        if (['region', 'sphere', 'interpolated', 'revenue', 'ascendancy'].includes(region.status)
          || ['claimed', 'contested', 'influence'].includes(region.status)) continue;
        const id = headOf(region);
        const pos = regionPosition(region);
        if (!pos) continue;
        if (!groups.has(id)) groups.set(id, { mass: 0, lat: 0, lng: 0, parts: [], region });
        const group = groups.get(id);
        const area = regionArea(region);
        group.lat += pos[0] * area;
        group.lng += pos[1] * area;
        group.mass += area;
        group.parts.push(region);
      }
      const labelled = new Set();
      for (const [id, group] of [...groups].sort((a, b) => b[1].mass - a[1].mass)) {
        const span = Math.sqrt(group.mass);
        if (span < 3 || !group.parts.some(part => part.id !== id)) continue;
        const center = [group.lat / group.mass, group.lng / group.mass];
        const target = group.parts.sort((a, b) =>
          Math.hypot(...regionPosition(a).map((v, i) => v - center[i]))
          - Math.hypot(...regionPosition(b).map((v, i) => v - center[i])))[0];
        if (addLabel(regionPosition(target), group.region.name, { major: span > 8 })) labelled.add(id);
      }
      for (const region of currentRegions) {
        if (labelled.has(region.id)) continue;
        if (labelled.has(headOf(region)) && zoom < 8) continue;
        if (['ascendancy', 'revenue', 'claimed', 'contested', 'influence'].includes(region.status)) continue;
        const pos = regionPosition(region);
        if (pos && regionArea(region) >= 2.5) addLabel(pos, region.name, { major: regionArea(region) > 14 });
      }
      // Historical regions and cultural spheres only take leftover label space at closer zooms.
      if (zoom >= 6) {
        for (const region of currentRegions) {
          if (!['region', 'sphere'].includes(region.status) || labelled.has(region.id)) continue;
          const pos = regionPosition(region);
          if (pos && regionArea(region) >= 2) addLabel(pos, region.name);
        }
      }
      if (zoom >= 7) {
        for (const capital of data.capitals) {
          if (capital.period[0] <= year && year < capital.period[1] && capital.name) {
            addLabel(capital.pos, capital.name, { capital: true });
          }
        }
      }
    }

    function syncChapterSelect() {
      const index = data.chapters.findIndex(chapter => chapter.period[0] <= year && year < chapter.period[1]);
      chapterSelect.value = index >= 0 ? String(index) : '';
      const chapter = data.chapters.find(item => item.period[0] <= year && year < item.period[1]);
      status.textContent = chapter ? chapter.name : '';
    }

    function render({ force = false } = {}) {
      dateLabel.textContent = yearLabel(year);
      slider.value = String(year);
      if (force) lastRegionKey = '';
      if (!data) return;
      currentRegions = data.regions
        .filter(region => region.period[0] <= year && year < region.period[1])
        .sort((a, b) => (PRIORITY[a.status] ?? (['claimed', 'contested', 'influence'].includes(a.status) ? 1 : 0))
          - (PRIORITY[b.status] ?? (['claimed', 'contested', 'influence'].includes(b.status) ? 1 : 0))
          || regionArea(b) - regionArea(a));
      currentHeads = buildHeads(currentRegions);
      drawShapes(currentRegions);
      drawCapitals(currentRegions);
      updateLabels();
      syncChapterSelect();
      onChange({ enabled, year, era: filterSites.checked ? eraForYear(year) : 'all' });
    }

    function setYear(nextYear, options) {
      if (!data) { year = nextYear; return; }
      year = Math.max(data.start, Math.min(data.end, nextYear));
      if (map.hasLayer(popup)) map.closePopup(popup);
      render(options);
    }

    function pause() {
      playing = false;
      clearTimeout(playTimer);
      playBtn.textContent = '▶';
      playBtn.setAttribute('aria-label', 'Play timeline');
    }

    function play() {
      if (playing || !data) return;
      if (year >= data.end) setYear(data.start);
      playing = true;
      playBtn.textContent = '⏸';
      playBtn.setAttribute('aria-label', 'Pause timeline');
      playDue = performance.now();
      const step = () => {
        if (!playing) return;
        if (year >= data.end) { pause(); return; }
        playDue = Math.max(playDue + 140, performance.now());
        playTimer = setTimeout(() => {
          setYear(year === -1 ? 1 : year + 1);
          step();
        }, playDue - performance.now());
      };
      step();
    }

    async function setEnabled(next, { notify = true } = {}) {
      enabled = next;
      bar.hidden = !next;
      if (!next) {
        pause();
        map.closePopup();
        shapesLayer.clearLayers();
        capitalsLayer.clearLayers();
        labelsLayer.clearLayers();
        lastRegionKey = '';
        if (notify) onChange({ enabled, year, era: 'all' });
        return;
      }
      try {
        await load();
        if (!enabled) return;
        map.closePopup();
        render({ force: true });
      } catch (error) {
        console.error('Could not load the Xatra timeline', error);
        status.textContent = 'Could not load the Xatra timeline. Try selecting it again.';
      }
    }

    map.on('click', event => {
      if (!enabled || !data) return;
      const region = hitRegion(event.latlng);
      if (region) popup.setLatLng(event.latlng).setContent(popupHtml(region)).openOn(map);
    });
    closeBtn.addEventListener('click', () => (onClose ? onClose() : setEnabled(false)));
    playBtn.addEventListener('click', () => (playing ? pause() : play()));
    prevBtn.addEventListener('click', () => { pause(); setYear(year === 1 ? -1 : year - 1); });
    nextBtn.addEventListener('click', () => { pause(); setYear(year === -1 ? 1 : year + 1); });
    slider.addEventListener('input', () => {
      pause();
      const next = Number(slider.value);
      setYear(next || (year < 0 ? 1 : -1));
    });
    chapterSelect.addEventListener('change', () => {
      pause();
      const chapter = data?.chapters[Number(chapterSelect.value)];
      if (chapter) setYear(chapter.period[0]);
      chapterSelect.blur();
    });
    filterSites.addEventListener('change', () => {
      onChange({ enabled, year, era: filterSites.checked && data ? eraForYear(year) : 'all' });
    });
    document.addEventListener('keydown', event => {
      if (!enabled || event.ctrlKey || event.metaKey || event.altKey) return;
      const tag = event.target.tagName;
      if (['INPUT', 'SELECT', 'TEXTAREA', 'BUTTON'].includes(tag) || event.target.isContentEditable) return;
      if (event.key === 'ArrowRight' || event.key === 'ArrowLeft') {
        event.preventDefault();
        pause();
        const step = event.shiftKey ? 25 : 1;
        setYear(year + (event.key === 'ArrowRight' ? step : -step));
      } else if (event.key === ' ') {
        event.preventDefault();
        playing ? pause() : play();
      }
    });

    return {
      setEnabled,
      updateLabels,
      get enabled() { return enabled; },
      get year() { return year; },
    };
  }

  return { create, eraForYear };
})();
