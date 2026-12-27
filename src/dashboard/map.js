"use strict";
/* The network map. Uses the helpers of the page and of network.js. */
const HOME = [[48.8566, 2.3522], 12];
const saved = (key, other) => { try { return JSON.parse(localStorage.getItem(key)) ?? other; } catch { return other; } };
const options = {modes: [], stops: true, gps: false, delay: false, dark: matchMedia('(prefers-color-scheme:dark)').matches, ...saved('mapOptions', {})};
const keepOptions = () => localStorage.setItem('mapOptions', JSON.stringify(options));

let map, renderer, vehicleLayer, stopLayer, pathLayer, gpsLayer, pickLayer, hereLayer;
let mapTicket = 0, mapLine = null, selected = null, following = false, panning = false, lastDraw = 0, drawnPath = '';
const markers = new Map();

function initMap() {
  if (map) { map.invalidateSize(); return; }
  const view = saved('mapView', HOME);
  map = L.map('map', {preferCanvas: true}).setView(view[0], view[1]);
  L.tileLayer('https://tile.openstreetmap.org/{z}/{x}/{y}.png', {maxZoom: 19, referrerPolicy: 'strict-origin-when-cross-origin',
    attribution: '© contributeurs <a href="https://www.openstreetmap.org/copyright" rel="noreferrer">OpenStreetMap</a>'}).addTo(map);
  renderer = L.canvas({padding: .3});
  [pathLayer, pickLayer, stopLayer, vehicleLayer, gpsLayer, hereLayer] = Array.from({length: 6}, () => L.layerGroup().addTo(map));
  map.on('moveend', () => {
    // Following a vehicle moves the map at each frame: the regular refresh is enough then
    if (panning) return;
    const c = map.getCenter();
    localStorage.setItem('mapView', JSON.stringify([[c.lat, c.lng], map.getZoom()]));
    loadMap();
  });
  map.on('dragstart', () => { if (following) { following = false; loadPanel(); } });
  map.on('locationfound', e => {
    hereLayer.clearLayers();
    L.circle(e.latlng, {radius: e.accuracy, weight: 1, color: '#257de0', fillOpacity: .12, interactive: false}).addTo(hereLayer);
    L.circleMarker(e.latlng, {radius: 7, color: '#fff', weight: 2, fillColor: '#257de0', fillOpacity: 1}).bindTooltip('Vous êtes ici').addTo(hereLayer);
  });
  map.on('locationerror', () => $('mapInfo').textContent = 'Position refusée ou indisponible.');
  applyOptions();
  renderModes();
  requestAnimationFrame(animate);
}
const mapShown = () => map && $('map').offsetParent !== null;
/* Metro, RER and tram before the buses. */
const lineRank = l => [1, 2, 0, 3].indexOf(l.kind) >>> 0;

function applyOptions() {
  $('showStops').checked = options.stops;
  $('showGps').checked = options.gps;
  $('byDelay').checked = options.delay;
  $('darkMap').checked = options.dark;
  $('mapWrap').classList.toggle('darkmap', options.dark);
  $('delayLegend').hidden = !options.delay;
}
function renderModes() {
  $('mapModes').innerHTML = MODES.map((m, i) => '<button data-mapmode="' + i + '" aria-pressed="' + options.modes.includes(i) + '">' + m[0] + '</button>').join('');
}

/* ---- Vehicles ---- */
const delayColor = s => s == null ? ['#777777', '#ffffff'] : s >= 300 ? ['#dc3c3d', '#ffffff'] : s >= 60 ? ['#fbb315', '#0b0b0b'] : s <= -60 ? ['#257de0', '#ffffff'] : ['#0aac23', '#0b0b0b'];
function lookOf(v, labelled) {
  const [color, ink] = options.delay ? delayColor(v.delay) : [v.color, v.ink];
  const image = !options.delay && picto(v.line);
  return {labelled, color, ink, image, key: [labelled, color, image].join()};
}
function makeMarker(v, look, place) {
  if (!look.labelled) return L.circleMarker(place, {renderer, radius: 4, color: '#000', weight: .5, fillColor: look.color, fillOpacity: 1});
  const face = look.image ? '<img class="pin-picto" src="' + look.image + '" alt="' + esc(v.short) + '">'
    : '<div class="pin" style="background:' + esc(look.color) + ';color:' + esc(look.ink) + '">' + esc(v.short) + '</div>';
  return L.marker(place, {icon: L.divIcon({className: 'vehicle', iconSize: [0, 0], html: face + '<i class="dir" hidden></i>'})});
}
/* Where a vehicle is on its way `elapsed` seconds after it was read, and its heading. */
function along(entry, elapsed) {
  const t = entry.track, last = t.length - 1, x = Math.max(0, elapsed / entry.step);
  const i = Math.min(last - 1, Math.floor(x)), k = Math.min(1, x - i);
  const a = t[i], b = t[i + 1];
  const north = b[0] - a[0], east = (b[1] - a[1]) * .66;
  return {lat: a[0] + (b[0] - a[0]) * k, lon: a[1] + (b[1] - a[1]) * k,
    heading: north || east ? Math.atan2(east, north) * 180 / Math.PI : null};
}
/* Positions come from the clock, so that a tab left aside is right again at once. */
function animate(now) {
  requestAnimationFrame(animate);
  if (now - lastDraw < 100 || !mapShown()) return;
  lastDraw = now;
  for (const entry of markers.values()) {
    if (entry.track.length < 2) continue;
    const elapsed = (performance.now() - entry.at) / 1000;
    const p = along(entry, elapsed);
    // The small correction between two readings is eased over one second
    const ease = Math.max(0, 1 - elapsed);
    entry.marker.setLatLng([p.lat + entry.off[0] * ease, p.lon + entry.off[1] * ease]);
    if (p.heading != null) head(entry, p.heading);
  }
  const followed = following && selected?.type === 'trip' && markers.get(selected.id);
  if (followed) {
    panning = true;
    map.panTo(followed.marker.getLatLng(), {animate: false});
    panning = false;
  }
}
function head(entry, degrees) {
  const arrow = entry.marker.getElement?.()?.querySelector('.dir');
  if (!arrow || (entry.heading != null && Math.abs(entry.heading - degrees) < 4)) return;
  entry.heading = degrees;
  arrow.hidden = false;
  arrow.style.transform = 'rotate(' + Math.round(degrees) + 'deg) translateY(-17px)';
}
const tipOf = v => '<b>' + esc(v.short) + '</b> ' + esc(v.headsign) + '<br>' + source('live') + ' ' + late(v.delay) + '<br><span class="muted">position estimée</span>';

function placeVehicles(rows, step) {
  // Few enough vehicles are drawn with their line number, the others as dots
  const labelled = rows.length <= 250 && map.getZoom() >= 13;
  const seen = new Set();
  for (const [trip, lat, lon, short, color, ink, delay, headsign, line, track] of rows) {
    seen.add(trip);
    const v = {short, color, ink, delay, headsign, line};
    const look = lookOf(v, labelled);
    let entry = markers.get(trip);
    const before = entry?.marker.getLatLng();
    const fresh = entry && performance.now() - entry.at < 8000;
    if (entry && entry.look !== look.key) { vehicleLayer.removeLayer(entry.marker); entry = null; }
    if (!entry) {
      const marker = makeMarker(v, look, [lat, lon]);
      marker.on('click', () => pick('trip', trip)).bindTooltip('', {direction: 'top', offset: [0, -10]}).addTo(vehicleLayer);
      entry = {marker, look: look.key};
      markers.set(trip, entry);
    }
    // A jump too long to be a correction is not eased
    const near = fresh && before && map.distance(before, [lat, lon]) < 200;
    Object.assign(entry, {track: track.length > 1 ? track : [[lat, lon]], step, at: performance.now(), heading: null,
      off: near ? [before.lat - lat, before.lng - lon] : [0, 0]});
    if (entry.track.length < 2) entry.marker.setLatLng([lat, lon]);
    else if (near) entry.marker.setLatLng(before);
    else entry.marker.setLatLng([lat, lon]);
    entry.marker.setTooltipContent(tipOf(v));
  }
  for (const [trip, entry] of markers) if (!seen.has(trip)) { vehicleLayer.removeLayer(entry.marker); markers.delete(trip); }
}

async function loadMap() {
  if (!mapShown()) return;
  const ticket = ++mapTicket, b = map.getBounds(), zoom = map.getZoom();
  const kinds = options.modes.flatMap(i => MODES[i][1]);
  const d = await api('map?bbox=' + [b.getSouth(), b.getWest(), b.getNorth(), b.getEast()].map(v => v.toFixed(5))
    + '&line=' + q(mapLine?.id || '') + '&kinds=' + kinds + (zoom >= 15 && options.stops ? '&stops=1' : ''));
  if (ticket !== mapTicket) return;
  if (!d) return $('mapInfo').textContent = 'Réseau en cours de chargement…';
  placeVehicles(d.vehicles, d.step);
  stopLayer.clearLayers();
  for (const [id, lat, lon, name] of d.stops) L.circleMarker([lat, lon], {renderer, radius: 5, color: '#333', weight: 1.5, fillColor: '#fff', fillOpacity: 1})
    .bindTooltip(esc(name)).on('click', () => pick('stop', id)).addTo(stopLayer);
  $('mapInfo').textContent = num(d.vehicles.length) + ' véhicules à l\'écran sur ' + num(d.total) + ' suivis · positions estimées à partir des horaires temps réel'
    + (d.vehicles.length > 900 ? ' · zoomez pour les voir avancer' : '')
    + (options.stops && zoom < 15 ? ' · zoomez pour voir les arrêts' : '');
  await loadPanel();
}
async function loadGps() {
  if (!map) return;
  if (!options.gps) { gpsLayer.clearLayers(); $('gpsInfo').textContent = ''; return; }
  const d = await api('gps');
  if (!d || !options.gps) return;
  gpsLayer.clearLayers();
  for (const v of d.vehicles) L.circleMarker([v.lat, v.lon], {renderer, radius: 7, color: '#d6007f', weight: 3, fillColor: '#fff', fillOpacity: 1})
    .bindTooltip('<b>GPS · ' + esc(v.network) + '</b><br>' + esc(v.label || 'véhicule') + (v.route ? '<br><span class="muted">' + esc(v.route) + '</span>' : '') + '<br>relevé à ' + clock(v.at)).addTo(gpsLayer);
  $('gpsInfo').textContent = 'GPS (cerclés de rose) : ' + d.networks.map(n => n.name + ' ' + (n.error ? 'indisponible' : n.count)).join(' · ');
}

/* ---- The panel of what was clicked ---- */
function pick(type, id) {
  selected = {type, id};
  following = false;
  drawnPath = '';
  pickLayer.clearLayers();
  $('mapPanel').hidden = false;
  $('mapPanel').innerHTML = loading;
  loadPanel();
}
function unpick() {
  selected = null;
  following = false;
  drawnPath = '';
  pickLayer.clearLayers();
  $('mapPanel').hidden = true;
}
async function loadPanel() {
  if (!selected) return;
  const asked = selected;
  const d = await api(asked.type + '?id=' + q(asked.id));
  if (selected !== asked) return;
  const close = '<button class="close" data-panel="close" title="Fermer" aria-label="Fermer">×</button>';
  if (!d) return fill($('mapPanel'), close + '<p class="muted">Plus publié.</p>');
  if (asked.type === 'trip') tripPanel(d, close); else stopPanel(d, close);
}
function tripPanel(d, close) {
  const now = serverNow(), color = d.line?.color || '#666666';
  const upcoming = d.calls.filter(c => !c.skipped && (c.departure || c.arrival) >= now);
  if (following && !markers.has(d.trip)) following = false;
  fill($('mapPanel'), close + '<div class="row">' + badge(d.line) + '<h2>' + esc(d.headsign) + '</h2></div>'
    + '<div class="row gap">' + (d.realtime ? source('live') + pill(d.delay) : source('plan'))
    + (d.canceled ? '<span class="pill bad">supprimé</span>' : '') + '</div>'
    + '<div class="row gap"><button data-panel="follow" aria-pressed="' + following + '">' + (following ? '◉ Suivi en cours' : '◎ Suivre') + '</button>'
    + '<button data-trip="' + esc(d.trip) + '">Course complète</button></div>'
    + '<ol class="next" style="--line-color:' + esc(color) + '">' + upcoming.slice(0, 7).map(c => {
      const expected = c.arrival || c.departure, planned = c.plannedArrival || c.plannedDeparture;
      return '<li><button class="link" data-panel="stop" data-id="' + esc(c.id) + '">' + esc(c.name) + '</button><b>' + at(expected) + '</b>'
        + (c.predicted && planned ? pill(expected - planned) : '') + '</li>';
    }).join('') + '</ol>' + (upcoming.length > 7 ? '<p class="muted">et ' + (upcoming.length - 7) + ' arrêt(s) de plus</p>' : upcoming.length ? '' : '<p class="muted">Course terminée.</p>'));
  const path = d.path || d.calls.map(c => [c.lat, c.lon]);
  if (drawnPath !== d.trip) {
    drawnPath = d.trip;
    pickLayer.clearLayers();
    L.polyline(path, {renderer, color, weight: 5, opacity: .8, interactive: false}).addTo(pickLayer);
    for (const c of d.calls) L.circleMarker([c.lat, c.lon], {renderer, radius: 4, color, weight: 2, fillColor: '#fff', fillOpacity: 1})
      .bindTooltip(esc(c.name)).on('click', () => pick('stop', c.id)).addTo(pickLayer);
  }
}
function stopPanel(d, close) {
  const now = serverNow();
  fill($('mapPanel'), close + '<h2>' + esc(d.name) + '</h2><div class="row gap links">' + [...d.lines].sort((a, b) => lineRank(a) - lineRank(b) || natural.compare(a.short, b.short)).slice(0, 16).map(badge).join('') + '</div>'
    + (d.alerts.length ? '<p class="gap">' + state('warn', d.alerts.length + ' perturbation(s)') + '</p>' : '')
    + '<ul class="departures">' + board(d.passages, now).slice(0, 8).map(g => '<li>' + badge(g.line)
      + '<button class="link" data-trip="' + esc(g.next[0].trip) + '">' + esc(g.headsign) + '</button><span>' + g.next.slice(0, 2).map(p => {
        const seconds = (p.expected || p.planned) - now;
        return '<b class="k-' + (p.predicted ? 'live' : 'plan') + '">' + (seconds < 60 ? '<1' : seconds < 5400 ? Math.round(seconds / 60) : clock(p.expected || p.planned)) + '</b>';
      }).join(' · ') + ' <small>min</small></span></li>').join('') + '</ul>'
    + (d.passages.length ? '' : '<p class="muted">Aucun départ prévu.</p>')
    + '<div class="row gap"><button data-stop="' + esc(d.id) + '">Fiche de l\'arrêt</button></div>');
  if (drawnPath !== d.id) {
    drawnPath = d.id;
    pickLayer.clearLayers();
    L.circleMarker([d.lat, d.lon], {renderer, radius: 11, color: '#257de0', weight: 4, fillOpacity: 0, interactive: false}).addTo(pickLayer);
  }
}
/* From a trip sheet: go to the vehicle and stay on it. */
function followTrip(id, lat, lon) {
  $('tripDialog').close();
  show('Carte');
  map.setView([lat, lon], Math.max(16, map.getZoom()), {animate: false});
  pick('trip', id);
  following = true;
}

/* ---- One line only ---- */
async function mapOnLine(id) {
  unpick();
  pathLayer.clearLayers();
  mapLine = id ? {id} : null;
  $('mapFilter').hidden = !id;
  if (id) {
    const d = await api('line?id=' + q(id));
    if (d && mapLine?.id === id) {
      $('mapFilter').innerHTML = '<span class="muted">Ligne affichée :</span>' + badge(d.line) + '<b>' + esc(d.line.long || '') + '</b><button data-panel="allLines">× Toutes les lignes</button>';
      for (const path of d.paths) L.polyline(path, {renderer, color: d.line.color, weight: 4, opacity: .75, interactive: false}).addTo(pathLayer);
      if (d.paths.flat().length) map.fitBounds(L.latLngBounds(d.paths.flat()));
    }
  }
  loadMap();
}

/* ---- One search box for lines and stops ---- */
let finds = [], findTicket = 0, findTimer;
async function findOnMap() {
  const text = $('mapFind').value.trim(), ticket = ++findTicket;
  if (!text) return suggest([]);
  if (!lines.length) lines = (await api('lines'))?.lines || [];
  const needle = text.toLowerCase();
  const exact = l => l.short.toLowerCase() === needle;
  const found = lines.filter(l => l.short.toLowerCase().startsWith(needle) || (needle.length > 2 && String(l.long).toLowerCase().includes(needle)))
    .sort((a, b) => exact(b) - exact(a) || lineRank(a) - lineRank(b) || natural.compare(a.short, b.short)).slice(0, 7).map(l => ({line: l}));
  const stops = text.length < 2 ? [] : ((await api('stops?q=' + q(text)))?.stops || []).slice(0, 7).map(s => ({stop: s}));
  if (ticket === findTicket) suggest([...found, ...stops]);
}
const face = l => picto(l.id) ? '<img class="sug-picto" src="' + picto(l.id) + '" alt="' + esc(l.short) + '">'
  : '<span class="sug-line" style="background:' + esc(l.color) + ';color:' + esc(l.text) + '">' + esc(l.short || '?') + '</span>';
function suggest(list) {
  finds = list;
  $('mapSuggest').hidden = !$('mapFind').value.trim();
  $('mapSuggest').innerHTML = list.map((f, i) => '<button data-find="' + i + '">' + (f.line
    ? face(f.line) + '<span>' + esc(f.line.long || f.line.short) + ' <small>' + esc(f.line.agency || '') + '</small></span>'
    : '<span class="sug-stop">●</span><span>' + esc(f.stop.name) + '</span>' + f.stop.lines.slice(0, 5).map(face).join('')) + '</button>').join('')
    || '<p class="muted">Rien ne correspond.</p>';
}
function choose(found) {
  if (!found) return;
  $('mapSuggest').hidden = true;
  $('mapFind').value = '';
  $('mapFind').blur();
  if (found.line) return mapOnLine(found.line.id);
  map.setView([found.stop.lat, found.stop.lon], 17);
  pick('stop', found.stop.id);
}

$('mapFind').oninput = () => { clearTimeout(findTimer); findTimer = setTimeout(findOnMap, 200); };
$('mapFind').onkeydown = e => {
  if (e.key === 'Enter') choose(finds[0]);
  if (e.key === 'Escape') { $('mapFind').value = ''; suggest([]); }
};
document.addEventListener('click', e => {
  if (!e.target.closest('.finder')) $('mapSuggest').hidden = true;
  if (!e.target.closest('.layers')) $('layers').open = false;
  const b = e.target.closest('[data-find],[data-mapmode],[data-panel],[data-follow],[data-mapact]');
  if (!b) return;
  const d = b.dataset;
  if (d.find) choose(finds[+d.find]);
  else if (d.mapmode) {
    const i = +d.mapmode;
    options.modes = options.modes.includes(i) ? options.modes.filter(m => m !== i) : [...options.modes, i];
    keepOptions(); renderModes(); loadMap();
  } else if (d.follow) {
    const [id, lat, lon] = JSON.parse(d.follow);
    followTrip(id, lat, lon);
  } else if (d.panel === 'close') unpick();
  else if (d.panel === 'follow') { following = !following; if (following && map.getZoom() < 15) map.setZoom(15); loadPanel(); }
  else if (d.panel === 'stop') pick('stop', d.id);
  else if (d.panel === 'allLines') mapOnLine('');
  else if (d.mapact === 'locate') map.locate({setView: true, maxZoom: 16});
  else if (d.mapact === 'home') { following = false; map.setView(HOME[0], HOME[1]); }
  else if (d.mapact === 'full') document.fullscreenElement ? document.exitFullscreen() : $('mapWrap').requestFullscreen?.();
});
for (const [id, key] of [['showStops', 'stops'], ['showGps', 'gps'], ['byDelay', 'delay'], ['darkMap', 'dark']]) {
  $(id).onchange = () => {
    options[key] = $(id).checked;
    keepOptions(); applyOptions();
    if (key === 'gps') loadGps(); else loadMap();
  };
}
document.addEventListener('fullscreenchange', () => map?.invalidateSize());
document.addEventListener('visibilitychange', () => { if (!document.hidden && $('auto').checked) loadMap(); });
