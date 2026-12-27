"use strict";
/* Lines, stops, map and data quality. Uses the helpers of the page. */
const api = async path => {
  const response = await fetch('/dashboard/api/' + path);
  if (response.status === 401) location.reload();
  if (response.status === 404) return null;
  if (!response.ok) throw new Error('HTTP ' + response.status);
  return response.json();
};
const q = encodeURIComponent;
const MODES = [['Métro', [1]], ['RER et train', [2]], ['Tram', [0]], ['Bus', [3]], ['Autres', [4, 5, 6, 7, 11, 12]]];
/* Lines with an official pictogram, by the code ending their id. */
let pictos = new Set();
const picto = id => {
  const code = String(id).split(':').pop();
  return pictos.has(code) ? '/dashboard/picto/' + q(code) : null;
};
const badge = l => {
  if (!l) return '—';
  const image = picto(l.id);
  return image
    ? '<button class="line picto' + (l.kind === 0 ? ' tram' : '') + '" data-line="' + esc(l.id) + '" title="' + esc(l.short) + '"><img src="' + image + '" alt="' + esc(l.short) + '"></button>'
    : '<button class="line" data-line="' + esc(l.id) + '" style="background:' + esc(l.color) + ';color:' + esc(l.text) + '">' + esc(l.short || '?') + '</button>';
};
const late = s => s == null ? '<span class="muted">—</span>' : Math.abs(s) < 60 ? state('good', 'à l\'heure')
  : state(s >= 300 ? 'bad' : s > 0 ? 'warn' : 'good', (s > 0 ? '+' : '−') + Math.round(Math.abs(s) / 60) + ' min');
const at = t => t ? clock(t) : '—';
/* Where a time comes from: a published prediction, the last delay carried over, or the timetable. */
const SOURCES_OF_TIME = {
  live: ['Temps réel', 'Prévision publiée dans le flux', '<path d="M8 10.5a1.5 1.5 0 1 1 0 .01M4.8 8.2a4.5 4.5 0 0 1 6.4 0M2.4 5.8a8 8 0 0 1 11.2 0"/>'],
  guess: ['Estimé', 'Pas de prévision ici : dernier retard connu reporté', '<path d="M2.5 9c1.5-3 4-3 5.5 0s4 3 5.5 0"/>'],
  plan: ['Théorique', 'Horaire du GTFS, sans temps réel', '<circle cx="8" cy="8" r="5.8"/><path d="M8 4.8V8l2.2 1.4"/>'],
};
const source = (kind, short) => {
  const [label, title, path] = SOURCES_OF_TIME[kind];
  return '<span class="src k-' + kind + '" title="' + title + '"><svg viewBox="0 0 16 16" aria-hidden="true">' + path + '</svg>' + (short ? '<span class="sr">' + label + '</span>' : label) + '</span>';
};
const legend = () => '<div class="row legend-src">' + Object.keys(SOURCES_OF_TIME).map(k => source(k) + '<span class="muted">' + SOURCES_OF_TIME[k][1].toLowerCase() + '</span>').join('') + '</div>';
const stopLink = (id, name) => '<button class="link" data-stop="' + esc(id) + '">' + esc(name) + '</button>';
const tripLink = (id, label) => '<button class="link" data-trip="' + esc(id) + '">' + esc(label) + '</button>';
const alertsHtml = list => !list.length ? '' : '<div class="card gap"><h2>Perturbations (' + list.length + ')</h2>' + list.slice(0, 30).map(a =>
  '<details><summary>' + esc(a.effect) + ' · ' + esc(a.header) + '</summary><p class="muted pre">' + esc(a.description.replace(/<[^>]+>/g, ' ')) + '</p></details>').join('') + '</div>';
/* Rewrites a box without closing what the reader opened or moving what they scrolled. */
function fill(box, html) {
  const opened = [...box.querySelectorAll('details')].map(d => d.open);
  const scrolled = [...box.querySelectorAll('.scroll')].map(s => [s.scrollTop, s.scrollLeft]);
  box.innerHTML = html;
  box.querySelectorAll('details').forEach((d, i) => d.open = !!opened[i]);
  box.querySelectorAll('.scroll').forEach((s, i) => { if (scrolled[i]) [s.scrollTop, s.scrollLeft] = scrolled[i]; });
}
const loading = '<p class="muted">Réseau en cours de chargement…</p>';

/* ---- Lines ---- */
let lines = [], mode = 0, lineId = null;
const natural = new Intl.Collator('fr', {numeric: true});
function coverage(tracked, planned) {
  if (!tracked) return planned ? source('plan') : '<span class="muted">—</span>';
  const share = planned ? Math.min(100, Math.round(100 * tracked / planned)) : 100;
  return '<span class="cover">' + source('live', true) + ' ' + num(tracked) + '<span class="meter"><i style="width:' + share + '%"></i></span><span class="muted">' + share + ' %</span></span>';
}
async function loadLines() {
  if (lineId) return loadLine();
  const answer = await api('lines');
  if (!answer) return fill($('lineRows'), loading);
  lines = answer.lines.sort((a, b) => natural.compare(a.short, b.short));
  renderLines();
}
function renderLines() {
  const needle = $('lineSearch').value.toLowerCase();
  const shown = lines.filter(l => needle ? (l.short + ' ' + l.long + ' ' + l.agency + ' ' + l.id).toLowerCase().includes(needle) : MODES[mode][1].includes(l.kind));
  $('modes').innerHTML = MODES.map((m, i) => '<button data-mode="' + i + '" aria-selected="' + (i === mode && !needle) + '">' + m[0] + ' <span class="muted">' + lines.filter(l => m[1].includes(l.kind)).length + '</span></button>').join('');
  const [page, nav] = paged('lines', shown, 25, renderLines);
  fill($('lineRows'), table(['Ligne', 'Nom', 'Opérateur', 'Prévus en ce moment', 'En temps réel', 'Retard moyen', 'Supprimés', 'Alertes'],
    page.map(l => [badge(l), esc(l.long), esc(l.agency), num(l.planned),
      coverage(l.tracked, l.planned), late(l.delay), l.canceled ? num(l.canceled) : '—', l.alerts ? num(l.alerts) : '—']), 'Aucune ligne')
    + nav);
}
/* The plan of a line, drawn left to right. Lanes below the trunk carry their names underneath. */
/* A long station name is set on two lines, cut at the dash or the space nearest its middle. */
function wrap(name) {
  if (name.length <= 17) return [name];
  let cuts = [...name.matchAll(/ - /g)].map(m => [m.index, m.index + 3]);
  if (!cuts.length) cuts = [...name.matchAll(/ |-/g)].map(m => [m.index + (m[0] === '-'), m.index + 1]);
  if (!cuts.length) return [name];
  const [end, start] = cuts.reduce((best, cut) => Math.abs(cut[0] - name.length / 2) < Math.abs(best[0] - name.length / 2) ? cut : best);
  return [name.slice(0, end), name.slice(start)];
}
function linePlan(d, line) {
  const COL = 50, LEFT = 48, {nodes, edges, vehicles} = d;
  if (!nodes.length) return '<p class="muted">Aucun arrêt connu pour cette ligne.</p>';
  const degree = nodes.map(() => [0, 0]);
  for (const [a, b] of edges) { degree[a][1]++; degree[b][0]++; }
  const ending = i => !degree[i][0] || !degree[i][1];
  // The curve stands next to the junction, the long flat run follows the branch
  const curvesEarly = (i, j) => degree[i][1] > 1 && degree[j][0] < 2 ? true : degree[j][0] > 1 && degree[i][1] < 2 ? false
    : Math.abs(nodes[i].lane) < Math.abs(nodes[j].lane);
  const lanes = [...new Set(nodes.map(n => n.lane))].sort((a, b) => a - b);
  const names = nodes.map(n => wrap(n.name));
  // How far the slanted name of a station reaches to the right and up, and its changes down
  const size = i => Math.max(...names[i].map(t => t.length)) * (ending(i) || nodes[i].lines.some(l => l.kind !== 3) ? 6.6 : 6);
  const reach = i => size(i) * .82 + 4, rise = i => 24 + size(i) * .574 + (names[i].length - 1) * 11;
  const depth = n => n.lines.length ? 22 + 21 * Math.ceil(n.lines.length / 2) + (n.more ? 14 : 0) : 12;
  const columns = [LEFT];
  for (let c = 1; c <= Math.max(...nodes.map(n => n.column)); c++) columns[c] = columns[c - 1] + COL;
  // Lanes are placed from the top, each just low enough for its names to clear what hangs above
  const place = () => {
    const rows = new Map();
    lanes.forEach((l, k) => {
      let at = k ? rows.get(lanes[k - 1]) + 58 : 0;
      for (const upper of lanes.slice(0, k)) {
        const hanging = [
          ...nodes.filter(n => n.lane === upper).map(n => [columns[n.column] - 24, columns[n.column] + 24, depth(n)]),
          ...edges.filter(([i, j]) => nodes[i].lane === upper && nodes[j].lane === upper).map(([i, j]) => [columns[nodes[i].column], columns[nodes[j].column], 12]),
        ];
        nodes.forEach((n, i) => {
          if (n.lane !== l) return;
          const left = columns[n.column] - 8, right = columns[n.column] + reach(i);
          for (const [from, to, down] of hanging) {
            if (to < left || from > right) continue;
            const part = Math.min(1, (to - left) / (right - left));
            at = Math.max(at, rows.get(upper) + down + 24 + (rise(i) - 24) * part);
          }
        });
      }
      rows.set(l, at);
    });
    return rows;
  };
  let rows = place();
  const y = n => rows.get(n.lane);
  // A column where lines change lane is made wider, for the curve to stay gentle
  const widths = Array(Math.max(...nodes.map(n => n.column))).fill(COL);
  // Before a branch goes up, the line stays straight long enough to leave the name of the station clear
  // and before one comes down, it passes the names rising from the line it joins
  const lead = (i, j) => {
    if (nodes[j].lane < nodes[i].lane) return Math.max(10, reach(i) * .8 - (curvesEarly(i, j) ? 0 : (nodes[j].column - nodes[i].column - 1) * COL));
    const gap = curvesEarly(i, j) ? nodes[i].column : nodes[j].column - 1;
    return Math.max(10, ...nodes.map((n, k) => n.lane === nodes[j].lane && n.column <= gap ? reach(k) - 4 - (gap - n.column) * COL : 0));
  };
  // All the branches of one fork leave the line at the same place
  const bends = edges.filter(([i, j]) => y(nodes[i]) !== y(nodes[j])).map(([i, j]) => ({i, j, gap: curvesEarly(i, j) ? nodes[i].column : nodes[j].column - 1}));
  const leads = new Map();
  bends.forEach(b => leads.set(b.gap, Math.max(leads.get(b.gap) || 10, lead(b.i, b.j))));
  for (const {i, j, gap} of bends) widths[gap] = Math.max(widths[gap], Math.min(110, Math.abs(y(nodes[j]) - y(nodes[i])) * .45 + 30) + leads.get(gap) - 10);
  widths.forEach((w, c) => columns[c + 1] = columns[c] + w);
  // Once the columns are spread, names reach over fewer neighbours
  rows = place();
  // Both sides of a fork stand as far from the trunk
  const up = rows.get(0) - rows.get(-1), down = rows.get(1) - rows.get(0);
  if (up && down) {
    const far = Math.max(up, down);
    rows.forEach((at, l) => rows.set(l, at + (l >= 0 ? far - up : 0) + (l >= 1 ? far - down : 0)));
  }
  const head = Math.max(...nodes.map((n, i) => rise(i) - rows.get(n.lane)));
  rows.forEach((at, l) => rows.set(l, at + head));
  const height = Math.max(...nodes.map(n => y(n) + depth(n))) + 8;
  const x = n => columns[n.column];
  const width = Math.max(...nodes.map((n, i) => x(n) + reach(i) + 16));
  // Each link is a list of points: the change of lane is a curve next to the stop nearer the trunk
  const shapes = new Map(edges.map(([i, j]) => {
    const a = nodes[i], b = nodes[j], points = [[x(a), y(a)]];
    if (y(a) !== y(b)) {
      const early = curvesEarly(i, j);
      const gap = widths[early ? a.column : b.column - 1];
      const start = early ? x(a) : x(b) - gap, from = start + leads.get(early ? a.column : b.column - 1), to = start + gap - 10, mid = (from + to) / 2;
      for (let k = 0; k <= 24; k++) {
        const t = k / 24, u = 1 - t;
        points.push([u * u * u * from + 3 * u * u * t * mid + 3 * u * t * t * mid + t * t * t * to,
          (u * u * u + 3 * u * u * t) * y(a) + (3 * u * t * t + t * t * t) * y(b)]);
      }
    }
    points.push([x(b), y(b)]);
    return [i + '-' + j, points];
  }));
  const along = (points, ratio) => {
    const lengths = points.slice(1).map((p, i) => Math.hypot(p[0] - points[i][0], p[1] - points[i][1]));
    let left = ratio * lengths.reduce((a, b) => a + b, 0), i = 0;
    while (i < lengths.length - 1 && left > lengths[i]) left -= lengths[i++];
    const t = lengths[i] ? Math.min(1, left / lengths[i]) : 0;
    return [points[i][0] + (points[i + 1][0] - points[i][0]) * t, points[i][1] + (points[i + 1][1] - points[i][1]) * t];
  };
  const color = esc(line.color);
  const links = [...shapes.values()].map(points => '<path d="M' + points.map(p => p[0].toFixed(1) + ' ' + p[1].toFixed(1)).join('L') + '"/>').join('');
  const stops = nodes.map((n, i) => {
    const end = ending(i), major = end || n.lines.some(l => l.kind !== 3);
    const changes = n.lines.map((l, k) => {
      const alone = k === n.lines.length - 1 && !(k % 2);
      const cx = x(n) + (alone ? 0 : k % 2 ? 11.5 : -11.5), cy = y(n) + 30 + Math.floor(k / 2) * 21, image = picto(l.id);
      return image ? '<image href="' + image + '" x="' + (cx - 10.5) + '" y="' + (cy - 8) + '" width="21" height="16"/>'
        : '<rect x="' + (cx - 10.5) + '" y="' + (cy - 8) + '" width="21" height="16" rx="4" fill="' + esc(l.color) + '"/><text class="chg" x="' + cx + '" y="' + (cy + 3.5) + '"' + (l.short.length > 4 ? ' textLength="18" lengthAdjust="spacingAndGlyphs"' : '') + ' style="fill:' + esc(l.text) + '">' + esc(l.short) + '</text>';
    }).join('');
    const more = n.more ? '<text class="chg" x="' + x(n) + '" y="' + (y(n) + 30 + Math.ceil(n.lines.length / 2) * 21) + '" style="fill:#14326e">+' + n.more + '</text>' : '';
    const tie = n.lines.length ? '<path class="tie" d="M' + x(n) + ' ' + (y(n) + 10) + 'V' + (y(n) + 21) + '"/>' : '';
    const dot = end ? '<circle class="hub" cx="' + x(n) + '" cy="' + y(n) + '" r="9.5"/><circle cx="' + x(n) + '" cy="' + y(n) + '" r="4.5" fill="' + color + '"/>'
      : '<circle class="' + (major ? 'hub' : 'halt') + '" cx="' + x(n) + '" cy="' + y(n) + '" r="' + (major ? 8.5 : 5.5) + '"/>';
    const only = n.only ? '<path class="way" d="' + (n.only === 'forward' ? 'M-2.5 -3.5L3.5 0L-2.5 3.5Z' : 'M2.5 -3.5L-3.5 0L2.5 3.5Z') + '" transform="translate(' + x(n) + ' ' + y(n) + ')"/>' : '';
    const tx = x(n) + 1, ty = y(n) - 15;
    return '<g class="stn" data-stop="' + esc(n.id) + '"><title>' + esc(n.name) + (n.only ? ' (un seul sens)' : '') + '</title>'
      + tie + dot + only
      + '<text class="name' + (major ? ' big' : '') + '" x="' + tx + '" y="' + ty + '" transform="rotate(-35 ' + tx + ' ' + ty + ')">'
      + names[i].map((part, k) => '<tspan x="' + tx + '" dy="' + (k ? 12 : -12 * (names[i].length - 1)) + '">' + esc(part) + '</tspan>').join('') + '</text>' + changes + more + '</g>';
  }).join('');
  const buses = vehicles.map(v => {
    const a = nodes[v.from], b = nodes[v.to];
    // Against the direction of the plan, the link is stored the other way round
    const shape = shapes.get(v.from + '-' + v.to), reverse = shapes.get(v.to + '-' + v.from);
    const [px, py] = shape ? along(shape, v.ratio) : reverse ? along(reverse, 1 - v.ratio)
      : [x(a) + (x(b) - x(a)) * v.ratio, y(a) + (y(b) - y(a)) * v.ratio];
    const fill = v.realtime ? delayColor(v.delay)[0] : '#777777';
    const delay = !v.realtime ? 'horaire théorique' : v.delay == null ? 'retard inconnu' : Math.abs(v.delay) < 60 ? 'à l\'heure' : (v.delay > 0 ? '+' : '−') + Math.round(Math.abs(v.delay) / 60) + ' min';
    return '<g class="veh-mark" data-trip="' + esc(v.trip) + '" transform="translate(' + px.toFixed(1) + ' ' + (py + (v.forward ? -7 : 7)).toFixed(1) + ')"><title>Vers ' + esc(v.headsign) + ' · ' + delay + '</title>'
      + '<path d="' + (v.forward ? 'M-8 -6H2L9 0L2 6H-8Z' : 'M8 -6H-2L-9 0L-2 6H8Z') + '" fill="' + fill + '"/></g>';
  }).join('');
  return '<svg class="plan" style="width:' + width + 'px;height:' + height + 'px" viewBox="0 0 ' + width + ' ' + height + '" role="img" aria-label="Plan de la ligne ' + esc(line.short) + '">'
    + '<g fill="none" stroke="' + color + '" stroke-width="16" stroke-linecap="round" stroke-linejoin="round">' + links + '</g>' + stops + buses + '</svg>';
}
const planLegend = '<div class="row legend-src"><span class="dots"><i style="--c:#257de0"></i>en avance <i style="--c:#0aac23"></i>à l\'heure <i style="--c:#fbb315"></i>1 à 5 min <i style="--c:#dc3c3d"></i>5 min et plus <i style="--c:#777"></i>théorique</span>'
  + '<span class="muted">▸ ◂ arrêt desservi dans un seul sens · cliquez un arrêt ou un véhicule</span></div>';
async function loadLine() {
  const d = await api('line?id=' + q(lineId));
  if (!d) return fill($('lineDetail'), loading);
  const l = d.line;
  const [trips, tripsNav] = paged('trips', d.trips, 20, loadLine);
  fill($('lineDetail'), '<div class="row gap"><button data-back="line">← Lignes</button>' + badge({id: l.id, short: l.short, color: l.color, text: l.text_color, kind: l.kind})
    + '<h2>' + esc(l.long) + '</h2><span class="muted">' + esc(l.agency) + '</span><button data-map="' + esc(l.id) + '">Voir sur la carte</button></div>'
    + alertsHtml(d.alerts) + '<div class="card gap"><h2>Plan de la ligne <span class="muted">' + d.diagram.vehicles.length + ' véhicule(s)</span></h2>' + planLegend
    + '<div class="planwrap">' + badge({id: l.id, short: l.short, color: l.color, text: l.text_color, kind: l.kind}) + '<div class="scroll">' + linePlan(d.diagram, l) + '</div></div></div>' + legend()
    + '<div class="card"><h2>Voyages en cours et à venir</h2><div class="scroll tall">' + table(['Départ', 'Arrivée', 'Destination', 'Source', 'Retard', 'État'],
      trips.map(t => [at(t.start), at(t.end), tripLink(t.trip, t.headsign || t.trip), source(t.realtime ? 'live' : 'plan'), t.realtime ? late(t.delay) : '—',
        t.canceled ? state('bad', 'supprimé') : (t.added ? state('warn', 'ajouté') + ' ' : '') + (t.running ? 'en cours' : 'à venir')])) + '</div>' + tripsNav + '</div>');
}
function openLine(id) {
  lineId = id;
  firstPage('trips');
  $('lineList').hidden = !!id;
  $('lineDetail').hidden = !id;
  $('lineDetail').innerHTML = id ? loading : '';
}

/* ---- Stops ---- */
let stopId = null, searched = 0, found = null, foundLines = [], stopMode = -1;
const stored = key => { try { return JSON.parse(localStorage.getItem(key)) || []; } catch { return []; } };
const isFavourite = id => stored('favourites').some(s => s.id === id);
const star = (id, name) => '<button class="star' + (isFavourite(id) ? ' on' : '') + '" data-star="' + esc(id) + '" data-name="' + esc(name) + '" title="Favori" aria-pressed="' + isFavourite(id) + '">' + (isFavourite(id) ? '★' : '☆') + '</button>';
function toggleFavourite(id, name) {
  const list = stored('favourites');
  localStorage.setItem('favourites', JSON.stringify(list.some(s => s.id === id) ? list.filter(s => s.id !== id) : [...list, {id, name}]));
}
function remember(id, name) {
  localStorage.setItem('recent', JSON.stringify([{id, name}, ...stored('recent').filter(s => s.id !== id)].slice(0, 8)));
}
const chips = (title, list) => !list.length ? '' : '<h2 class="gap">' + title + '</h2><div class="cards gap">' + list.map(s =>
  '<div class="stopcard" data-stop="' + esc(s.id) + '">' + star(s.id, s.name) + '<h3>' + esc(s.name) + '</h3></div>').join('') + '</div>';
function renderResults() {
  if (!found) {
    $('stopModes').hidden = true;
    fill($('stopList'), chips('★ Favoris', stored('favourites')) + chips('Consultés récemment', stored('recent'))
      || '<p class="muted">Tapez au moins deux lettres, ou utilisez « Autour de moi ».</p>');
    return;
  }
  const serves = (s, i) => i < 0 || s.lines.some(l => MODES[i][1].includes(l.kind));
  $('stopModes').hidden = false;
  $('stopModes').innerHTML = ['Tous', ...MODES.map(m => m[0])].map((name, i) => '<button data-stopmode="' + (i - 1) + '" aria-selected="' + (stopMode === i - 1) + '">' + name + ' <span class="muted">' + found.filter(s => serves(s, i - 1)).length + '</span></button>').join('');
  const [page, nav] = paged('stops', found.filter(s => serves(s, stopMode)), 18, renderResults);
  fill($('stopList'), (foundLines.length ? '<div class="row gap"><span class="muted">Lignes :</span>' + foundLines.map(badge).join(' ') + '</div>' : '')
    + (page.length ? '<div class="cards">' + page.map(s => '<div class="stopcard" data-stop="' + esc(s.id) + '">' + star(s.id, s.name) + '<h3>' + esc(s.name)
      + (s.metres != null ? ' <span class="muted">' + num(s.metres) + ' m</span>' : '') + '</h3><div class="row">' + s.lines.slice(0, 14).map(badge).join('')
      + (s.lines.length > 14 ? '<span class="muted">+' + (s.lines.length - 14) + '</span>' : '') + '</div></div>').join('') + '</div>' + nav : '<p class="muted">Aucun arrêt trouvé.</p>'));
}
async function findStops(query, lineText) {
  const ticket = ++searched;
  openStop(null);
  firstPage('stops');
  if (!query) { found = null; foundLines = []; return renderResults(); }
  const answer = await api('stops?' + query);
  if (lineText && !lines.length) lines = (await api('lines'))?.lines || [];
  if (ticket !== searched) return;
  if (!answer) return fill($('stopList'), loading);
  found = answer.stops;
  stopMode = -1;
  // A line number typed here leads to the line
  foundLines = lineText ? lines.filter(l => l.short.toLowerCase() === lineText.toLowerCase()).sort((a, b) => [1, 2, 0, 3].indexOf(a.kind) - [1, 2, 0, 3].indexOf(b.kind)).slice(0, 8) : [];
  renderResults();
}
function searchStops() {
  const text = $('stopSearch').value.trim();
  findStops(text.length < 2 ? '' : 'q=' + q(text), text);
}
function nearMe() {
  if (!navigator.geolocation) return fill($('stopList'), '<p class="muted">Ce navigateur ne donne pas de position.</p>');
  navigator.geolocation.getCurrentPosition(
    p => { $('stopSearch').value = ''; findStops('near=' + p.coords.latitude.toFixed(5) + ',' + p.coords.longitude.toFixed(5)); },
    () => fill($('stopList'), '<p class="muted">Position refusée ou indisponible.</p>'));
}

/* The next departures of each line and direction, as on a platform display. */
function board(passages, now) {
  const groups = new Map();
  for (const p of passages) {
    const time = p.expected || p.planned;
    if (p.canceled || p.skipped || time < now - 30) continue;
    const key = p.line.id + '|' + p.headsign;
    if (!groups.has(key)) groups.set(key, {line: p.line, headsign: p.headsign, next: []});
    groups.get(key).next.push(p);
  }
  const rank = l => [1, 2, 0].includes(l.kind) ? [1, 2, 0].indexOf(l.kind) : 3;
  return [...groups.values()].sort((a, b) => rank(a.line) - rank(b.line) || natural.compare(a.line.short, b.line.short) || natural.compare(a.headsign, b.headsign));
}
function renderBoard(d) {
  const now = serverNow();
  const [page, nav] = paged('board', board(d.passages, now), 9, () => renderBoard(d));
  fill($('board'), '<div class="board">' + page.map(g => '<div class="dest" style="--line-color:' + esc(g.line.color) + '"><div class="row">' + badge(g.line) + tripLink(g.next[0].trip, g.headsign) + '</div><div class="waits">'
    + g.next.slice(0, 3).map(p => {
      const time = p.expected || p.planned, seconds = time - now;
      return '<button class="wait" data-trip="' + esc(p.trip) + '" title="' + clock(time) + '"><b>' + (seconds < 60 ? '<1' : seconds < 5400 ? Math.round(seconds / 60) : clock(time)) + (seconds < 5400 ? '<small> min</small>' : '') + '</b>'
        + source(p.predicted ? 'live' : time !== p.planned ? 'guess' : 'plan') + '</button>';
    }).join('') + '</div></div>').join('') + '</div>' + (page.length ? '' : '<p class="muted gap">Aucun départ prévu.</p>') + nav);
}
async function loadStop() {
  if (!stopId) return;
  const d = await api('stop?id=' + q(stopId));
  if (!d) return fill($('stopDetail'), '<p class="muted">Arrêt introuvable, ou réseau en cours de chargement.</p>');
  // The boxes are made once, so that paging and reading survive the refreshes
  if ($('stopDetail').dataset.id !== d.id) {
    $('stopDetail').dataset.id = d.id;
    remember(d.id, d.name);
    $('stopDetail').innerHTML = '<div id="stopHead"></div><h2 class="gap">Prochains départs</h2><div id="board"></div><div id="stopRest"></div>';
  }
  fill($('stopHead'), '<div class="row gap"><button data-back="stop">← Recherche</button><h2>' + esc(d.name) + '</h2>' + star(d.id, d.name) + '<span class="muted mono">' + esc(d.id) + '</span>'
    + '<button data-place="' + d.lat + ',' + d.lon + '">Voir sur la carte</button></div><div class="row gap">' + d.lines.map(badge).join(' ') + '</div>' + alertsHtml(d.alerts) + legend());
  renderBoard(d);
  renderRest(d);
}
function renderRest(d) {
  const [passages, passagesNav] = paged('passages', d.passages, 20, () => renderRest(d));
  const [quays, quaysNav] = paged('quays', d.quays, 10, () => renderRest(d));
  fill($('stopRest'), '<div class="card gap"><h2>Tous les passages (90 min)</h2><div class="scroll">' + table(['Ligne', 'Destination', 'Théorique', 'Prévu', 'Source', 'Quai', 'État'],
    passages.map(p => [badge(p.line), tripLink(p.trip, p.headsign || p.trip), at(p.planned), p.predicted ? '<b>' + at(p.expected) + '</b>' : p.expected && p.expected !== p.planned ? at(p.expected) : '—',
      source(p.predicted ? 'live' : p.expected && p.expected !== p.planned ? 'guess' : 'plan'), esc(p.quay || '—'),
      p.canceled ? state('bad', 'supprimé') : p.skipped ? state('bad', 'arrêt non desservi') : p.predicted ? (p.added ? state('warn', 'ajouté') : late(p.planned ? p.expected - p.planned : null)) : '<span class="muted">—</span>']), 'Aucun passage prévu') + '</div>' + passagesNav + '</div>'
    + '<div class="card"><h2>Quais et points d\'arrêt</h2><div class="scroll">' + table(['Nom', 'Quai', 'Accessible', 'Identifiant'],
      quays.map(s => [esc(s.name), esc(s.platform || '—'), s.wheelchair ? 'oui' : '—', '<span class="mono">' + esc(s.id) + '</span>'])) + '</div>' + quaysNav + '</div>');
}
function openStop(id) {
  stopId = id;
  ['board', 'passages', 'quays'].forEach(firstPage);
  $('stopResults').hidden = !!id;
  $('stopDetail').hidden = !id;
  delete $('stopDetail').dataset.id;
  $('stopDetail').innerHTML = id ? loading : '';
  if (!id) renderResults();
}

/* ---- One trip, over any view ---- */
let tripId = null;
/* Delay of one call, as a coloured pill. */
function pill(seconds) {
  if (seconds == null) return '';
  const minutes = Math.round(seconds / 60);
  const kind = minutes >= 5 ? 'bad' : minutes >= 1 ? 'warn' : minutes <= -1 ? 'early' : 'good';
  return '<span class="pill ' + kind + '">' + (minutes > 0 ? '+' + minutes + ' min' : minutes < 0 ? '−' + -minutes + ' min' : 'à l\'heure') + '</span>';
}
const until = seconds => seconds < 60 ? 'à l\'approche' : 'dans ' + span(seconds);
let tripScrolled = false;
async function loadTrip() {
  if (!tripId) return;
  const d = await api('trip?id=' + q(tripId));
  if (!tripId) return;
  if (!d) return fill($('tripBody'), '<p class="muted">Ce voyage n\'est plus publié.</p>');
  const now = serverNow(), calls = d.calls;
  const left = c => c.departure || c.arrival, reached = c => c.arrival || c.departure;
  // The first served stop not yet left, and whether the vehicle is standing there
  const next = d.canceled ? -1 : calls.findIndex(c => !c.skipped && left(c) >= now);
  const over = !d.canceled && next < 0;
  const standing = next >= 0 && reached(calls[next]) <= now;
  const started = next > 0 || standing;
  const served = calls.filter(c => !c.skipped).length;
  const done = over ? served : calls.filter((c, i) => !c.skipped && i < next).length;
  const color = d.line?.color || '#666666', ink = d.line?.text || '#ffffff';
  const situation = d.canceled ? 'Voyage supprimé' : over ? 'Terminé' : !started ? 'Départ ' + until(reached(calls[next]) - now)
    : standing ? 'À l\'arrêt ' + calls[next].name : 'Vers ' + calls[next].name + ', ' + until(reached(calls[next]) - now);
  const rows = calls.map((c, i) => {
    const passed = over || (next >= 0 && i < next);
    const expected = reached(c), planned = c.plannedArrival || c.plannedDeparture;
    const shifted = c.predicted && planned && Math.abs(expected - planned) >= 60;
    const delay = c.predicted && planned ? expected - planned : null;
    const kind = c.predicted ? 'live' : planned && expected !== planned ? 'guess' : 'plan';
    const vehicle = started && !d.canceled && i === next
      ? '<li class="bus' + (standing ? ' standing' : '') + '"><span class="marker">' + (standing ? '●' : '▼') + '</span>' + esc(situation) + '</li>' : '';
    const tags = (c.skipped ? '<span class="pill bad">non desservi</span>' : '')
      + (c.quay ? '<span class="tag">Quai ' + esc(c.quay) + '</span>' : '')
      + (i === 0 ? '<span class="tag">Départ</span>' : i === calls.length - 1 ? '<span class="tag">Terminus</span>' : '')
      + (i === next && !over ? '<span class="pill next">prochain arrêt</span>' : '');
    return vehicle + '<li class="call' + (passed ? ' passed' : '') + (c.skipped ? ' skipped' : '') + (i === next ? ' current' : '') + (i === 0 || i === calls.length - 1 ? ' end' : '') + '">'
      + '<div class="when">' + (c.skipped ? '<s>' + at(planned) + '</s>' : '<b class="k-' + kind + '">' + source(kind, true) + at(expected || planned) + '</b>' + (shifted || (kind === 'guess' && Math.abs(expected - planned) >= 60) ? '<s>' + at(planned) + '</s>' : '')) + '</div>'
      + '<div class="dot"></div><div class="what"><div class="row">' + stopLink(c.id, c.name) + tags + '</div>'
      + '<div class="row links">' + c.lines.map(badge).join('') + (c.more ? '<span class="muted">+' + c.more + '</span>' : '') + '</div></div>'
      + '<div class="late">' + (c.skipped ? '' : c.predicted ? pill(delay) : source(kind)) + '</div></li>';
  }).join('');
  fill($('tripBody'), '<div class="banner" style="background:' + esc(color) + ';color:' + esc(ink) + '">'
    + '<div class="row">' + badge(d.line) + '<h2>' + esc(d.headsign) + '</h2>' + (d.canceled ? '<span class="pill bad">supprimé</span>' : d.added ? '<span class="pill warn">ajouté</span>' : '') + (d.realtime ? pill(d.delay) : '') + '<span class="origin">' + source(d.realtime ? 'live' : 'plan') + '</span>'
    + (d.position ? '<button data-follow="' + esc(JSON.stringify([d.trip, ...d.position])) + '">◎ Suivre sur la carte</button>' : '') + '</div>'
    + '<div>' + esc(calls[0]?.name) + ' → ' + esc(calls.at(-1)?.name) + ' · ' + at(reached(calls[0] || {})) + ' – ' + at(reached(calls.at(-1) || {})) + '</div></div>'
    + '<div class="summary"><b>' + esc(situation) + '</b><span class="muted">' + done + ' / ' + served + ' arrêts passés</span></div>'
    + '<div class="progress"><i style="width:' + (served ? 100 * done / served : 0) + '%;background:' + esc(color) + '"></i></div>'
    + legend() + '<div class="scroll tall"><ol class="journey" style="--line-color:' + esc(color) + '">' + rows + '</ol></div>'
    + '<p class="muted mono">' + esc(d.trip) + (d.vehicle ? ' · véhicule ' + esc(d.vehicle) : '') + '</p>');
  // Open on the vehicle, not on the stops long gone
  if (!tripScrolled) {
    const box = $('tripBody').querySelector('.scroll'), here = box.querySelector('.bus, .current');
    if (here) box.scrollTop += here.getBoundingClientRect().top - box.getBoundingClientRect().top - box.clientHeight / 3;
    tripScrolled = true;
  }
}
function openTrip(id) {
  tripId = id;
  tripScrolled = false;
  $('tripBody').innerHTML = loading;
  if (!$('tripDialog').open) $('tripDialog').showModal();
  loadTrip();
}
$('tripDialog').onclose = () => tripId = null;

/* ---- Quality ---- */
let quality = null, qKind = 'silent', qMode = -1, qSort = null;
const countBar = (value, max) => '<div class="count"><b>' + num(value) + '</b><i style="width:' + Math.max(2, 110 * value / max) + 'px"></i></div>';
/* One column: title, what sorts it, what shows it, what is exported. */
const column = (title, key, html, text = key) => ({title, key, html, text});
const LINE_COLUMNS = [column('Ligne', l => l.short, l => badge(l)), column('Nom', l => l.long, l => esc(l.long)), column('Opérateur', l => l.agency, l => esc(l.agency))];
/* Courses of one line are gathered, the worst lines first. */
function byLine(issues) {
  const groups = new Map();
  for (const i of issues) {
    if (!groups.has(i.lineId)) {
      const known = lines.find(l => l.id === i.lineId);
      groups.set(i.lineId, {line: i.line, short: i.line?.short || i.lineId, long: known?.long || '', agency: known?.agency || '', kind: i.line?.kind ?? 3, issues: []});
    }
    groups.get(i.lineId).issues.push(i);
  }
  return [...groups.values()].map(g => ({...g, count: g.issues.length, worst: Math.max(...g.issues.map(i => Math.abs(i.delay || 0))),
    destinations: [...new Set(g.issues.map(i => i.destination).filter(Boolean))]}));
}
const sample = l => '<details><summary>' + num(l.count) + ' référence(s)</summary><div class="mono">' + l.issues.slice(0, 20).map(i => esc(i.vehicle)).join('<br>') + (l.count > 20 ? '<br>…' : '') + '</div></details>';
const REASONS = {times: 'Horaire trop éloigné', stops: 'Arrêts sans voyage correspondant', destination: 'Destination non desservie',
  service: 'Ligne sans service ce jour-là', line: 'Ligne sans horaires', unknown_stops: 'Arrêts inconnus du GTFS', single_call: 'Un seul arrêt annoncé'};
let qReason = '';
/* The causes of one line or of them all, the most frequent first. */
function reasons(issues) {
  const counts = new Map();
  for (const i of issues) counts.set(i.reason, (counts.get(i.reason) || 0) + 1);
  return [...counts].sort((a, b) => b[1] - a[1]);
}
const causes = l => reasons(l.issues).map(([r, n]) => REASONS[r] + (l.issues.length > n ? ' (' + n + ')' : '')).join(', ');
const lost = l => Math.round(100 * l.count / (quality.lineJourneys[l.issues[0].lineId] || l.count));
const GROUP_COLUMNS = [column('Ligne', l => l.short, l => badge(l.line)), column('Opérateur', l => l.agency, l => esc(l.agency))];
const KINDS = {
  silent: {name: 'Sans temps réel', accent: 'var(--warn)', help: 'Lignes qui devraient circuler d\'après le GTFS et dont aucun voyage n\'est suivi.',
    rows: d => d.silent, sort: 3, columns: [...LINE_COLUMNS, column('Voyages prévus', l => l.planned, (l, max) => countBar(l.planned, max))]},
  late: {name: 'En retard', accent: 'var(--bad)', help: 'Retard moyen de plus d\'une minute, sur au moins trois voyages suivis.',
    rows: d => d.late, sort: 3, columns: [...LINE_COLUMNS, column('Retard moyen', l => l.delay, l => pill(l.delay), l => Math.round(l.delay / 60)), column('Suivis', l => l.tracked, l => num(l.tracked))]},
  canceled: {name: 'Suppressions', accent: '#d6007f', help: 'Voyages publiés comme supprimés.',
    rows: d => d.canceled, sort: 3, columns: [...LINE_COLUMNS, column('Supprimés', l => l.canceled, (l, max) => countBar(l.canceled, max))]},
  unmatched: {name: 'Non rattachées', accent: 'var(--s2)', help: 'Courses SIRI sans voyage correspondant au GTFS : publiées comme « ajoutées » (NEW).',
    rows: d => byLine(d.unmatched.filter(i => !qReason || i.reason === qReason)), sort: 2, columns: [...GROUP_COLUMNS, column('Courses', l => l.count, (l, max) => countBar(l.count, max)),
      column('Part de la ligne', l => lost(l), l => lost(l) + ' %'), column('Cause', causes, l => esc(causes(l))),
      column('Destinations', l => l.destinations.join(', '), l => esc(l.destinations.slice(0, 3).join(', ') || '—') + (l.destinations.length > 3 ? ' <span class="muted">+' + (l.destinations.length - 3) + '</span>' : '')),
      column('Références SIRI', l => l.count, sample, l => l.issues.map(i => i.vehicle).join(' '))]},
  implausible: {name: 'Retards aberrants', accent: '#8a5cf6', help: 'Courses écartées : leur retard est trop grand pour être cru.',
    rows: d => byLine(d.implausible), sort: 3, columns: [...GROUP_COLUMNS, column('Courses', l => l.count, l => num(l.count)), column('Pire retard (min)', l => l.worst, l => num(l.worst)),
      column('Références SIRI', l => l.count, sample, l => l.issues.map(i => i.vehicle).join(' '))]},
};
function qualityRows() {
  const kind = KINDS[qKind], needle = $('qSearch').value.trim().toLowerCase();
  const all = kind.rows(quality);
  const rows = all.filter(l => (qMode < 0 || MODES[qMode][1].includes(l.kind)) && (!needle || [l.short, l.long, l.agency, l.destinations?.join(' '), qKind === 'unmatched' ? causes(l) : ''].join(' ').toLowerCase().includes(needle)));
  const [index, down] = qSort || [kind.sort, true];
  const key = kind.columns[index].key;
  rows.sort((a, b) => (down ? -1 : 1) * (typeof key(a) === 'number' ? key(a) - key(b) : natural.compare(key(a), key(b))));
  return {kind, all, rows, index, down};
}
function renderQualityTable() {
  const {kind, all, rows, index, down} = qualityRows();
  $('qModes').innerHTML = ['Tous', ...MODES.map(m => m[0])].map((name, i) => '<button data-qmode="' + (i - 1) + '" aria-selected="' + (qMode === i - 1) + '">' + name + ' <span class="muted">' + (i ? all.filter(l => MODES[i - 1][1].includes(l.kind)).length : all.length) + '</span></button>').join('');
  $('qHelp').textContent = kind.help;
  $('qReasons').innerHTML = qKind !== 'unmatched' || !quality.unmatched.length ? '' : [['', quality.unmatched.length], ...reasons(quality.unmatched)]
    .map(([r, n]) => '<button data-reason="' + r + '" aria-selected="' + (qReason === r) + '">' + (REASONS[r] || 'Toutes les causes') + ' <span class="muted">' + num(n) + '</span></button>').join('');
  $('qTable').style.setProperty('--accent', kind.accent);
  const top = Math.max(1, ...all.map(l => qKind === 'silent' ? l.planned : qKind === 'canceled' ? l.canceled : l.count || 0));
  const [page, nav] = paged('quality', rows, 15, renderQualityTable);
  fill($('qTable'), !page.length ? '<p class="muted">Rien à signaler ici.</p>' : '<table><thead><tr>' + kind.columns.map((c, i) => '<th data-sort="' + i + '">' + c.title + (i === index ? (down ? ' ▾' : ' ▴') : '') + '</th>').join('')
    + '</tr></thead><tbody>' + page.map(l => '<tr>' + kind.columns.map(c => '<td>' + c.html(l, top) + '</td>').join('') + '</tr>').join('') + '</tbody></table>' + nav);
}
function exportQuality() {
  const {kind, rows} = qualityRows();
  // A leading quote keeps spreadsheets from reading a cell as a formula
  const cell = v => '"' + String(v ?? '').replace(/^([=+@-])(?=\D)/, '\'$1').replace(/"/g, '""') + '"';
  const csv = [kind.columns.map(c => cell(c.title)), ...rows.map(l => kind.columns.map(c => cell(c.text(l))))].map(r => r.join(';')).join('\r\n');
  const link = document.createElement('a');
  link.href = URL.createObjectURL(new Blob(['\ufeff' + csv], {type: 'text/csv'}));
  link.download = 'qualite-' + qKind + '.csv';
  link.click();
  URL.revokeObjectURL(link.href);
}
const RULES = {
  E003: 'Voyage absent du GTFS', E004: 'Ligne absente du GTFS', E011: 'Arrêt absent du GTFS', E022: 'Heures non croissantes d\'un arrêt à l\'autre',
  W001: 'Horodatage absent', W002: 'Identifiant de véhicule absent', W007: 'Publication à plus de 35 s d\'intervalle', W009: 'Relation horaire non précisée',
};
const FEED_NAMES = {trips: 'Horaires', alerts: 'Alertes'};
function renderValidation(v) {
  if (!v) return fill($('qValidation'), '<p class="muted">Aucune validation pour le moment.</p>');
  const errors = v.rules.filter(r => r.severity === 'ERROR').length;
  const rows = [...v.rules].sort((a, b) => (a.severity === 'ERROR' ? 0 : 1) - (b.severity === 'ERROR' ? 0 : 1) || b.count - a.count);
  fill($('qValidation'), '<p class="muted">Contrôle du ' + new Date(v.at * 1000).toLocaleString('fr-FR', {dateStyle: 'short', timeStyle: 'short'}) + ' : ' + errors + ' règle(s) en erreur, ' + (rows.length - errors) + ' en avertissement.' + (v.ignored ? ' ' + num(v.ignored) + ' signalement(s) écarté(s) : courses NEW, que ce validateur ne connaît pas.' : '') + '</p>'
    + (rows.length ? '<div class="scroll"><table><thead><tr><th>Règle</th><th>Gravité</th><th>Flux</th><th>Cas</th><th>Exemples</th></tr></thead><tbody>'
      + rows.map(r => '<tr><td><span class="mono">' + esc(r.id) + '</span> ' + esc(RULES[r.id] || r.title) + '</td><td style="color:var(' + (r.severity === 'ERROR' ? '--bad' : '--warn') + ')">' + (r.severity === 'ERROR' ? '✖ Erreur' : '⚠ Avertissement') + '</td><td>' + esc(FEED_NAMES[r.feed] || r.feed) + '</td><td>' + num(r.count) + '</td>'
        + '<td><details><summary>voir</summary><div class="mono">' + r.examples.map(esc).join('<br>') + '</div></details></td></tr>').join('') + '</tbody></table></div>' : '<p>Aucun problème relevé.</p>'));
}
async function loadQuality() {
  api('validation').then(renderValidation);
  const [d, list] = await Promise.all([api('quality'), api('lines')]);
  if (!d || !list) return fill($('qTable'), loading);
  quality = d;
  lines = list.lines;
  const share = (part, whole) => whole ? Math.min(100, 100 * part / whole) : 0;
  const total = key => lines.reduce((sum, l) => sum + l[key], 0);
  const covered = lines.reduce((sum, l) => sum + Math.min(l.tracked, l.planned), 0);
  $('qTiles').innerHTML = tile('Voyages en temps réel', total('planned') ? share(covered, total('planned')).toFixed(1) + ' %' : '—', num(covered) + ' sur ' + num(total('planned')) + ' prévus en ce moment')
    + tile('Courses SIRI rattachées', d.journeys ? (100 - share(d.unmatchedTotal, d.journeys)).toFixed(1) + ' %' : '—', d.at ? num(d.journeys) + ' reçues à ' + clock(d.at) : 'aucun cycle depuis le démarrage')
    + tile('Doublons de véhicule', num(d.dropped), 'voyage déjà pris') + tile('Publiées en double', num(d.duplicates), 'producteurs miroirs');
  fill($('qCoverage'), MODES.map(([name, kinds]) => {
    const of = lines.filter(l => kinds.includes(l.kind));
    const planned = of.reduce((s, l) => s + l.planned, 0), tracked = of.reduce((s, l) => s + Math.min(l.tracked, l.planned), 0);
    return '<div class="cover-row"><span>' + name + '</span><span class="meter"><i style="width:' + share(tracked, planned) + '%"></i></span><span class="muted">' + (planned ? '<b>' + Math.round(share(tracked, planned)) + ' %</b> · ' + num(tracked) + ' / ' + num(planned) : 'aucun voyage') + '</span></div>';
  }).join(''));
  $('qKinds').innerHTML = Object.entries(KINDS).map(([id, k]) => {
    const count = id === 'unmatched' ? d.unmatchedTotal : id === 'implausible' ? d.implausible.length : d[id].length;
    return '<button data-kind="' + id + '" aria-selected="' + (id === qKind) + '" style="--accent:' + k.accent + '"><b>' + num(count) + '</b>' + k.name + ' <span class="muted">' + (['silent', 'late', 'canceled'].includes(id) ? 'lignes' : 'courses') + '</span></button>';
  }).join('');
  renderQualityTable();
}

/* ---- Navigation ---- */
function goStop(id) { $('tripDialog').close(); openStop(id); show('Arrêts'); }
function goLine(id) { $('tripDialog').close(); openLine(id); show('Lignes'); }
function showPlace(place, stop) {
  show('Carte');
  map.setView(place.split(',').map(Number), 17);
  if (stop) pick('stop', stop);
}
document.addEventListener('click', e => {
  const b = e.target.closest('[data-star],[data-line],[data-stop],[data-trip],[data-back],[data-mode],[data-map],[data-place],[data-stopmode],[data-kind],[data-qmode],[data-reason],[data-sort]');
  if (!b) return;
  const d = b.dataset;
  if (d.star) {
    toggleFavourite(d.star, d.name);
    if (stopId) loadStop(); else renderResults();
  } else if (d.line) goLine(d.line);
  else if (d.stop) goStop(d.stop);
  else if (d.trip) openTrip(d.trip);
  else if (d.map) { show('Carte'); mapOnLine(d.map); }
  else if (d.place) showPlace(d.place, stopId);
  else if (d.stopmode) { stopMode = +d.stopmode; firstPage('stops'); renderResults(); }
  else if (d.kind) {
    qKind = d.kind; qSort = null; firstPage('quality');
    $('qKinds').querySelectorAll('button').forEach(x => x.setAttribute('aria-selected', x.dataset.kind === qKind));
    renderQualityTable();
  } else if (d.qmode) { qMode = +d.qmode; firstPage('quality'); renderQualityTable(); }
  else if (d.reason !== undefined) { qReason = d.reason; firstPage('quality'); renderQualityTable(); }
  else if (d.sort) {
    const [index, down] = qSort || [KINDS[qKind].sort, true];
    qSort = [+d.sort, +d.sort === index ? !down : true];
    renderQualityTable();
  } else if (d.mode) { mode = +d.mode; $('lineSearch').value = ''; firstPage('lines'); renderLines(); }
  else if (d.back === 'line') { openLine(null); loadLines(); }
  else openStop(null);
});
$('lineSearch').oninput = () => { firstPage('lines'); renderLines(); };
$('qSearch').oninput = () => { firstPage('quality'); if (quality) renderQualityTable(); };
$('qExport').onclick = () => { if (quality) exportQuality(); };
$('nearMe').onclick = nearMe;
$('stopSearch').onkeydown = e => { if (e.key === 'Enter' && found?.length) goStop(found[0].id); };
let typing;
$('stopSearch').oninput = () => { clearTimeout(typing); typing = setTimeout(searchStops, 250); };
const LOADERS = {'Lignes': loadLines, 'Arrêts': () => stopId ? loadStop() : found || renderResults(), 'Qualité': loadQuality, 'Carte': () => { initMap(); loadMap(); loadGps(); }};
let working = false;
/* Called when a tab opens and at each automatic refresh. */
async function networkRefresh() {
  if (working) return;
  working = true;
  try {
    const tab = document.querySelector('section[data-tab]:not([hidden])').dataset.tab;
    await LOADERS[tab]?.();
    await loadTrip();
  } catch (e) {
    console.warn(e);
  }
  working = false;
}
api('pictos').then(codes => { pictos = new Set(codes || []); }).finally(networkRefresh);
