#!/usr/bin/env node
/* Snow Buddy Alps: data builder.
   Run by the GitHub Actions workflow every 2 hours (Node 20+, no packages needed):
     node scripts/update-data.mjs <output folder> <cache folder>
   Writes into the output folder:
     live.json         stations + last 7 days of readings (hourly where the station has them, daily otherwise)
                       + each station's median snow depth for today's date
     season-CH.json    this season's daily snow depth / new snow per Swiss station, with the median curve
     season-AT.json    the same for Austria (via the matching GeoSphere climate station)
     season-FR.json    the same for the French Alps and Pyrenees (Météo-France daily climate files, 1–2 days behind)
     season-ES.json    the same for the Catalan Pyrenees and Val d'Aran (Meteocat XEMA automatic stations)
     avy-regions.json  simplified EAWS avalanche micro-regions for the Alps, with English names
     resorts.json/.csv ski resorts of Austria, France, Italy, Spain and Switzerland from Wikipedia's
                       "List of ski areas and resorts in Europe", with a location for each (rebuilt monthly)
   The cache folder (kept between runs by actions/cache) holds the medians, which take a while to build,
   and the season so far, so a failed source never empties the site. */
import fs from 'node:fs/promises';
import path from 'node:path';
import zlib from 'node:zlib';
import readline from 'node:readline';
import { Readable } from 'node:stream';
import { execFile } from 'node:child_process';

const OUT = process.argv[2] || '_site/data', CACHE = process.argv[3] || 'cache';
const H = 3600e3, D = 864e5, NOW = Date.now();
const SLF_API = 'https://measurement-api.slf.ch/public/api/';
const SLF_ARCH = 'https://measurement-data.slf.ch/';
const GS = 'https://dataset.api.hub.geosphere.at/v1/station/';
const EAWS = 'https://regions.avalanches.org/';
const AVY_SETS = ['AT-02','AT-03','AT-04','AT-05','AT-06','AT-07','AT-08','CH','DE-BY','FR','IT-21','IT-23','IT-25','IT-32-BZ','IT-32-TN','IT-34','IT-36','IT-57','SI','AD','ES-AR','ES-CT','ES-CT-L'];
const MF_DATASET = 'https://www.data.gouv.fr/api/1/datasets/donnees-climatologiques-de-base-quotidiennes/';
const FR_DEPTS = { '74': 'Haute-Savoie', '73': 'Savoie', '38': 'Isère', '05': 'Hautes-Alpes', '04': 'Alpes-de-Haute-Provence', '06': 'Alpes-Maritimes', '26': 'Drôme',
  '64': 'Pyrénées-Atlantiques', '65': 'Hautes-Pyrénées', '31': 'Haute-Garonne', '09': 'Ariège', '66': 'Pyrénées-Orientales', '11': 'Aude' };
/* Wikipedia and OpenStreetMap require a User-Agent that says who is asking and how to reach them */
const HEADERS = { 'User-Agent': 'SnowBuddyAlps/0.4 (https://olchatel.github.io/Snow-Buddy-Alps/; https://github.com/olchatel/Snow-Buddy-Alps) node-fetch', 'Api-User-Agent': 'SnowBuddyAlps/0.4 (https://github.com/olchatel/Snow-Buddy-Alps)' };
const log = (...a) => console.log(new Date().toISOString().slice(11, 19), ...a);

/* ------------------------------------------------------------------ helpers */
async function get(url, { type = 'json', tries = 3, timeout = 120e3 } = {}) {
  for (let i = 1; ; i++) {
    const ac = new AbortController(), to = setTimeout(() => ac.abort(), timeout);
    try {
      const r = await fetch(url, { headers: HEADERS, signal: ac.signal });
      if (!r.ok) throw new Error('HTTP ' + r.status + ' ' + url.slice(0, 120) + ' ' + (await r.text().catch(() => '')).slice(0, 160).replace(/\s+/g, ' '));
      return type === 'json' ? await r.json() : await r.text();
    } catch (e) {
      if (i >= tries) throw e;
      await new Promise(r => setTimeout(r, 3000 * i));
    } finally { clearTimeout(to); }
  }
}
async function pool(items, n, fn) {
  let i = 0, fails = 0;
  await Promise.all(Array.from({ length: Math.min(n, items.length) }, async () => {
    while (i < items.length) { const it = items[i++]; try { await fn(it); } catch (e) { fails++; log('  failed:', e.message); } }
  }));
  return fails;
}
const chunk = (a, n) => { const o = []; for (let i = 0; i < a.length; i += n) o.push(a.slice(i, i + n)); return o; };
async function readJSON(f, d = null) { try { return JSON.parse(await fs.readFile(f, 'utf8')); } catch (e) { return d; } }
async function writeJSON(f, o) { await fs.mkdir(path.dirname(f), { recursive: true }); await fs.writeFile(f, JSON.stringify(o)); }
const num = v => (v == null || v === '' || !isFinite(+v)) ? null : +v;
const r1 = v => v == null || !isFinite(v) ? null : Math.round(v * 10) / 10;
const r0 = v => v == null || !isFinite(v) ? null : Math.round(v);
const okDepth = v => v != null && v >= 0 && v < 1500 ? v : null;
const okNew = v => v != null && v >= 0 && v < 300 ? v : null;
const isoMin = ms => new Date(ms).toISOString().slice(0, 16);
const dateOf = ms => new Date(ms).toISOString().slice(0, 10);
const msOfDate = s => Date.UTC(+s.slice(0, 4), +s.slice(5, 7) - 1, +s.slice(8, 10));
function median(a) { if (!a.length) return null; const s = a.slice().sort((x, y) => x - y), m = s.length >> 1; return s.length % 2 ? s[m] : (s[m - 1] + s[m]) / 2; }
function km(a, b, c, d) { const R = 6371, r = Math.PI / 180, x = (d - b) * r * Math.cos((a + c) / 2 * r), y = (c - a) * r; return R * Math.hypot(x, y); }

/* ------------------------------------------------------------------ seasons: hydrological year, Oct 1 – Jul 31 */
const SEASON_LEN = 305;
const hyearOf = ms => { const d = new Date(ms); return d.getUTCMonth() >= 9 ? d.getUTCFullYear() + 1 : d.getUTCFullYear(); };
const seasonStart = hy => Date.UTC(hy - 1, 9, 1);
const HY = hyearOf(NOW), TODAY = Math.floor((NOW - seasonStart(HY)) / D);   // day index of today in this season
const dayIdx = (dateStr, hy = HY) => Math.round((msOfDate(dateStr) - seasonStart(hy)) / D);
const emptySeason = () => ({ hs: [], hn: [], ta: [] });
/* median depth for each day of the season, over the last 30 complete seasons (at least 10 with good coverage);
   each season contributes its reading on that day, or the nearest one within 3 days */
function normalsFrom(bySeason) {
  const good = [...bySeason.keys()].filter(h => h < HY && bySeason.get(h).filter(v => v != null).length >= 120).sort((a, b) => a - b).slice(-30);
  if (good.length < 10) return null;
  const m = new Array(SEASON_LEN).fill(null);
  for (let d = 0; d < SEASON_LEN; d++) {
    const vals = [];
    for (const h of good) { const a = bySeason.get(h); let v = null; for (let k = 0; k <= 3 && v == null; k++) v = a[d - k] ?? a[d + k] ?? null; if (v != null) vals.push(v); }
    if (vals.length >= 10) m[d] = r0(median(vals));
  }
  return { m, n: good.length, y0: good[0], y1: good[good.length - 1] };
}
function seasonsFromCSV(txt) {          // SLF archive CSV → Map(hyear → {hs[], hn[]})
  const lines = txt.split('\n'), head = lines[0].trim().split(','), iD = head.indexOf('measure_date'), iHS = head.indexOf('HS'), iHN = head.indexOf('HN_1D');
  const out = new Map();
  for (let i = 1; i < lines.length; i++) {
    const l = lines[i]; if (!l) continue;
    const c = l.split(','), ds = c[iD]; if (!ds || ds.length < 10) continue;
    const ms = msOfDate(ds), hy = hyearOf(ms), d = Math.round((ms - seasonStart(hy)) / D);
    if (d < 0 || d >= SEASON_LEN) continue;
    if (!out.has(hy)) out.set(hy, { hs: new Array(SEASON_LEN).fill(null), hn: new Array(SEASON_LEN).fill(null) });
    const s = out.get(hy), hs = okDepth(num(c[iHS])), hn = iHN >= 0 ? okNew(num(c[iHN])) : null;
    if (hs != null) s.hs[d] = hs; if (hn != null) s.hn[d] = hn;
  }
  return out;
}
/* half-hourly or 10-minute points → one value per hour (the last reading in each hour) */
function hourly(points, fields) {
  const by = new Map();
  for (const p of points) { const h = Math.floor(p.t / H) * H; const o = by.get(h) || {}; for (const f of fields) if (p[f] != null) o[f] = p[f]; by.set(h, o); }
  const hours = [...by.keys()].sort((a, b) => a - b); if (!hours.length) return null;
  const t0 = hours[0], n = (hours[hours.length - 1] - t0) / H + 1, out = { t0 };
  for (const f of fields) out[f] = new Array(n).fill(null);
  for (const h of hours) { const i = (h - t0) / H, o = by.get(h); for (const f of fields) if (o[f] != null) out[f][i] = o[f]; }
  return out;
}
function lastDays(season, n) {          // last n days of a season object → {dates, hs, hn}
  const end = Math.min(TODAY, Math.max(season.hs.length, season.hn.length) - 1), start = Math.max(0, end - n + 1), dates = [], hs = [], hn = [];
  for (let d = start; d <= end; d++) { dates.push(dateOf(seasonStart(HY) + d * D)); hs.push(season.hs[d] ?? null); hn.push(season.hn[d] ?? null); }
  return { dates, hs, hn };
}

/* ================================================================== Switzerland (SLF) */
async function switzerland(cache) {
  log('CH: station lists');
  const [imis, plots] = await Promise.all([get(SLF_API + 'imis/stations'), get(SLF_API + 'study-plot/stations')]);
  const st = [
    ...imis.filter(s => s.type === 'SNOW_FLAT').map(s => ({ id: 'CH:' + s.code, code: s.code, n: s.label, c: s.country_code === 'LI' ? 'LI' : 'CH', r: s.canton_code, net: 'IMIS', e: r0(s.elevation), lat: r1n(s.lat), lon: r1n(s.lon), hn: 'model' })),
    ...plots.map(s => ({ id: 'CH:' + s.code, code: s.code, n: s.label, c: s.country_code === 'LI' ? 'LI' : 'CH', r: s.canton_code, net: 'SLF', e: r0(s.elevation), lat: r1n(s.lat), lon: r1n(s.lon), hn: 'measured' })),
  ].filter(s => s.lat != null && s.lon != null);

  /* medians and the season so far, from the SLF archive: rebuilt when missing, older than 7 days, or a new season */
  let arch = await readJSON(path.join(CACHE, 'archive-CH.json'));
  if (!arch || arch.hy !== HY || NOW - arch.built > 7 * D || st.some(s => !(s.id in arch.done))) {
    log('CH: rebuilding medians from the SLF archive (' + st.length + ' stations)');
    const old = arch && arch.hy === HY ? arch : null;
    arch = { hy: HY, built: NOW, normals: {}, season: {}, done: {} };
    const fails = await pool(st, 6, async s => {
      arch.done[s.id] = 1;               // a station without an archive file yet (new site) is not retried every run
      const url = s.net === 'IMIS' ? SLF_ARCH + 'imis/data/daily_snow_values/daily_snow_by_station/daily_snow_' + s.code + '.csv'
                                   : SLF_ARCH + 'study-plot/data/by_station/' + s.code + '.csv';
      const by = seasonsFromCSV(await get(url, { type: 'text', timeout: 240e3 }));
      const n = normalsFrom(new Map([...by].map(([h, v]) => [h, v.hs]))); if (n) arch.normals[s.id] = n;
      const cur = by.get(HY); if (cur) arch.season[s.id] = { hs: cur.hs.slice(0, TODAY + 1), hn: cur.hn.slice(0, TODAY + 1), ta: [] };
    });
    if (fails && old) { for (const id in old.normals) if (!arch.normals[id]) arch.normals[id] = old.normals[id]; for (const id in old.season) if (!arch.season[id]) arch.season[id] = old.season[id]; }
    if (fails) arch.built = NOW - 6 * D;   // retry the missing ones tomorrow
    await writeJSON(path.join(CACHE, 'archive-CH.json'), arch);
  }

  /* the season so far is kept in the cache and topped up from the 7-day API every run */
  let season = await readJSON(path.join(CACHE, 'season-CH.json'));
  if (!season || season.hy !== HY) season = { hy: HY, st: {} };
  for (const id in arch.season) { const a = arch.season[id], s = season.st[id] || (season.st[id] = emptySeason());
    for (const k of ['hs', 'hn']) a[k].forEach((v, d) => { if (v != null && s[k][d] == null) s[k][d] = v; }); }

  log('CH: last 7 days (IMIS hourly, daily snow; study plots)');
  const h = {}, setDay = (id, date, hs, hn) => {
    const d = dayIdx(date); if (d < 0 || d > TODAY) return; const s = season.st[id] || (season.st[id] = emptySeason());
    if (okDepth(hs) != null) s.hs[d] = okDepth(hs); if (okNew(hn) != null) s.hn[d] = okNew(hn);
  };
  const daily = await get(SLF_API + 'imis/daily-snow?period_in_days=7');
  for (const x of daily) setDay('CH:' + x.station_code, x.measure_date.slice(0, 10), num(x.HS), num(x.HN_1D));
  let fails = await pool(st.filter(s => s.net === 'IMIS'), 8, async s => {
    const m = await get(SLF_API + 'imis/station/' + s.code + '/measurements?period_in_days=7');
    const hr = hourly(m.map(x => ({ t: Date.parse(x.measure_date), hs: okDepth(num(x.HS)), ta: num(x.TA_30MIN_MEAN), vw: num(x.VW_30MIN_MEAN), dw: num(x.DW_30MIN_MEAN) })), ['hs', 'ta', 'vw', 'dw']);
    if (hr) h[s.id] = { t0: hr.t0, hs: hr.hs.map(r1), ta: hr.ta.map(r1), vw: hr.vw.map(r1), dw: hr.dw.map(r0) };
  });
  fails += await pool(st.filter(s => s.net === 'SLF'), 8, async s => {
    const m = await get(SLF_API + 'study-plot/station/' + s.code + '/measurements?period_in_days=7');
    for (const x of m) setDay(s.id, x.measure_date.slice(0, 10), num(x.HS), num(x.HN_1D));
  });
  if (fails > st.length / 2) throw new Error('too many SLF requests failed (' + fails + ')');
  await writeJSON(path.join(CACHE, 'season-CH.json'), season);

  const d = {}; for (const s of st) if (season.st[s.id]) d[s.id] = lastDays(season.st[s.id], 8);
  return finish('CH', st, h, d, season, arch.normals);
}
const r1n = v => v == null ? null : Math.round(v * 1e5) / 1e5;

/* ================================================================== Austria (GeoSphere) */
async function austria() {
  log('AT: TAWES stations');
  const md = await get(GS + 'current/tawes-v1-10min/metadata');
  const all = md.stations.filter(s => s.is_active);
  const start = isoMin(NOW - 7 * D - 2 * H), end = isoMin(NOW);
  const h = {}, keep = [];
  let fails = await pool(chunk(all, 50), 3, async part => {
    const j = await get(GS + 'historical/tawes-v1-10min?parameters=SCHNEE,TL,FF,DD&station_ids=' + part.map(s => s.id).join(',') + '&start=' + start + '&end=' + end);
    const ts = j.timestamps.map(t => Date.parse(t));
    for (const f of j.features) {
      const p = f.properties.parameters, sn = p.SCHNEE?.data || [];
      if (!sn.some(v => v != null)) continue;                   // no snow sensor
      const pts = ts.map((t, i) => ({ t, hs: okDepth(num(sn[i])), ta: num(p.TL?.data[i]), vw: num(p.FF?.data[i]), dw: num(p.DD?.data[i]) }));
      const hr = hourly(pts, ['hs', 'ta', 'vw', 'dw']); if (!hr) continue;
      const id = 'AT:' + f.properties.station;
      h[id] = { t0: hr.t0, hs: hr.hs.map(r1), ta: hr.ta.map(r1), vw: hr.vw.map(r1), dw: hr.dw.map(r0) };
      keep.push(String(f.properties.station));
    }
  });
  if (fails > 2) throw new Error('GeoSphere 10-minute data failed');
  const st = all.filter(s => keep.includes(String(s.id))).map(s => ({ id: 'AT:' + s.id, code: String(s.id), n: titleCase(s.name), c: 'AT', r: s.state, net: 'TAWES', e: r0(s.altitude), lat: r1n(s.lat), lon: r1n(s.lon), hn: null }));

  /* each TAWES station is paired with the GeoSphere daily climate station at the same spot (within 3 km and 150 m),
     which has the long snow-depth record for medians, daily manual new snow and the season so far */
  let arch = await readJSON(path.join(CACHE, 'archive-AT.json'));
  if (!arch || arch.hy !== HY || NOW - arch.built > 7 * D || st.some(s => !(s.id in arch.pair))) {
    log('AT: pairing with climate stations and rebuilding medians');
    const km1 = await get(GS + 'historical/klima-v2-1d/metadata');
    const kst = km1.stations.filter(k => k.is_active);
    arch = { hy: HY, built: NOW, pair: {}, normals: {} };
    for (const s of st) {
      let best = null, bd = 9;
      for (const k of kst) { const dkm = km(s.lat, s.lon, k.lat, k.lon); if (dkm < 3 && Math.abs((k.altitude || 0) - s.e) < 150 && dkm < bd) { bd = dkm; best = k; } }
      arch.pair[s.id] = best ? String(best.id) : null;
    }
    const kids = [...new Set(Object.values(arch.pair).filter(Boolean))];
    const byK = {};
    const f2 = await pool(chunk(kids, 3), 3, async part => {
      const j = await get(GS + 'historical/klima-v2-1d?parameters=sh,sh_manu&station_ids=' + part.join(',') + '&start=' + (HY - 32) + '-10-01T00:00&end=' + dateOf(NOW) + 'T00:00', { timeout: 300e3 });
      const ts = j.timestamps.map(t => t.slice(0, 10));
      for (const f of j.features) {
        const p = f.properties.parameters, by = new Map();
        ts.forEach((ds, i) => { const v = okDepth(num(p.sh?.data[i]) ?? num(p.sh_manu?.data[i])); if (v == null) return;
          const ms = msOfDate(ds), hy = hyearOf(ms), d = Math.round((ms - seasonStart(hy)) / D); if (d >= SEASON_LEN) return;
          if (!by.has(hy)) by.set(hy, new Array(SEASON_LEN).fill(null)); by.get(hy)[d] = v; });
        byK[String(f.properties.station)] = normalsFrom(by);
      }
    });
    for (const s of st) { const k = arch.pair[s.id]; if (k && byK[k]) arch.normals[s.id] = byK[k]; }
    if (f2) arch.built = NOW - 6 * D;
    await writeJSON(path.join(CACHE, 'archive-AT.json'), arch);
  }

  log('AT: season so far from the climate stations');
  let season = await readJSON(path.join(CACHE, 'season-AT.json'));
  const full = !season || season.hy !== HY || NOW - (season.full || 0) > 7 * D;
  if (!season || season.hy !== HY) season = { hy: HY, st: {} };
  const from = full ? seasonStart(HY) : NOW - 14 * D;
  const kids = [...new Set(st.map(s => arch.pair[s.id]).filter(Boolean))], kd = {};
  fails = await pool(chunk(kids, 25), 3, async part => {
    const j = await get(GS + 'historical/klima-v2-1d?parameters=sh,sh_manu,shneu_manu,tl_mittel&station_ids=' + part.join(',') + '&start=' + dateOf(from) + 'T00:00&end=' + dateOf(NOW) + 'T00:00');
    const ts = j.timestamps.map(t => t.slice(0, 10));
    for (const f of j.features) { const p = f.properties.parameters; kd[String(f.properties.station)] = ts.map((ds, i) => [ds, okDepth(num(p.sh?.data[i]) ?? num(p.sh_manu?.data[i])), okNew(num(p.shneu_manu?.data[i])), num(p.tl_mittel?.data[i])]); }
  });
  if (full && !fails) season.full = NOW;
  for (const s of st) {
    const rows = kd[arch.pair[s.id]]; if (!rows) continue;
    const z = season.st[s.id] || (season.st[s.id] = emptySeason());
    for (const [ds, hs, hn, ta] of rows) { const d = dayIdx(ds); if (d < 0 || d > TODAY) continue; if (hs != null) z.hs[d] = hs; if (hn != null) z.hn[d] = hn; if (ta != null) z.ta[d] = r1(ta); }
  }
  /* days the climate station hasn't reported yet: the TAWES reading at 07:00 local (06:00 UTC) */
  for (const s of st) {
    const x = h[s.id], z = season.st[s.id] || (season.st[s.id] = emptySeason());
    x.hs.forEach((v, i) => { const t = x.t0 + i * H; if (v == null || new Date(t).getUTCHours() !== 6) return; const d = dayIdx(dateOf(t)); if (d >= 0 && d <= TODAY && z.hs[d] == null) z.hs[d] = v; });
  }
  await writeJSON(path.join(CACHE, 'season-AT.json'), season);
  const d = {};
  for (const s of st) { const z = season.st[s.id]; if (!z) continue; const ld = lastDays(z, 8); if (ld.hn.some(v => v != null)) { d[s.id] = ld; s.hn = 'measured'; } }
  return finish('AT', st, h, d, season, arch.normals);
}
function titleCase(n) { return String(n || '').toLowerCase().replace(/(^|[\s\-/(.])(\p{L})/gu, (m, a, b) => a + b.toUpperCase()).replace(/\b(Am|Im|An|Bei|Ob|Der|Die|Dem|Den)\b/g, w => w.toLowerCase()).replace(/^./, c => c.toUpperCase()); }

/* ================================================================== France (Météo-France daily climate data, Licence Ouverte 2.0)
   One file per département on data.gouv.fr: the last two years (updated daily, 1–2 days behind) and 1950 to two years ago.
   Snow depth NEIGETOT06 (morning) or NEIGETOTX, new snow HNEIGEF, both in cm. Includes the Nivôse high-mountain
   stations and the ski-area snow sites (names ending -S-). */
async function mfFiles() {
  const j = await get(MF_DATASET), out = {};
  for (const r of j.resources || []) {
    const m = /QUOT_departement_(\w+)_periode_(.+)_autres-parametres/.exec(r.title || ''); if (!m || !FR_DEPTS[m[1]]) continue;
    const o = out[m[1]] || (out[m[1]] = {}), p = m[2];
    if (p.startsWith('1950')) o.previous = r.url;
    else if (/^\d{4}-\d{4}$/.test(p) && (!o.latestP || p > o.latestP)) { o.latestP = p; o.latest = r.url; }
  }
  return out;
}
async function eachMfRow(url, fn) {             /* streams a .csv.gz (some are 100+ MB unpacked) */
  for (let i = 1; ; i++) {
    const ac = new AbortController(), to = setTimeout(() => ac.abort(), 900e3);
    try {
      const r = await fetch(url, { headers: HEADERS, signal: ac.signal });
      if (!r.ok) throw new Error('HTTP ' + r.status + ' ' + url.slice(0, 120) + ' ' + (await r.text().catch(() => '')).slice(0, 160).replace(/\s+/g, ' '));
      const rl = readline.createInterface({ input: Readable.fromWeb(r.body).pipe(zlib.createGunzip()), crlfDelay: Infinity });
      let ix = null;
      for await (const line of rl) {
        if (!ix) { ix = Object.fromEntries(line.trim().split(';').map((k, i) => [k, i])); continue; }
        if (line) fn(line.split(';'), ix);
      }
      return;
    } catch (e) { if (i >= 2) throw e; await new Promise(r => setTimeout(r, 5000)); }
    finally { clearTimeout(to); }
  }
}
const mfDate = s => s && s.length === 8 ? Date.UTC(+s.slice(0, 4), +s.slice(4, 6) - 1, +s.slice(6, 8)) : null;
const mfDepth = (c, ix) => okDepth(num(c[ix.NEIGETOT06]) ?? num(c[ix.NEIGETOTX]));
function mfName(raw) {
  let n = String(raw || '').trim(); const ski = /-S-$/.test(n); n = n.replace(/\s*-S-$/, '');
  const niv = /-NIVOSE$/i.test(n); n = n.replace(/\s*-NIVOSE$/i, '');
  if (n === n.toUpperCase()) n = titleCase(n);
  n = n.replace(/\b([dDlL]) (?=[AEIOUYÉÈaeiouy])/gi, "$1'").replace(/\b([dDlL])'(\p{L})/gu, (m, x, y) => x.toLowerCase() + "'" + y.toUpperCase()).replace(/_(\w+)$/, ' ($1)');
  return n + (niv ? ' Nivôse' : '') + (ski ? ' (ski area)' : '');
}
/* Météo-France live observations (API Package Observations, DPPaquetObs): hourly readings for the last 24 hours,
   one request per département. Needs the MF_APPLICATION_ID secret (base64 client_id:client_secret from the portal);
   without it France stays on the daily files. Readings are kept in the cache for 7 days. */
const MF_TOKEN = 'https://portail-api.meteofrance.fr/token';
const MF_OBS = 'https://public-api.meteofrance.fr/public/DPPaquetObs/v2/paquet/horaire?format=json&id-departement=';
let mfObsStatus = null, mfAuth = null;
/* Météo-France's firewall answers some HTTP clients with a "Request Rejected" page, so these requests go through curl,
   exactly as in Météo-France's own examples. The secret goes to curl on stdin, never on its command line. */
function mfCurl(url, { method = 'GET', auth, body } = {}) {
  return new Promise((res, rej) => {
    const args = ['-sS', '--compressed', '--max-time', '90', '-X', method, url, '-H', '@-', '-H', 'Accept: */*', '-A', HEADERS['User-Agent'], '-w', '\n__STATUS__ %{http_code} %{content_type}'];
    if (body) args.push('-d', body);
    const p = execFile('curl', args, { maxBuffer: 64 << 20 }, (err, out) => {
      const i = out ? out.lastIndexOf('\n__STATUS__ ') : -1;
      if (i < 0) return rej(new Error('curl: ' + (err ? err.message : 'no answer').slice(0, 160)));
      const [code, ctype = ''] = out.slice(i + 12).trim().split(' ');
      res({ status: +code, ctype, text: out.slice(0, i) });
    });
    p.stdin.end(auth + '\n');
  });
}
function mfJSON(r, step) {          /* an HTML page (login, firewall or error page) becomes a clear error naming the step */
  try { if (r.status < 200 || r.status > 299) throw 0; return r.text.trim() ? JSON.parse(r.text) : []; } catch (_) {
    const title = (/<title[^>]*>([^<]*)/i.exec(r.text) || [])[1];
    const e = new Error(step + ': HTTP ' + r.status + ' ' + r.ctype.split(';')[0] + ' ' + (title ? 'page "' + title.trim().slice(0, 80) + '"' : r.text.slice(0, 120).replace(/\s+/g, ' ')));
    e.status = r.status; throw e;
  }
}
async function mfToken(appId) {
  const j = mfJSON(await mfCurl(MF_TOKEN, { method: 'POST', auth: 'Authorization: Basic ' + appId, body: 'grant_type=client_credentials' }), 'token');
  if (!j.access_token) throw new Error('token: no access_token in the answer'); return j.access_token;
}
async function mfObsGet(url, auth, dep) {
  for (let i = 1; ; i++) {
    try {
      const r = await mfCurl(url, { auth });
      if (r.status === 204) return [];
      const j = mfJSON(r, 'obs ' + dep); return Array.isArray(j) ? j : (Object.values(j || {}).find(Array.isArray) || []);
    } catch (e) { if (i >= 3 || e.status === 401 || e.status === 403 || e.status === 404) throw e; await new Promise(r => setTimeout(r, 5000 * i)); }
  }
}
const mfId = v => String(v ?? '').replace(/\D/g, '').padStart(8, '0');
const mfSnow = v => { const x = num(v); return x == null ? null : okDepth(r1(x > 20 ? x : x * 100)); };    /* sss is in metres */
const mfTemp = v => { const x = num(v); return x == null ? null : r1(x > 150 ? x - 273.15 : x); };        /* t is in kelvin */
async function mfLive() {
  /* an API key (MF_API_KEY) goes straight to the data server; the Application ID (MF_APPLICATION_ID) needs the sign-in server first */
  const clean = v => String(v || '').trim().replace(/^["']|["']$/g, '').replace(/^(Basic|Bearer|apikey:?)\s+/i, '').trim();
  const key = clean(process.env.MF_API_KEY), appId = clean(process.env.MF_APPLICATION_ID);
  if (!key && !appId) { mfObsStatus = { ok: false, at: null, err: 'no MF_API_KEY or MF_APPLICATION_ID secret' }; return null; }
  const auth = mfAuth = key ? 'apikey: ' + key : 'Authorization: Bearer ' + await mfToken(appId);
  const f = path.join(CACHE, 'mf-obs.json'), old = await readJSON(f, {}), keep = NOW - 7 * D - 2 * H, got = {};
  let rows = 0, fails = 0, lastErr = '';
  for (const dep of Object.keys(FR_DEPTS)) {          /* one at a time, well inside the free plan's per-minute limit */
    try {
      for (const x of await mfObsGet(MF_OBS + String(+dep), auth, dep)   /* v2 wants 9, not 09 */) {
        const t = Date.parse(x.validity_time || x.reference_time); if (!isFinite(t)) continue;
        (got['FR:' + mfId(x.geo_id_insee)] ||= {})[t] = { hs: mfSnow(x.sss), ta: mfTemp(x.t), vw: num(x.ff), dw: num(x.dd) }; rows++;
      }
    } catch (e) { fails++; lastErr = e.message; log('  MF obs ' + dep + ' failed:', e.message); if (e.status === 401 || e.status === 403) break; }
  }
  if (!rows) throw new Error(lastErr || 'no rows returned');
  const all = {};
  for (const id of new Set([...Object.keys(old), ...Object.keys(got)])) {
    const o = { ...(old[id] || {}), ...(got[id] || {}) }; for (const t in o) if (+t < keep) delete o[t];
    if (Object.keys(o).length) all[id] = o;
  }
  await writeJSON(f, all);
  mfObsStatus = { ok: !fails, at: NOW, via: key ? 'api key' : 'application id', n: Object.keys(got).length, rows, ...(fails ? { err: fails + ' département(s) failed: ' + lastErr.slice(0, 120) } : {}) };
  log('FR: live hourly readings from', Object.keys(got).length, 'stations,', rows, 'rows');
  return all;
}
/* Météo-France's list of observation stations (names, elevations), for live stations the daily files don't name; kept 7 days */
async function mfStationList() {
  const f = path.join(CACHE, 'mf-stations.json'); let c = await readJSON(f);
  if (c && NOW - c.at < 7 * D) return c.st;
  const r = await mfCurl('https://public-api.meteofrance.fr/public/DPPaquetObs/v2/liste-stations?format=json', { auth: mfAuth });
  if (r.status < 200 || r.status > 299) throw new Error('station list: HTTP ' + r.status);
  let rows; try { rows = JSON.parse(r.text); } catch (_) {                       /* or CSV with ; */
    const lines = r.text.trim().split(/\r?\n/), hd = lines.shift().split(';');
    rows = lines.map(l => Object.fromEntries(l.split(';').map((v, i) => [hd[i], v])));
  }
  if (!Array.isArray(rows)) rows = Object.values(rows || {}).find(Array.isArray) || [];
  const pick = (o, re) => { for (const k in o) if (re.test(k)) return o[k]; return null; }, st = {};
  for (const o of rows) {
    const id = pick(o, /^(id_?station|geo_id_insee|id)$/i); if (!id) continue;
    st['FR:' + mfId(id)] = { n: pick(o, /^(nom_usuel|nom|name)$/i), e: r0(num(pick(o, /^(altitude|alti|alt)$/i))), lat: r1n(num(pick(o, /^(latitude|lat)$/i))), lon: r1n(num(pick(o, /^(longitude|lon)$/i))) };
  }
  if (!Object.keys(st).length) throw new Error('station list: no stations read');
  await writeJSON(f, { at: NOW, st }); return st;
}
async function france() {
  log('FR: Météo-France daily climate files');
  const files = await mfFiles();
  if (Object.keys(files).length < 8) throw new Error('Météo-France file list incomplete');
  const meta = {}, season = { hy: HY, st: {} }, names = {};
  const fails = await pool(Object.entries(files).filter(([, f]) => f.latest), 4, async ([dep, f]) => {
    await eachMfRow(f.latest, (c, ix) => {
      const ms = mfDate(c[ix.AAAAMMJJ]); if (ms == null) return;
      const id = 'FR:' + c[ix.NUM_POSTE];
      if (!names[id]) names[id] = { n: mfName(c[ix.NOM_USUEL]), e: r0(num(c[ix.ALTI])), lat: r1n(num(c[ix.LAT])), lon: r1n(num(c[ix.LON])) };
      const hs = mfDepth(c, ix), hn = okNew(num(c[ix.HNEIGEF])); if (hs == null && hn == null) return;
      const m = meta[id] || (meta[id] = { id, n: mfName(c[ix.NOM_USUEL]), c: 'FR', r: dep, net: 'MF', e: r0(num(c[ix.ALTI])), lat: r1n(num(c[ix.LAT])), lon: r1n(num(c[ix.LON])), hn: null, last: 0, anyHn: false });
      if (hs != null && ms > m.last) m.last = ms; if (hn != null && hyearOf(ms) === HY) m.anyHn = true;
      if (hyearOf(ms) !== HY) return;
      const d = Math.round((ms - seasonStart(HY)) / D); if (d < 0 || d > TODAY) return;
      const z = season.st[id] || (season.st[id] = emptySeason()); if (hs != null) z.hs[d] = hs; if (hn != null) z.hn[d] = hn;
    });
  });
  if (fails > 3) throw new Error('Météo-France files failed (' + fails + ')');
  const st = Object.values(meta).filter(s => s.last >= NOW - 21 * D && s.lat != null && s.lon != null);   /* stations reporting snow depth this month */
  for (const s of st) { if (s.anyHn) s.hn = 'measured'; delete s.anyHn; delete s.last; }

  /* live hourly readings for stations with automatic sensors; they also fill the days the daily files don't have yet */
  let obs = null; try { obs = await mfLive(); } catch (e) { mfObsStatus = { ok: false, at: NOW, via: process.env.MF_API_KEY ? 'api key' : 'application id', err: String(e.message).slice(0, 300) }; log('FR live obs FAILED:', e.message); }
  /* live stations that measure snow but aren't in the daily files' snow list: add them */
  if (obs) {
    const known = new Set(st.map(s => s.id)), add = Object.keys(obs).filter(id => !known.has(id) && id.slice(3, 5) in FR_DEPTS && Object.values(obs[id]).some(p => p.hs != null));
    let list = {}; if (add.some(id => !names[id]?.lat)) try { list = await mfStationList(); } catch (e) { log('  MF station list failed:', e.message); }
    let n = 0;
    for (const id of add) {
      const i = names[id]?.lat != null ? names[id] : list[id]; if (!i || i.lat == null || i.lon == null) continue;
      st.push({ id, n: names[id]?.n || mfName(i.n || id.slice(3)), c: 'FR', r: id.slice(3, 5), net: 'MF', e: i.e ?? names[id]?.e ?? null, lat: i.lat, lon: i.lon, hn: null }); n++;
    }
    if (mfObsStatus) mfObsStatus.added = n;
    log('FR:', n, 'live snow stations added (' + add.length + ' found)');
  }
  const h = {};
  if (obs) for (const s of st) {
    const o = obs[s.id]; if (!o) continue;
    const pts = Object.entries(o).map(([t, v]) => ({ t: +t, ...v })); if (!pts.some(p => p.hs != null)) continue;
    const hr = hourly(pts, ['hs', 'ta', 'vw', 'dw']); if (!hr) continue;
    h[s.id] = { t0: hr.t0, hs: hr.hs.map(r1), ta: hr.ta.map(r1), vw: hr.vw.map(r1), dw: hr.dw.map(r0) }; s.net = 'MFH';
    const z = season.st[s.id] || (season.st[s.id] = emptySeason());      /* NEIGETOT06 is the 06:00 UTC depth: use the same hour */
    for (const p of pts) { if (p.hs == null || new Date(p.t).getUTCHours() !== 6) continue; const d = dayIdx(dateOf(p.t)); if (d >= 0 && d <= TODAY && z.hs[d] == null) z.hs[d] = p.hs; }
  }
  let arch = await readJSON(path.join(CACHE, 'archive-FR.json'));
  if (!arch || arch.hy !== HY || NOW - arch.built > 7 * D || st.some(s => !(s.id in arch.done))) {
    log('FR: rebuilding medians from the Météo-France archive (' + st.length + ' stations)');
    const want = new Set(st.map(s => s.id)), by = {};
    arch = { hy: HY, built: NOW, normals: {}, done: {} }; for (const s of st) arch.done[s.id] = 1;
    const urls = Object.values(files).flatMap(f => [f.previous, f.latest]).filter(Boolean);
    const f2 = await pool(urls, 3, u => eachMfRow(u, (c, ix) => {
      const id = 'FR:' + c[ix.NUM_POSTE]; if (!want.has(id)) return;
      const ms = mfDate(c[ix.AAAAMMJJ]); if (ms == null) return;
      const hy = hyearOf(ms); if (hy >= HY) return;
      const d = Math.round((ms - seasonStart(hy)) / D); if (d >= SEASON_LEN) return;
      const hs = mfDepth(c, ix); if (hs == null) return;
      const m = by[id] || (by[id] = new Map()); if (!m.has(hy)) m.set(hy, new Array(SEASON_LEN).fill(null)); m.get(hy)[d] = hs;
    }));
    for (const id in by) { const n = normalsFrom(by[id]); if (n) arch.normals[id] = n; }
    if (f2) arch.built = NOW - 6 * D;
    await writeJSON(path.join(CACHE, 'archive-FR.json'), arch);
  }
  const d = {}; for (const s of st) if (season.st[s.id]) d[s.id] = lastDays(season.st[s.id], 8);
  return finish('FR', st, h, d, season, arch.normals);
}

/* ================================================================== Spain: Catalan Pyrenees + Val d'Aran (Meteocat XEMA)
   Open data of the Generalitat de Catalunya (Socrata). Variable 38 = snow depth, half-hourly since 2009, timestamps in UTC.
   It was published in mm until mid-2021 and in cm since; 32 = temperature °C, 30 = wind m/s, 31 = wind direction. */
const XEMA = 'https://analisi.transparenciacatalunya.cat/resource/';
const XEMA_MM_UNTIL = Date.UTC(2021, 6, 1);
const xemaDepth = (v, ms) => { const x = num(v); return x == null ? null : okDepth(ms < XEMA_MM_UNTIL ? x / 10 : x); };
const xemaTime = s => Date.parse(String(s).replace(/Z?$/, 'Z'));
const soqlTime = ms => new Date(ms).toISOString().slice(0, 19);
async function soqlAll(ds, params, page = 50000) {
  const out = [];
  for (let off = 0; ; off += page) {
    const r = await get(XEMA + ds + '.json?' + new URLSearchParams({ ...params, $limit: String(page), $offset: String(off) }), { timeout: 240e3 });
    out.push(...r); if (r.length < page) return out;
  }
}
async function spain() {
  log('ES: Meteocat XEMA stations (Catalan Pyrenees)');
  const meta = (await soqlAll('yqwd-vj5e', {})).filter(m => m.codi_estat_ema === '2' && num(m.latitud) >= 42.0 && num(m.longitud) != null);
  const inList = meta.map(m => `'${String(m.codi_estacio).replace(/'/g, '')}'`).join(',');
  const rows = await soqlAll('nzvn-apee', { $select: 'codi_estacio,codi_variable,data_lectura,valor_lectura', $order: 'data_lectura',
    $where: `codi_variable in('38','32','30','31') AND data_lectura>'${soqlTime(NOW - 7 * D - 2 * H)}' AND codi_estacio in(${inList})` });
  const pts = {};
  for (const r of rows) {
    const t = xemaTime(r.data_lectura), v = r.valor_lectura, p = (pts[r.codi_estacio] ||= new Map()), o = p.get(t) || { t };
    if (r.codi_variable === '38') o.hs = xemaDepth(v, t); else if (r.codi_variable === '32') o.ta = num(v); else if (r.codi_variable === '30') o.vw = num(v); else o.dw = num(v);
    p.set(t, o);
  }
  const h = {}, st = [];
  for (const m of meta) {
    const p = pts[m.codi_estacio]; if (!p) continue;
    const arr = [...p.values()]; if (!arr.some(x => x.hs != null)) continue;          /* only stations with a snow-depth sensor */
    const hr = hourly(arr, ['hs', 'ta', 'vw', 'dw']); if (!hr) continue;
    const id = 'ES:' + m.codi_estacio;
    h[id] = { t0: hr.t0, hs: hr.hs.map(r1), ta: hr.ta.map(r1), vw: hr.vw.map(r1), dw: hr.dw.map(r0) };
    st.push({ id, code: m.codi_estacio, n: String(m.nom_estacio).replace(/\s*\([\d.,]+ m\)/, '').trim(), c: 'ES', r: m.nom_comarca, net: 'XEMA', e: r0(num(m.altitud)), lat: r1n(num(m.latitud)), lon: r1n(num(m.longitud)), hn: null });
  }
  if (!st.length) throw new Error('no XEMA snow stations');

  /* medians and the season so far: one reading a day (06:00 UTC) since 2009, rebuilt weekly */
  let arch = await readJSON(path.join(CACHE, 'archive-ES.json'));
  if (!arch || arch.hy !== HY || NOW - arch.built > 7 * D || st.some(s => !(s.id in arch.done))) {
    log('ES: rebuilding medians from the XEMA archive (' + st.length + ' stations)');
    arch = { hy: HY, built: NOW, normals: {}, season: {}, done: {} }; for (const s of st) arch.done[s.id] = 1;
    const by = {}, daily = [];
    const fails = await pool(st, 4, async s => {             /* one station per query: ~10 s each, far quicker than one big query */
      daily.push(...await soqlAll('nzvn-apee', { $select: 'codi_estacio,data_lectura,valor_lectura', $order: 'data_lectura',
        $where: `codi_variable='38' AND date_extract_hh(data_lectura)=6 AND codi_estacio='${s.code}'` }));
    });
    if (fails) arch.built = NOW - 6 * D;
    for (const r of daily) {
      const t = xemaTime(r.data_lectura), hs = xemaDepth(r.valor_lectura, t); if (hs == null) continue;
      const hy = hyearOf(t), d = Math.floor((t - seasonStart(hy)) / D); if (d < 0 || d >= SEASON_LEN) continue;
      const m = (by['ES:' + r.codi_estacio] ||= new Map()); if (!m.has(hy)) m.set(hy, new Array(SEASON_LEN).fill(null));
      const a = m.get(hy); if (a[d] == null) a[d] = hs;                                  /* the 06:00 reading, not 06:30 */
    }
    for (const id in by) { const n = normalsFrom(by[id]); if (n) arch.normals[id] = n; const cur = by[id].get(HY); if (cur) arch.season[id] = cur.slice(0, TODAY + 1); }
    await writeJSON(path.join(CACHE, 'archive-ES.json'), arch);
  }
  let season = await readJSON(path.join(CACHE, 'season-ES.json'));
  if (!season || season.hy !== HY) season = { hy: HY, st: {} };
  for (const id in arch.season) { const z = season.st[id] ||= emptySeason(); arch.season[id].forEach((v, d) => { if (v != null && z.hs[d] == null) z.hs[d] = v; }); }
  for (const s of st) {                                     /* top up from the last 7 days: the 06:00 UTC reading */
    const x = h[s.id], z = season.st[s.id] ||= emptySeason();
    x.hs.forEach((v, i) => { const t = x.t0 + i * H; if (v == null || new Date(t).getUTCHours() !== 6) return; const d = dayIdx(dateOf(t)); if (d >= 0 && d <= TODAY) z.hs[d] = v; });
  }
  await writeJSON(path.join(CACHE, 'season-ES.json'), season);
  return finish('ES', st, h, {}, season, arch.normals);
}

/* common output for one country: station list, readings, today's medians, season file */
async function finish(c, st, h, d, season, normals) {
  const med = {}, seasonOut = { built: NOW, start: dateOf(seasonStart(HY)), st: {} };
  for (const s of st) {
    const n = normals[s.id];
    if (n) { med[s.id] = TODAY < SEASON_LEN ? n.m[TODAY] : null; s.nm = [n.n, n.y0, n.y1]; }
    const z = season.st[s.id];
    if (z || n) seasonOut.st[s.id] = { hs: (z?.hs || []).slice(0, TODAY + 1).map(r0), hn: (z?.hn || []).slice(0, TODAY + 1).map(r1), ta: (z?.ta || []).slice(0, TODAY + 1), med: n ? n.m : null, nm: s.nm || null };
    delete s.code;
  }
  for (const z of Object.values(seasonOut.st)) for (const k of ['hs', 'hn', 'ta']) { for (let i = 0; i < z[k].length; i++) if (z[k][i] === undefined) z[k][i] = null; if (!z[k].some(v => v != null)) z[k] = []; }
  await writeJSON(path.join(OUT, 'season-' + c + '.json'), seasonOut);
  const live = { at: NOW, st, h, d, med };
  await writeJSON(path.join(CACHE, 'live-' + c + '.json'), live);
  log(c + ':', st.length, 'stations,', Object.keys(h).length, 'hourly,', Object.keys(d).length, 'daily,', Object.values(med).filter(v => v != null).length, 'medians');
  return live;
}

/* ================================================================== avalanche regions (EAWS) */
function simplify(ring, tol) {
  if (ring.length <= 5) return ring;
  const keep = new Uint8Array(ring.length); keep[0] = keep[ring.length - 1] = 1;
  const stack = [[0, ring.length - 1]];
  while (stack.length) {
    const [a, b] = stack.pop(); let md = 0, mi = -1; const [ax, ay] = ring[a], [bx, by] = ring[b], dx = bx - ax, dy = by - ay, L = dx * dx + dy * dy;
    for (let i = a + 1; i < b; i++) { const [px, py] = ring[i]; let t = L ? ((px - ax) * dx + (py - ay) * dy) / L : 0; t = Math.max(0, Math.min(1, t)); const qx = ax + t * dx - px, qy = ay + t * dy - py, dd = qx * qx + qy * qy; if (dd > md) { md = dd; mi = i; } }
    if (mi > 0 && md > tol * tol) { keep[mi] = 1; stack.push([a, mi], [mi, b]); }
  }
  const out = ring.filter((_, i) => keep[i]);
  return out.length >= 4 ? out : ring;
}
const rnd = p => [Math.round(p[0] * 1e4) / 1e4, Math.round(p[1] * 1e4) / 1e4];
function simplifyGeom(g, tol) {
  const poly = rings => rings.map(r => simplify(r.map(rnd), tol));
  if (g.type === 'Polygon') return { type: 'Polygon', coordinates: poly(g.coordinates) };
  if (g.type === 'MultiPolygon') return { type: 'MultiPolygon', coordinates: g.coordinates.map(poly) };
  return g;
}
async function avyRegions() {
  const f = path.join(CACHE, 'avy-regions.json');
  let a = await readJSON(f);
  if (!a || NOW - a.built > 30 * D || a.sets !== AVY_SETS.join()) {
    log('EAWS: rebuilding avalanche regions');
    const today = dateOf(NOW), feats = [];
    const names = await get(EAWS + 'micro-regions_names/en.json').catch(() => ({}));
    await pool(AVY_SETS, 4, async set => {
      const j = await get(EAWS + 'micro-regions/' + set + '_micro-regions.geojson.json');
      for (const x of j.features) { const p = x.properties || {};
        if ((p.start_date && p.start_date > today) || (p.end_date && p.end_date <= today) || !x.geometry) continue;
        feats.push({ type: 'Feature', properties: { id: p.id }, geometry: simplifyGeom(x.geometry, 0.0015) }); }
    });
    if (feats.length < 300) throw new Error('only ' + feats.length + ' avalanche regions');
    const nm = {}; for (const x of feats) { const id = x.properties.id; const parts = id.split('-'); for (let i = 1; i <= parts.length; i++) { const k = parts.slice(0, i).join('-'); if (names[k]) nm[k] = names[k]; } }
    a = { built: NOW, sets: AVY_SETS.join(), names: nm, fc: { type: 'FeatureCollection', features: feats } };
    await writeJSON(f, a);
  }
  await writeJSON(path.join(OUT, 'avy-regions.json'), a);
  log('EAWS:', a.fc.features.length, 'regions');
}

/* ================================================================== ski resorts (Wikipedia list, rebuilt every 30 days) */
const WIKI_PAGE = 'List_of_ski_areas_and_resorts_in_Europe';
const RES_COUNTRIES = { Austria: 'AT', France: 'FR', Italy: 'IT', Spain: 'ES', Switzerland: 'CH' };
/* boxes a geocoded result must fall in, by the list's sub-heading (stops "Le Grand Puy" landing in the Massif Central) */
const RES_BOX = { 'French Alps': [43.6, 5.0, 46.5, 7.8], 'Pyrenees': [42.2, -2.2, 43.4, 3.3], 'Jura Mountains': [46.2, 5.6, 47.6, 7.1],
  'Vosges': [47.6, 6.6, 48.7, 7.6], 'Massif Central': [44.0, 1.8, 46.6, 4.7], 'Corsica': [41.3, 8.5, 43.1, 9.6], 'Cantabrian Mountains': [42.6, -7.2, 43.4, -3.5] };
const COUNTRY_BOX = { AT: [46.3, 9.4, 49.1, 17.2], CH: [45.7, 5.9, 47.9, 10.6], FR: [41.3, -5.2, 51.2, 9.7], IT: [36.5, 6.5, 47.2, 18.6], ES: [35.9, -9.4, 43.9, 3.4] };
/* places the list names without an article and no geocoder finds reliably (approximate, from maps) */
const RES_FIX = {
  'FR|Lente': [44.93, 5.35], 'FR|Monchavin': [45.62, 6.81], 'FR|La Grande Terche': [46.24, 6.66], 'FR|Les Haberes': [46.23, 6.45], 'FR|Le Jaillet': [45.87, 6.60],
  'FR|Sommand': [46.16, 6.61], 'FR|La Tour Charamillon': [46.00, 6.95], "FR|Val d'Ese": [42.03, 9.08], 'FR|Vergio': [42.28, 8.88], 'FR|Châteleu': [47.05, 6.55],
  'FR|Le Larmont': [46.93, 6.39], 'FR|Monts Jura': [46.30, 6.01], 'FR|Brameloup': [44.60, 2.93], 'FR|Guéry': [45.62, 2.81], 'FR|Domaine du Chioula': [42.77, 1.88],
  "FR|Espace Cambre d'Aze": [42.48, 2.07], 'FR|Espace nordique du Capcir': [42.62, 2.10], 'FR|Iraty': [43.03, -1.07], 'FR|Issarbe': [43.02, -0.73], 'FR|Le Mourtis': [42.94, 0.66],
  'FR|Payolle': [42.93, 0.29], "FR|Val d'Azun": [42.95, -0.22], 'FR|Lispach': [48.03, 6.95], 'FR|Plaines-Joux': [45.95, 6.74], 'FR|Praz de Lys': [46.15, 6.58],
  'FR|La Loge des Gardes': [46.00, 3.77], 'FR|La Chavade Bel Air': [44.70, 4.05], 'FR|Mas de la Barque': [44.35, 3.92], 'FR|Les Trois-Fours': [48.05, 7.00],
  'FR|Le Fanget': [44.21, 6.38], 'FR|Le Grand Puy': [44.34, 6.38], 'FR|Aiguille': [44.78, 6.88], 'FR|Le Chazelet': [45.05, 6.29], 'FR|Le Barioz': [45.33, 6.03],
  'IT|Neveazzurra ski resort': [44.25, 7.82], 'IT|Campo Rotondo': [42.02, 13.29], 'IT|San Giacomo': [42.79, 13.45],
  "ES|Sant Joan de l´Erm": [42.42, 1.29], 'ES|Linza': [42.85, -0.80], 'ES|Pineta': [42.64, 0.10], 'ES|Irati-Abodi': [42.95, -1.12], 'ES|San Isidro': [43.07, -5.37],
  'ES|Fuentes de Invierno': [43.10, -5.42], 'ES|Valgrande-Pajares': [43.00, -5.77], 'ES|Leitariegos': [43.00, -6.42], 'ES|La Muela de San Juan': [40.42, -1.70],
  'ES|Puerto de La Ragua': [37.10, -3.03], 'ES|Llanos del Hospital': [42.66, 0.63], 'ES|Oza-Gabardito': [42.78, -0.74], 'ES|Larra-Belagua': [42.96, -0.84],
  'ES|Virós - Vall Ferrera': [42.52, 1.33], 'CH|Bugnenets-Savagnières': [47.15, 6.98], 'CH|Crêt-du-Puy': [47.06, 6.87], 'CH|Super Saint-Bernard': [45.88, 7.17],
};
const inBox = (b, lat, lon) => b && lat >= b[0] && lat <= b[2] && lon >= b[1] && lon <= b[3];
function parseResortList(wt) {
  const out = [], seen = new Set(); let country = null, sub = '', dept = '';
  for (const raw of wt.split('\n')) {
    const h = /^(={2,4})\s*(.+?)\s*\1\s*$/.exec(raw);
    if (h) { if (h[1].length === 2) { country = RES_COUNTRIES[h[2]] || null; sub = ''; dept = ''; } else if (h[1].length === 3) { sub = h[2]; dept = ''; } continue; }
    if (!country) continue;
    if (raw.startsWith(';')) { dept = raw.slice(1).replace(/\s*\(\d+[AB]?\)\s*$/, '').trim(); continue; }
    if (!/^\*+/.test(raw)) continue;
    let t = raw.replace(/^\*+\s*/, '').replace(/<ref[^>]*\/>/g, '').replace(/<ref[^>]*>.*?<\/ref>/g, '').replace(/<!--.*?-->/g, '').replace(/\{\{[^{}]*\}\}/g, '').replace(/&nbsp;/g, ' ');
    const link = /\[\[([^\]|#]+)(?:#[^\]|]*)?(?:\|([^\]]*))?\]\]/.exec(t);
    t = t.replace(/\[\[(?:[^\]|]*\|)?([^\]]*)\]\]/g, '$1').replace(/\[https?:\/\/\S+\s+([^\]]*)\]/g, '$1').replace(/'{2,}/g, '').replace(/\s+/g, ' ').trim();
    const name = t.split(/:|\(| — /)[0].replace(/, the .*$/, '').trim().replace(/[,;.]$/, ''); if (name.length < 2) continue;
    const key = country + '|' + name.toLowerCase(); if (seen.has(key)) continue; seen.add(key);
    out.push({ n: name, c: country, r: dept || sub, area: sub, title: link && !/^(File|Image|Category):/i.test(link[1]) ? link[1].trim() : null });
  }
  return out;
}
async function buildResorts() {
  log('Resorts: reading the Wikipedia list');
  const W = 'https://en.wikipedia.org/w/api.php?', WD = 'https://www.wikidata.org/w/api.php?';
  const wt = (await get(W + new URLSearchParams({ action: 'parse', page: WIKI_PAGE, prop: 'wikitext|revid', format: 'json', formatversion: '2' }))).parse;
  const list = parseResortList(wt.wikitext);
  /* linked articles: coordinates and Wikidata item; red links (missing articles) get no link */
  const titles = [...new Set(list.map(x => x.title).filter(Boolean))], info = {};
  for (const part of chunk(titles, 50)) {
    const q = (await get(W + new URLSearchParams({ action: 'query', prop: 'coordinates|pageprops|info', inprop: 'url', ppprop: 'wikibase_item', titles: part.join('|'), redirects: '1', colimit: 'max', format: 'json', formatversion: '2' }))).query;
    const to = {}; for (const r of [...(q.normalized || []), ...(q.redirects || [])]) to[r.from] = r.to;
    const pages = {}; for (const p of q.pages || []) pages[p.title] = p;
    for (const t of part) { let u = to[t] || t; u = to[u] || u; const p = pages[u]; if (p && !p.missing) info[t] = { lat: p.coordinates?.[0]?.lat, lon: p.coordinates?.[0]?.lon, qid: p.pageprops?.wikibase_item, url: p.fullurl }; }
  }
  const qids = [...new Set(Object.values(info).map(v => v.qid).filter(Boolean))], wd = {};
  for (const part of chunk(qids, 50)) {
    const e = (await get(WD + new URLSearchParams({ action: 'wbgetentities', ids: part.join('|'), props: 'claims', format: 'json' }))).entities || {};
    for (const [q, x] of Object.entries(e)) { const c = x.claims || {}, v = k => (c[k] || []).map(s => s.mainsnak?.datavalue?.value);
      const co = v('P625')[0]; wd[q] = { resort: v('P31').some(o => o?.id === 'Q130003'), site: v('P856').find(Boolean) || null, lat: co?.latitude, lon: co?.longitude }; }
  }
  let geo = 0;
  for (const x of list) {
    const i = x.title ? info[x.title] : null, w = i?.qid ? wd[i.qid] || {} : {};
    x.wiki = i?.url || null; x.web = w.resort ? w.site : null;
    const fix = RES_FIX[x.c + '|' + x.n];
    if (i?.lat != null) { x.lat = i.lat; x.lon = i.lon; x.src = 'wikipedia'; }
    else if (w.lat != null) { x.lat = w.lat; x.lon = w.lon; x.src = 'wikidata'; }
    else if (fix) { [x.lat, x.lon] = fix; x.src = 'manual'; }
    if (fix && x.src !== 'manual' && !inBox(RES_BOX[x.area] || COUNTRY_BOX[x.c], x.lat, x.lon)) { [x.lat, x.lon] = fix; x.src = 'manual'; }
  }
  /* the rest: OpenStreetMap (Nominatim, 1 request a second), checked against the area's box */
  for (const x of list.filter(x => x.lat == null)) {
    const q = x.n.replace(/\s*\/.*$/, '');
    for (const query of [q + ', ' + x.r, q]) {
      await new Promise(r => setTimeout(r, 1100));
      try {
        const j = await get('https://nominatim.openstreetmap.org/search?' + new URLSearchParams({ q: query, countrycodes: x.c.toLowerCase(), format: 'json', limit: '3' }), { tries: 2, timeout: 30e3 });
        const hit = j.find(h => inBox(RES_BOX[x.area] || COUNTRY_BOX[x.c], +h.lat, +h.lon));
        if (hit) { x.lat = +(+hit.lat).toFixed(5); x.lon = +(+hit.lon).toFixed(5); x.src = 'openstreetmap'; geo++; break; }
      } catch (e) { log('  geocoding failed:', x.n, e.message); }
    }
  }
  const resorts = list.filter(x => x.lat != null && inBox(COUNTRY_BOX[x.c], x.lat, x.lon))
    .map(x => ({ n: x.n, c: x.c, r: x.r, lat: Math.round(x.lat * 1e5) / 1e5, lon: Math.round(x.lon * 1e5) / 1e5, wiki: x.wiki, web: x.web, src: x.src }));
  log('Resorts:', list.length, 'listed,', resorts.length, 'located (' + geo + ' via OpenStreetMap); without a location:', list.filter(x => x.lat == null).map(x => x.n).join(', ') || 'none');
  return { built: NOW, source: 'https://en.wikipedia.org/wiki/' + WIKI_PAGE + ' (revision ' + wt.revid + '), CC BY-SA 4.0', resorts };
}
const csvCell = v => v == null ? '' : /[",\n]/.test(String(v)) ? '"' + String(v).replace(/"/g, '""') + '"' : String(v);
async function resortsOut() {
  const f = path.join(CACHE, 'resorts.json');
  let r = await readJSON(f);
  if (!r || NOW - r.built > 30 * D) { try { r = await buildResorts(); await writeJSON(f, r); status.RES = { ok: true, at: NOW }; } catch (e) { log('Resorts FAILED:', e.message); status.RES = { ok: false, at: NOW, err: String(e.message).slice(0, 300) }; } }
  if (!r) return;
  await writeJSON(path.join(OUT, 'resorts.json'), r);
  const names = { AT: 'Austria', CH: 'Switzerland', FR: 'France', IT: 'Italy', ES: 'Spain' };
  const rows = [['Resort', 'Country', 'Region', 'Latitude', 'Longitude', 'Location source', 'Website', 'Wikipedia'],
    ...r.resorts.map(x => [x.n, names[x.c], x.r, x.lat, x.lon, x.src, x.web, x.wiki])];
  await fs.writeFile(path.join(OUT, 'resorts.csv'), '﻿' + rows.map(a => a.map(csvCell).join(',')).join('\r\n'));
}

/* ================================================================== main */
await fs.mkdir(OUT, { recursive: true }); await fs.mkdir(CACHE, { recursive: true });
const status = {}, parts = [];
for (const [c, fn] of [['CH', switzerland], ['AT', austria], ['FR', france], ['ES', spain]]) {
  try { parts.push(await fn()); status[c] = { ok: true, at: NOW }; }
  catch (e) {
    log(c + ' FAILED:', e.stack || e.message);
    const last = await readJSON(path.join(CACHE, 'live-' + c + '.json'));
    if (last) { parts.push(last); status[c] = { ok: false, at: last.at, err: String(e.message).slice(0, 200) };
      const s = await readJSON(path.join(CACHE, 'season-out-' + c + '.json')); if (s) await writeJSON(path.join(OUT, 'season-' + c + '.json'), s); }
    else status[c] = { ok: false, at: null, err: String(e.message).slice(0, 200) };
  }
}
if (mfObsStatus) status.MFO = mfObsStatus;
for (const c of ['CH', 'AT', 'FR', 'ES']) { const s = await readJSON(path.join(OUT, 'season-' + c + '.json')); if (s) await writeJSON(path.join(CACHE, 'season-out-' + c + '.json'), s); }
try { await avyRegions(); } catch (e) { log('EAWS FAILED:', e.message); const a = await readJSON(path.join(CACHE, 'avy-regions.json')); if (a) await writeJSON(path.join(OUT, 'avy-regions.json'), a); }
await resortsOut();
const live = { v: 1, built: NOW, src: status, st: [], h: {}, d: {}, med: {} };
for (const p of parts) { live.st.push(...p.st); Object.assign(live.h, p.h); Object.assign(live.d, p.d); Object.assign(live.med, p.med); }
await writeJSON(path.join(OUT, 'live.json'), live);
log('done:', live.st.length, 'stations');
if (!parts.length) process.exit(1);
