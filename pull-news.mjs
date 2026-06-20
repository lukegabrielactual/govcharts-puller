const API = process.env.API;
const KEY = process.env.INGEST_KEY;
const SHARD = parseInt(process.env.SHARD || "0", 10);
const SHARDS = Math.max(1, parseInt(process.env.SHARDS || "1", 10));
const LOOP_MIN = parseInt(process.env.LOOP_MIN || "0", 10);
const DRY = process.env.DRY_RUN === "1";

const CONC = 3, GAP_MS = 350, BATCH = 200;
const UA = "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/120.0.0.0 Safari/537.36";
const sig = () => (AbortSignal.timeout ? AbortSignal.timeout(20000) : undefined);
const FEED_BACKOFF = [2000, 4000];
const sleep = (ms) => new Promise((res) => setTimeout(res, ms));

async function loadList() {
  for (let a = 0; a < 4; a++) {
    try {
      const r = await fetch(`${API}/entities`, { headers: { "user-agent": UA }, signal: sig() });
      if (r.ok) { const j = await r.json(); if (Array.isArray(j.entities)) return j.entities; }
    } catch (e) { }
    await sleep(1500 * (a + 1));
  }
  throw new Error("list unavailable");
}

function terms(e) {
  if (Array.isArray(e.q)) return e.q;
  return [e.raw ? e.q : (e.noisy ? `"${e.q}"` : `"${e.q}" OR "${e.id}"`)];
}

function feedURL(term) {
  const q = encodeURIComponent(`${term} when:7d`);
  return `https://news.google.com/rss/search?q=${q}&hl=en-US&gl=US&ceid=US:en`;
}

function parseItems(xml) {
  const items = [];
  for (const raw of xml.split("<item>").slice(1)) {
    const body = raw.split("</item>")[0];
    const pick = (tag) => { const m = body.match(new RegExp(`<${tag}[^>]*>([\\s\\S]*?)</${tag}>`)); return m ? m[1] : ""; };
    const strip = (s) => s.replace(/<!\[CDATA\[([\s\S]*?)\]\]>/g, "$1").replace(/<[^>]+>/g, "")
      .replace(/&amp;/g, "&").replace(/&lt;/g, "<").replace(/&gt;/g, ">")
      .replace(/&#39;|&apos;/g, "'").replace(/&quot;/g, '"').replace(/&nbsp;/g, " ").trim();
    let title = strip(pick("title"));
    const link = strip(pick("link"));
    const pub = pick("pubDate");
    let src = strip(pick("source"));
    if (!src && title.includes(" - ")) { const i = title.lastIndexOf(" - "); src = title.slice(i + 3); title = title.slice(0, i); }
    else if (src && title.endsWith(" - " + src)) { title = title.slice(0, title.length - (src.length + 3)); }
    const d = pub ? Date.parse(pub) : 0;
    if (title && link) items.push({ t: title, s: src || "", u: link, d: d || Date.now() });
  }
  return items;
}

async function fetchTerm(term) {
  for (let a = 0; a < 3; a++) {
    try {
      const r = await fetch(feedURL(term), { headers: { "user-agent": UA }, signal: sig() });
      if (r.ok) return parseItems(await r.text());
    } catch (e) { }
    if (a < 2) await sleep(FEED_BACKOFF[a] + Math.floor(Math.random() * 800));
  }
  return null;
}

async function fetchEntity(e) {
  const lists = await Promise.all(terms(e).map((t) => fetchTerm(t)));
  if (!lists.some((l) => l !== null)) return null;
  const seen = new Set(), all = [];
  for (const list of lists) { if (!list) continue; for (const a of list) { if (!seen.has(a.u)) { seen.add(a.u); all.push(a); } } }
  return all.map((a) => ({ entity: e.id, kind: e.kind, title: a.t, source: a.s, url: a.u, published: new Date(a.d).toISOString() }));
}

async function pool(items, fn) {
  let i = 0; const results = [];
  const worker = async () => {
    while (i < items.length) {
      const idx = i++;
      if (idx > 0) await sleep(GAP_MS);
      try { results[idx] = await fn(items[idx]); } catch (e) { results[idx] = null; }
    }
  };
  await Promise.all(Array.from({ length: Math.min(CONC, items.length) }, worker));
  return results;
}

async function postItems(items) {
  if (DRY) return { stored: 0, skipped: items.length };
  const r = await fetch(`${API}/admin/news-ingest?key=${encodeURIComponent(KEY)}`, {
    method: "POST", headers: { "content-type": "application/json" }, body: JSON.stringify({ items }),
  });
  const t = await r.text(); let j = {}; try { j = JSON.parse(t); } catch (e) { }
  return { status: r.status, ...j };
}

async function sweep(slice) {
  const per = await pool(slice, fetchEntity);
  let all = [], ok = 0, failed = 0;
  per.forEach((rows) => { if (rows === null) { failed++; return; } ok++; all = all.concat(rows); });
  console.log(`fetched ${ok}/${slice.length} (${failed} failed), ${all.length} items`);
  let stored = 0, skipped = 0;
  for (let i = 0; i < all.length; i += BATCH) {
    const res = await postItems(all.slice(i, i + BATCH));
    if (res && typeof res.stored === "number") stored += res.stored;
    if (res && typeof res.skipped === "number") skipped += res.skipped;
    if (res && res.status && res.status !== 200) throw new Error(`ingest ${res.status}`);
  }
  console.log(DRY ? "dry run" : `stored ${stored}, skipped ${skipped}`);
}

async function main() {
  if (!API) { console.error("API missing"); process.exit(1); }
  if (!DRY && !KEY) { console.error("INGEST_KEY missing"); process.exit(1); }
  const list = await loadList();
  const slice = list.filter((_, i) => i % SHARDS === SHARD);
  console.log(`shard ${SHARD}/${SHARDS}: ${slice.length}/${list.length}`);
  if (!slice.length) return;
  const deadline = Date.now() + LOOP_MIN * 60 * 1000;
  let pass = 0;
  do {
    pass++;
    const t0 = Date.now();
    try { await sweep(slice); } catch (e) { console.error(e && e.message); process.exit(1); }
    console.log(`pass ${pass} ${((Date.now() - t0) / 1000).toFixed(1)}s`);
    if (LOOP_MIN <= 0) break;
    const wait = Math.max(0, 60000 - (Date.now() - t0));
    if (Date.now() + wait >= deadline) break;
    if (wait) await sleep(wait);
  } while (Date.now() < deadline);
}
main().catch((e) => { console.error(e && e.message); process.exit(1); });
