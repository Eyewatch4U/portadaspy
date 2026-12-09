/**
 * PORTADAS PY · RESPALDO (Meltwater + scrapers directos) — Eyewatch Intelligence Unit
 * ------------------------------------------------------------------------------------
 * Worker APARTE. El worker de portadas diarias NO scrapea nada de esto: cuando vivapy no
 * trae un diario, le pregunta a este worker por SERVICE BINDING (GET /py.json) y este
 * recorre la GUÍA DE PLANES de cada medio y devuelve el link de la imagen.
 *
 * Fuentes:
 *   • Meltwater: repo Eyewatch4U/portadaspy (GitHub Actions + capture_meltwater.py) abre el
 *     tablero "PORTADAS PY", baja el .json.gz y POSTea el JSON crudo a /ingest con el header
 *     x-sync-token. Acá se identifica cada diario por la cuenta de X y se guarda en KV.
 *   • Scrapers directos (se ejecutan en el momento de la consulta): PressReader, abc.com.py,
 *     lanacion.com.py (Issuu), nanduti.com.py, mediosdelestado.gov.py (IP), 1000noticias.com.py,
 *     kiosko.net.
 *
 * EDICIÓN: cuenta para la edición del día lo publicado desde las 17:00 UY del día anterior
 * hasta las 16:59 UY del día. Si el texto del post trae otra fecha ("TAPA 08/12/2026"), se descarta.
 *
 * RUTAS:
 *   POST /ingest                        header x-sync-token: SYNC_TOKEN (o ?token=INGEST_TOKEN)
 *                                       body = JSON crudo del tablero, export { documents } o { url: "<.json.gz>" }
 *   GET  /py.json?token=XXX[&date=][&ordenes=1001,1005]
 *        → recorre la guía de los medios pedidos (todos si no se indica) y devuelve
 *          { portadas:[{orden,medio,image,plan,tipo}], sin_tapa:[{orden,medio,intentos}] }
 *   GET  /guia?token=XXX[&date=]        → prueba TODOS los planes de cada medio, sin cortar (validación)
 *   GET  /debug?token=XXX[&date=]       → lo que levantó Meltwater + cuentas sin identificar
 *   GET  /tablero[?date=]               → vista simple de lo que levantó Meltwater
 *
 * BINDINGS: PORTADAS_PY_MW (KV)
 * SECRETS:  SYNC_TOKEN (el mismo del repo portadaspy) · INGEST_TOKEN (lectura: /py.json, /guia, /debug)
 */

// Corte de edición: 17:00 UY. Publicado + 7 h → fecha UY de la edición.
const HORAS_ADELANTO_EDICION = 7;
const DIAS_RETENCION = 15;
const MELTWATER_PY_INPUTS = ["DEVELOP_PORTADAS PY"];
const UA = "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/120.0 Safari/537.36";

// ── Catálogo PY: MISMOS códigos y nombres que MEDIOS_PY del worker de portadas.
const MEDIOS_PY = [
  { orden: 1001, medio: "ABC" },
  { orden: 1002, medio: "La Nación" },
  { orden: 1003, medio: "Última Hora" },
  { orden: 1004, medio: "5 Días" },
  { orden: 1005, medio: "Ñandutí" },
  { orden: 1006, medio: "La Tribuna" },
  { orden: 1007, medio: "Infonegocios" },
  { orden: 1008, medio: "1000 Noticias" },
  { orden: 1009, medio: "Market Data" },
  { orden: 1010, medio: "ADN" },
  { orden: 1011, medio: "El Cronista" },
  { orden: 1012, medio: "IP", alias: ["agencia de informacion paraguaya", "ip paraguay", "ip agencia", "agencia ip", "informacion paraguaya"] },
  { orden: 1013, medio: "El Independiente", alias: ["independiente", "el independiente py"] },
  { orden: 1014, medio: "del Paraguay", alias: ["delparaguay", "del paraguay", "delpynews"] },
  { orden: 1015, medio: "El Nacional" },
  { orden: 1016, medio: "Cuarto Poder" },
  { orden: 1017, medio: "Judiciales", alias: ["judiciales.net", "judiciales net"] },
  { orden: 1018, medio: "Popular" },
  { orden: 1019, medio: "Crónica" },
  { orden: 1020, medio: "Extra" }
];

// ── GUÍA DE PLANES por medio (el plan A, vivapy, lo corre el worker de portadas) ──
const GUIA_PY = {
  1001: [{ plan: "B", tipo: "pressreader", titleId: "e834" }, { plan: "C", tipo: "abc-web" }],                                   // ABC
  1002: [{ plan: "B", tipo: "lanacion-web" }, { plan: "C", tipo: "kiosko", url: "https://es.kiosko.net/py/np/nacion.html" }],   // La Nación
  1005: [{ plan: "B", tipo: "nanduti-web" }, { plan: "C", tipo: "meltwater" }],                                                   // Ñandutí
  1008: [{ plan: "B", tipo: "1000noticias-web" }, { plan: "C", tipo: "meltwater" }],                                              // 1000 Noticias
  1012: [{ plan: "B", tipo: "ip-web" }, { plan: "C", tipo: "meltwater" }]                                                         // IP
};
// Resto (Última Hora, 5 Días, La Tribuna, Infonegocios, Market Data, ADN, El Cronista,
// El Independiente, del Paraguay, El Nacional, Cuarto Poder, Judiciales, Popular, Crónica, Extra).
const GUIA_PY_DEFAULT = [{ plan: "B", tipo: "meltwater" }];
const guiaPY = (orden) => GUIA_PY[orden] || GUIA_PY_DEFAULT;

// ── Identificación de cuentas de X (verificadas con el tablero del 09/12/2026). Ampliar con /debug.
const AUTOR_ID_PY = {
  "19923515":            "ABC",
  "30054530":            "Última Hora",
  "260427586":           "5 Días",
  "80894808":            "Ñandutí",
  "2330660816":          "Infonegocios",
  "1270700405706670082": "Market Data",
  "815959410":           "ADN",
  "1557192123245527043": "El Cronista",
  "1602366048157798425": "El Independiente",
  "718956501923192833":  "del Paraguay",
  "1291011046090711040": "El Nacional",
  "4049383006":          "Popular"
};
const HANDLE_PY = {
  "ultimahoracom": "Última Hora", "5diaspy": "5 Días", "nanduti": "Ñandutí",
  "infonegocios_py": "Infonegocios", "marketdata_py": "Market Data", "adn_paraguayo": "ADN",
  "elcronistapy": "El Cronista", "elindepy": "El Independiente", "delpynews": "del Paraguay",
  "elnacionalpy": "El Nacional", "somospopupy": "Popular"
};
// Pistas fuertes (dominios / handles) para cuentas nuevas sin mapear.
const PISTAS_PY = {
  "ABC": ["abc.com.py"], "La Nación": ["lanacion.com.py"], "Última Hora": ["ultimahora.com"],
  "5 Días": ["5dias.com.py"], "Ñandutí": ["nanduti.com.py"], "La Tribuna": ["latribuna.com.py"],
  "Infonegocios": ["infonegocios.com.py"], "1000 Noticias": ["1000noticias.com.py"],
  "Market Data": ["marketdata.com.py"], "ADN": ["adndigital.com.py"], "El Cronista": ["elcronista.com.py"],
  "IP": ["ip.gov.py", "mediosdelestado.gov.py"], "El Independiente": ["independiente.com.py"],
  "del Paraguay": ["delparaguay.com.py", "delpynews"], "El Nacional": ["elnacional.com.py"],
  "Cuarto Poder": ["cuartopoder.com.py"], "Judiciales": ["judiciales.net"], "Popular": ["popular.com.py"],
  "Crónica": ["cronica.com.py"], "Extra": ["extra.com.py"]
};

const MESES = ["enero","febrero","marzo","abril","mayo","junio","julio","agosto","septiembre","octubre","noviembre","diciembre"];

export default {
  async fetch(request, env) {
    const url = new URL(request.url);
    const p = url.pathname;
    if (p === "/ingest" && request.method === "POST") return await ingest(request, env, url);
    if (p === "/py.json") return await apiPY(env, url);
    if (p === "/guia")    return await apiGuia(env, url);
    if (p === "/debug")   return await apiDebug(env, url);
    if (p === "/tablero") return await tablero(env, url);
    return Response.redirect(url.origin + "/tablero", 302);
  }
};

function authOK(env, url) { return env.INGEST_TOKEN && url.searchParams.get("token") === env.INGEST_TOKEN; }
// Ingesta: header x-sync-token (capture_meltwater.py) contra SYNC_TOKEN, o ?token= contra INGEST_TOKEN.
function authIngest(env, request, url) {
  const h = (request.headers.get("x-sync-token") || "").trim();
  if (h && ((env.SYNC_TOKEN && h === env.SYNC_TOKEN) || (env.INGEST_TOKEN && h === env.INGEST_TOKEN))) return true;
  return authOK(env, url);
}

/* ═════════════════ MELTWATER: INGESTA ═════════════════ */
async function ingest(request, env, url) {
  if (!authIngest(env, request, url)) return json({ error: "unauthorized" }, 401);
  let body;
  try { body = await request.json(); } catch (e) { return json({ error: "JSON inválido" }, 400); }

  let data = body, origen = "export directo";
  if (body && typeof body.url === "string" && body.url) {
    origen = "link";
    try { data = await bajarJSON(body.url); }
    catch (e) { return json({ ok: false, error: "no se pudo bajar el link: " + String(e) }, 502); }
  }

  const docs = extraerDocumentos(data);
  if (!docs.length) return json({ ok: false, origen, error: "el JSON no trae publicaciones con imagen" }, 422);

  const porEdicion = {}, sinMatch = {};
  let descartados = 0, fechaDistinta = 0;
  for (const d of docs) {
    if (!docEsBusquedaPY(d)) { descartados++; continue; }
    const t = Date.parse(d.published_date || "");
    if (!Number.isFinite(t)) { descartados++; continue; }
    // Edición por hora de publicación (corte 17:00 UY del día anterior).
    const fecha = fechaUY(t + HORAS_ADELANTO_EDICION * 3600000);
    // Si el texto trae una fecha y no es la de la edición → tapa de otro día (repost) → fuera.
    const enTexto = fechaEnTexto(d.content.body, fecha);
    if (enTexto && enTexto !== fecha) { fechaDistinta++; continue; }
    const md = matchMedioPY_doc(d);
    if (!md) { (sinMatch[fecha] = sinMatch[fecha] || []).push(resumenDoc(d)); continue; }
    const m = porEdicion[fecha] || (porEdicion[fecha] = new Map());
    const prev = m.get(md.orden);
    if (!prev || t > prev.t) m.set(md.orden, { orden: md.orden, medio: md.medio, image: imagenGrande(d.content.image),
      publicado: new Date(t).toISOString(), url: d.url || "", autor: d.author.handle || d.author.name || "", t });
  }

  const limite = fechaUY(Date.now() - DIAS_RETENCION * 86400000);
  const resumen = {};
  for (const fecha of new Set([...Object.keys(porEdicion), ...Object.keys(sinMatch)])) {
    if (fecha < limite) continue;
    const prev = await leerMW(env, fecha);
    const acum = new Map((prev.portadas || []).map(x => [x.orden, x]));
    for (const it of (porEdicion[fecha] || new Map()).values()) {
      const ya = acum.get(it.orden);
      if (!ya || Date.parse(it.publicado) >= Date.parse(ya.publicado)) acum.set(it.orden, it);
    }
    const sm = dedupe([...(sinMatch[fecha] || []), ...(prev.sin_identificar || [])], x => x.image).slice(0, 40);
    const ed = { fecha, actualizado: new Date().toISOString(),
      portadas: [...acum.values()].map(({ t, ...r }) => r).sort((a, b) => a.orden - b.orden), sin_identificar: sm };
    await env.PORTADAS_PY_MW.put("mwpy:" + fecha, JSON.stringify(ed), { expirationTtl: (DIAS_RETENCION + 2) * 86400 });
    resumen[fecha] = { portadas: ed.portadas.length, sin_identificar: sm.length };
  }
  await env.PORTADAS_PY_MW.put("mwpy:_ultimo_ingest", JSON.stringify({ en: new Date().toISOString(), origen, documentos: docs.length, descartados, fechaDistinta, resumen }));
  return json({ ok: true, origen, documentos: docs.length, descartados, otra_fecha_en_texto: fechaDistinta, ediciones: resumen });
}

async function bajarJSON(u) {
  const r = await fetch(u, { headers: { "Accept": "application/json, application/gzip, */*" }, cf: { cacheTtl: 0 } });
  if (!r.ok) { await r.body?.cancel().catch(() => {}); throw new Error("HTTP " + r.status); }
  const buf = new Uint8Array(await r.arrayBuffer());
  let texto;
  if (buf.length > 2 && buf[0] === 0x1f && buf[1] === 0x8b) {
    texto = await new Response(new Blob([buf]).stream().pipeThrough(new DecompressionStream("gzip"))).text();
  } else texto = new TextDecoder().decode(buf);
  return JSON.parse(texto);
}

// Recorre todo el JSON y junta los objetos que parecen publicaciones con imagen
// (export: documents[]; tablero: insightPage → … → data.hits[].gyda, incluidos los "grouped").
function extraerDocumentos(data) {
  const out = [], vistos = new Set(), pila = [data];
  let pasos = 0;
  while (pila.length && pasos < 500000) {
    pasos++;
    const o = pila.pop();
    if (!o || typeof o !== "object") continue;
    if (Array.isArray(o)) { for (const x of o) pila.push(x); continue; }
    const d = normalizarDoc(o);
    if (d && !vistos.has(d.content.image)) { vistos.add(d.content.image); out.push(d); continue; }
    for (const k in o) { const v = o[k]; if (v && typeof v === "object") pila.push(v); }
  }
  return out;
}

// Primera imagen del post = la tapa (la segunda suele ser contratapa/suplemento).
function normalizarDoc(o) {
  const obj = (x) => (x && typeof x === "object" && !Array.isArray(x)) ? x : {};
  const c = obj(o.content);
  let img = c.image || o.image || o.imageUrl || o.image_url || "";
  if (!img && Array.isArray(o.images)) { const i0 = o.images.find(x => x && (x.link || x.url)); if (i0) img = i0.link || i0.url; }
  if (!img && Array.isArray(o.media) && o.media[0]) img = o.media[0].url || o.media[0].media_url || "";
  const fecha = o.published_date || o.publishedDate || o.publish_date || o.date || "";
  if (typeof img !== "string" || !esImagen(img) || typeof fecha !== "string" || !fecha) return null;
  const a = obj(o.author), ma = obj(o.mainAuthor);
  const a0 = (Array.isArray(o.authors) && o.authors[0]) ? o.authors[0] : {};
  const ai = obj(a0.authorInfo);
  const en = obj(o.enrichments);
  return {
    published_date: fecha,
    url: o.url || o.originalUrl || "",
    author: {
      name: a.name || a0.name || ai.rawName || (typeof o.author === "string" ? o.author : ""),
      handle: String(a.handle || ma.handle || ai.handle || a0.handle || "").replace(/^@/, "").toLowerCase(),
      external_id: String(a.external_id || ma.externalId || ai.externalId || a0.twitterId || "").replace(/^.*:/, ""),
      profile_url: a.profile_url || a0.url || ""
    },
    source: Object.keys(obj(o.source)).length ? obj(o.source) : { name: o.source_name || "", domain: o.source_domain || "" },
    content: { image: img, title: c.title || o.title || "", body: c.body || c.opening_text || o.body || o.text || "" },
    matched: Object.keys(obj(o.matched)).length ? obj(o.matched) : { hit_sentence: o.matchSentence || "" },
    enrichments: { named_entities: Array.isArray(en.named_entities) ? en.named_entities : (Array.isArray(o.namedEntities) ? o.namedEntities : []) }
  };
}

function esImagen(u) {
  const low = (u || "").toLowerCase().split("?")[0];
  if (!/^https?:\/\//.test(low)) return false;
  if (low.includes("video.twimg") || /\.(mp4|mov|m3u8|webm)$/.test(low)) return false;
  return /\.(jpg|jpeg|png|webp)$/.test(low) || /fbcdn\.net|pbs\.twimg\.com\/media/.test(low);
}
function imagenGrande(u) {
  try { const x = new URL(u); if (x.hostname === "pbs.twimg.com" && !x.searchParams.has("name")) { x.searchParams.set("name", "large"); return x.href; } } catch (e) {}
  return u;
}
function docEsBusquedaPY(d) {
  const inputs = Array.isArray(d.matched.inputs) ? d.matched.inputs : [];
  return !inputs.length || inputs.some(i => i && MELTWATER_PY_INPUTS.includes(i.name));
}
// "09/12/2026", "09.12.2026" o "9 de diciembre (de 2026)" → YYYY-MM-DD (año de la edición si falta).
function fechaEnTexto(texto, ref) {
  const t = normTxt(texto || "");
  const yRef = Number((ref || "").slice(0, 4)) || new Date().getUTCFullYear();
  const pad = (n) => String(n).padStart(2, "0");
  let m = t.match(/\b(\d{1,2})[\/.](\d{1,2})[\/.](\d{4})\b/);
  if (m && +m[2] >= 1 && +m[2] <= 12) return `${m[3]}-${pad(m[2])}-${pad(m[1])}`;
  m = t.match(new RegExp("\\b(\\d{1,2}) de (" + MESES.join("|") + ")(?: de (\\d{4}))?"));
  if (m) return `${m[3] || yRef}-${pad(MESES.indexOf(m[2]) + 1)}-${pad(m[1])}`;
  return null;
}

const norm = s => (s || "").toLowerCase().normalize("NFD").replace(/[\u0300-\u036f]/g, "").replace(/[^a-z0-9]/g, "");
const normTxt = s => (s || "").toLowerCase().normalize("NFD").replace(/[\u0300-\u036f]/g, "");

function matchMedioPY_doc(d) {
  const porId = AUTOR_ID_PY[d.author.external_id || ""] || HANDLE_PY[d.author.handle || ""];
  if (porId) return MEDIOS_PY.find(x => x.medio === porId) || null;
  for (const cand of [d.author.name, d.author.handle, d.source.name]) {
    if (norm(cand).length < 3) continue;
    const hit = matchNombrePY(cand);
    if (hit) return hit;
  }
  const nes = (d.enrichments.named_entities || []).map(e => (e && e.name) || "").join(" ");
  const blob = normTxt([d.author.handle, d.author.profile_url, d.source.domain, d.url, d.content.title, d.content.body, d.matched.hit_sentence, nes].filter(Boolean).join(" "));
  for (const md of MEDIOS_PY) if ((PISTAS_PY[md.medio] || []).some(p => blob.includes(p))) return md;
  return null;
}
function matchNombrePY(nombre) {
  const n = norm(nombre);
  if (!n || /prensa/.test(n)) return null;
  const crudo = (nombre || "").toLowerCase();
  if ((/1000|\bmil\b/.test(crudo) && /noticias?/.test(crudo)) || n === "1000") return MEDIOS_PY.find(m => m.orden === 1008);
  for (const m of MEDIOS_PY) for (const a of (m.alias || [])) { const na = norm(a); if (na && (n === na || n.includes(na) || na.includes(n))) return m; }
  for (const m of MEDIOS_PY) {
    const base = norm(m.medio);
    if (base.length <= 2) { if (n === base) return m; continue; }
    if (n === base || n.includes(base) || base.includes(n)) return m;
  }
  return null;
}
function resumenDoc(d) {
  return { autor: d.author.name, handle: d.author.handle, external_id: d.author.external_id, publicado: d.published_date, image: d.content.image };
}

/* ═════════════════ SCRAPERS DIRECTOS ═════════════════ */
async function fetchText(u) {
  try {
    const r = await fetch(u, { headers: { "User-Agent": UA, "Accept-Language": "es-ES,es;q=0.9" }, cf: { cacheTtl: 0 } });
    if (!r.ok) { await r.body?.cancel().catch(() => {}); return ""; }
    return await r.text();
  } catch (e) { return ""; }
}
// 200 + content-type image/* + tamaño mínimo (descarta placeholders).
async function imagenExiste(u, referer) {
  try {
    const h = { "User-Agent": UA, "Accept": "image/webp,image/avif,image/*,*/*" };
    if (referer) h["Referer"] = referer;
    const r = await fetch(u, { headers: h, cf: { cacheTtl: 0 } });
    const ct = (r.headers.get("content-type") || "").toLowerCase();
    const len = Number(r.headers.get("content-length") || "0");
    await r.body?.cancel().catch(() => {});
    return r.ok && ct.startsWith("image/") && !(len && len < 1500);
  } catch (e) { return false; }
}
const partes = (fecha) => { const [Y, M, D] = fecha.split("-"); return { Y, M, D, d: Number(D), mes: MESES[Number(M) - 1] }; };
const sinTamWP = (u) => u.replace(/-\d{2,4}x\d{2,4}(\.(?:jpe?g|png|webp))$/i, "$1");

// ABC (plan B): PressReader por titleId + fecha de HOY (no cae a días anteriores).
async function scrPressreader(fecha, paso) {
  const u = `https://t.prcdn.co/img?file=${paso.titleId}${fecha.replace(/-/g, "")}00000000001001&page=1&width=1400&hash=0`;
  return (await imagenExiste(u, "https://www.pressreader.com/")) ? u : null;
}
// ABC (plan C): archivo de la edición impresa (TAPA-ABC-AAAAMMDD.jpg); respaldo, scrapear abc.com.py.
async function scrAbcWeb(fecha) {
  const ymd = fecha.replace(/-/g, "");
  const s3 = `https://hojeable.s3-sa-east-1.amazonaws.com/ediciones/preview/TAPA-ABC-${ymd}.jpg`;
  if (await imagenExiste(s3, "https://www.abc.com.py/")) return s3;
  for (const pag of ["https://www.abc.com.py/edicion-impresa/", "https://www.abc.com.py/"]) {
    const html = (await fetchText(pag)).replace(/&amp;/g, "&").replace(/%3A/gi, ":").replace(/%2F/gi, "/");
    const m = html.match(new RegExp("https?://hojeable\\.s3[^\"'\\s&?]*?/ediciones/preview/TAPA-ABC-" + ymd + "\\.jpe?g", "i"));
    if (m) return m[0];
  }
  return null;
}
// La Nación (plan B): /tapa/AAAA/MM/DD/edicion-impresa-D-de-mes-de-AAAA/ → impreso de Issuu → página 1.
async function scrLaNacion(fecha) {
  const p = partes(fecha);
  const html = await fetchText(`https://www.lanacion.com.py/tapa/${p.Y}/${p.M}/${p.D}/edicion-impresa-${p.d}-de-${p.mes}-de-${p.Y}/`);
  if (!html) return null;
  const docId = (html.match(/(?:svg\.issuu\.com|image\.isu\.pub)\/([0-9]{12}-[0-9a-f]{32})\//i) || [])[1];
  if (docId) { const u = `https://image.isu.pub/${docId}/jpg/page_1.jpg`; if (await imagenExiste(u)) return u; }
  const embeds = [...html.matchAll(/issuu\.com\/embed\.html\?[^"'\s<>]*?\bd=([a-z0-9_\-]+)[^"'\s<>]*?\bu=([a-z0-9_\-]+)/gi)].map(x => ({ d: x[1], u: x[2] }));
  const imp = embeds.find(e => /impreso/i.test(e.d)) || embeds[0];
  if (!imp) return null;
  let thumb = null;
  try { thumb = JSON.parse(await fetchText(`https://issuu.com/oembed?format=json&url=${encodeURIComponent("https://issuu.com/" + imp.u + "/docs/" + imp.d)}`)).thumbnail_url; } catch (e) {}
  if (!thumb) return null;
  const full = thumb.replace(/page_1_thumb_[a-z]+\.jpg/i, "page_1.jpg");
  return (full !== thumb && await imagenExiste(full)) ? full : thumb;
}
// La Nación (plan C): kiosko.net, solo si la imagen es de HOY.
async function scrKiosko(fecha, paso) {
  const html = await fetchText(paso.url);
  const m = html.match(/https?:\/\/img\.kiosko\.net\/[^"'\s)]+\.(?:jpg|png)/i);
  if (!m) return null;
  // sufijo de ancho .750 = versión grande de kiosko
  const big = /\.\d{2,4}\.(jpg|png)$/i.test(m[0]) ? m[0].replace(/\.\d{2,4}\.(jpg|png)$/i, ".750.$1") : m[0].replace(/\.(jpg|png)$/i, ".750.$1");
  return big.includes("/" + fecha.replace(/-/g, "/") + "/") ? big : null;
}
// Ñandutí (plan B): /tapas, imagen cuyo title/alt dice la fecha de hoy ("Tapa 9 de diciembre").
async function scrNanduti(fecha) {
  const p = partes(fecha);
  const html = await fetchText("https://nanduti.com.py/tapas");
  for (const tag of (html.match(/<img\b[^>]*>/gi) || [])) {
    const src = (tag.match(/\bsrc=["']([^"']+\/wp-content\/uploads\/[^"']+\.(?:jpe?g|png|webp))["']/i) || [])[1];
    if (!src) continue;
    const etq = normTxt(((tag.match(/\btitle=["']([^"']*)["']/i) || [])[1] || "") + " " + ((tag.match(/\balt=["']([^"']*)["']/i) || [])[1] || ""));
    if (new RegExp("\\b" + p.d + " de " + p.mes + "\\b").test(etq)) return src.replace(/&amp;/g, "&");
  }
  return null;
}
// IP (plan B): "Tapa del Día" de mediosdelestado.gov.py/ip/ → uploads/AAAA/MM/DD_MM.webp de HOY, tamaño completo.
async function scrIP(fecha) {
  const p = partes(fecha);
  const html = await fetchText("https://mediosdelestado.gov.py/ip/");
  const m = html.match(new RegExp("https?://mediosdelestado\\.gov\\.py/wp-content/uploads/\\d{4}/\\d{2}/" + p.D + "_" + p.M + "(?:-\\d+x\\d+)?\\.(?:webp|jpe?g|png)", "i"));
  if (m) return sinTamWP(m[0]);
  const base = `https://mediosdelestado.gov.py/wp-content/uploads/${p.Y}/${p.M}/${p.D}_${p.M}`;
  for (const ext of ["webp", "jpg"]) if (await imagenExiste(`${base}.${ext}`, "https://mediosdelestado.gov.py/ip/")) return `${base}.${ext}`;
  return null;
}
// 1000 Noticias (plan B): /category/portada/. Cada portada es una nota /AAAA/MM/DD/<d>-<mes>-AAAA/
// con la tapa en el data-src del thumbnail (…-750x937.jpeg). Se toma la de HOY en tamaño completo.
// Respaldo dentro del mismo plan: la nota del día directa, /AAAA/MM/DD/<d>-<mes>-AAAA/, cuya
// imagen destacada (img.wp-post-image) viene recortada (…-750x375.jpeg) → se pide la original.
async function scr1000Noticias(fecha) {
  const p = partes(fecha);
  const ref = "https://1000noticias.com.py/";
  const original = async (u) => { const full = sinTamWP(u); return (full !== u && await imagenExiste(full, ref)) ? full : u; };

  // 1) Página de portadas: la nota de HOY y el data-src de su thumbnail.
  const html = await fetchText("https://1000noticias.com.py/category/portada/");
  const re = new RegExp('href=["\']https?://1000noticias\\.com\\.py/' + p.Y + '/' + p.M + '/' + p.D + '/[^"\']*["\'][\\s\\S]{0,800}?data-src=["\']([^"\']+/wp-content/uploads/[^"\']+\\.(?:jpe?g|png|webp))["\']', "i");
  const m = html && html.match(re);
  if (m) return await original(m[1]);

  // 2) La nota del día directa (ej. /2026/12/09/9-diciembre-2026/): imagen destacada.
  const nota = await fetchText(`https://1000noticias.com.py/${p.Y}/${p.M}/${p.D}/${p.d}-${p.mes}-${p.Y}/`);
  if (!nota) return null;
  const tag = (nota.match(/<img\b[^>]*\bwp-post-image\b[^>]*>/i) || [])[0] || "";
  const src = (tag.match(/\bdata-src=["']([^"']+\/wp-content\/uploads\/[^"']+\.(?:jpe?g|png|webp))["']/i) ||
               tag.match(/\bsrc=["']([^"']+\/wp-content\/uploads\/[^"']+\.(?:jpe?g|png|webp))["']/i) || [])[1];
  return src ? await original(src.replace(/&amp;/g, "&")) : null;
}

/* ═════════════════ GUÍA ═════════════════ */
async function ejecutarPaso(paso, orden, fecha, ctx) {
  if (paso.tipo === "meltwater") {
    if (!ctx.mw) ctx.mw = new Map(((await leerMW(ctx.env, fecha)).portadas || []).map(x => [Number(x.orden), x]));
    const it = ctx.mw.get(Number(orden));
    return it ? { img: it.image } : { img: null, nota: "no estaba en el tablero de Meltwater" };
  }
  const f = { "pressreader": scrPressreader, "abc-web": scrAbcWeb, "lanacion-web": scrLaNacion, "kiosko": scrKiosko,
              "nanduti-web": scrNanduti, "ip-web": scrIP, "1000noticias-web": scr1000Noticias }[paso.tipo];
  if (!f) return { img: null, nota: "tipo de plan desconocido" };
  const img = await f(fecha, paso);
  return img ? { img } : { img: null, nota: "sin tapa de hoy en la fuente" };
}

// GET /py.json → recorre la guía de cada medio pedido y corta en el primer plan con imagen.
async function apiPY(env, url) {
  if (!authOK(env, url)) return json({ error: "unauthorized" }, 401);
  const fecha = url.searchParams.get("date") || fechaUY(Date.now());
  const pedidos = (url.searchParams.get("ordenes") || "").split(",").map(Number).filter(Boolean);
  const medios = pedidos.length ? MEDIOS_PY.filter(m => pedidos.includes(m.orden)) : MEDIOS_PY;
  const ctx = { env }, portadas = [], sin_tapa = [];
  for (const m of medios) {
    const intentos = [];
    let hit = null;
    for (const paso of guiaPY(m.orden)) {
      let r; try { r = await ejecutarPaso(paso, m.orden, fecha, ctx); } catch (e) { r = { img: null, nota: "error: " + String(e) }; }
      if (r.img) { hit = { orden: m.orden, medio: m.medio, image: r.img, plan: paso.plan, tipo: paso.tipo }; break; }
      intentos.push(paso.plan + " " + paso.tipo + ": " + r.nota);
    }
    if (hit) portadas.push(hit); else sin_tapa.push({ orden: m.orden, medio: m.medio, intentos });
  }
  return json({ ok: true, fecha, portadas, sin_tapa });
}

// GET /guia → prueba TODOS los planes de cada medio, sin cortar en el primero (validación de fuentes).
async function apiGuia(env, url) {
  if (!authOK(env, url)) return json({ error: "unauthorized" }, 401);
  const fecha = url.searchParams.get("date") || fechaUY(Date.now());
  const ctx = { env }, out = [];
  for (const m of MEDIOS_PY) {
    const planes = [];
    for (const paso of guiaPY(m.orden)) {
      let r; try { r = await ejecutarPaso(paso, m.orden, fecha, ctx); } catch (e) { r = { img: null, nota: "error: " + String(e) }; }
      planes.push({ plan: paso.plan, tipo: paso.tipo, ok: !!r.img, image: r.img || null, nota: r.nota || "" });
    }
    out.push({ orden: m.orden, medio: m.medio, planes });
  }
  return json({ fecha, medios: out });
}

/* ═════════════════ KV / DEBUG / VISTA ═════════════════ */
async function leerMW(env, fecha) {
  try { const r = await env.PORTADAS_PY_MW.get("mwpy:" + fecha); return r ? JSON.parse(r) : {}; } catch (e) { return {}; }
}
async function apiDebug(env, url) {
  if (!authOK(env, url)) return json({ error: "unauthorized" }, 401);
  const fecha = url.searchParams.get("date") || fechaUY(Date.now());
  const ed = await leerMW(env, fecha);
  const portadas = ed.portadas || [];
  let ultimo = null; try { const r = await env.PORTADAS_PY_MW.get("mwpy:_ultimo_ingest"); if (r) ultimo = JSON.parse(r); } catch (e) {}
  return json({ ok: true, fecha, actualizado: ed.actualizado || null, meltwater: portadas,
    sin_meltwater: MEDIOS_PY.filter(m => !portadas.some(p => p.orden === m.orden)).map(m => m.orden + " " + m.medio),
    sin_identificar: ed.sin_identificar || [], ultimo_ingest: ultimo });
}
async function tablero(env, url) {
  const fecha = url.searchParams.get("date") || fechaUY(Date.now());
  const items = (await leerMW(env, fecha)).portadas || [];
  const cards = items.map(p => `<figure><img loading="lazy" src="${esc(p.image)}" alt="${esc(p.medio)}"><figcaption><b>${esc(p.orden)} · ${esc(p.medio)}</b><span>${esc((p.publicado || "").slice(0, 16).replace("T", " "))} UTC · @${esc(p.autor || "")}</span></figcaption></figure>`).join("");
  return new Response(`<!DOCTYPE html><html lang="es"><head><meta charset="UTF-8"><meta name="viewport" content="width=device-width,initial-scale=1">
<title>Portadas PY · Meltwater</title><style>
body{margin:0;font-family:Roboto,Arial,sans-serif;background:#f4f4f4;color:#0d1b2a}
header{background:#0d1b2a;color:#fff;padding:20px 24px}h1{margin:0;font-size:22px;text-transform:uppercase;letter-spacing:.05em}
header p{margin:6px 0 0;color:#9fb0c0;font-size:13px}main{max-width:1180px;margin:0 auto;padding:24px}
.grid{display:grid;grid-template-columns:repeat(auto-fill,minmax(200px,1fr));gap:16px}
figure{margin:0;background:#fff;border:1px solid #e2e2e2}figure img{width:100%;aspect-ratio:3/4;object-fit:contain;display:block}
figcaption{display:flex;flex-direction:column;padding:8px 10px;font-size:12px}figcaption span{color:#777}
.vacio{padding:60px;text-align:center;color:#999;background:#fff;border:1px dashed #ccc}
</style></head><body><header><h1>Portadas Paraguay · Meltwater</h1>
<p>Edición ${esc(fecha)} · ${items.length} de ${MEDIOS_PY.length} diarios</p></header>
<main>${items.length ? `<div class="grid">${cards}</div>` : `<div class="vacio">Sin datos de Meltwater para esta edición.</div>`}</main></body></html>`,
    { headers: { "Content-Type": "text/html;charset=UTF-8" } });
}

function fechaUY(t) { return new Date(t).toLocaleDateString("en-CA", { timeZone: "America/Montevideo" }); }
function dedupe(arr, key) { const s = new Set(); return arr.filter(x => { const k = key(x); if (s.has(k)) return false; s.add(k); return true; }); }
function esc(s) { return String(s == null ? "" : s).replace(/&/g, "&amp;").replace(/</g, "&lt;").replace(/>/g, "&gt;").replace(/"/g, "&quot;"); }
function json(o, s) { return new Response(JSON.stringify(o), { status: s || 200, headers: { "Content-Type": "application/json" } }); }
