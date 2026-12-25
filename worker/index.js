/**
 * stock-news-album-api — Cloudflare Worker
 *
 *   GET  /api/health                         상태 확인
 *   GET  /api/load                           종목 목록(보유 29 + BTC + 사용자 추가) + 기사 수
 *   GET  /api/news?ticker=NVDA[&refresh=1]   종목 뉴스 (15분 캐시, 오래되면 실시간 수집)
 *   GET  /api/article?id=NVDA__abc           기사 요약·제목 한글 번역
 *   GET  /api/full_article?id=NVDA__abc      기사 원문 본문 추출 + 한글 번역
 *   POST /api/tickers {ticker,name?,ko?,cat?}  새 종목 추가 + 즉시 뉴스 수집·번역
 *   DELETE /api/tickers?ticker=TSLA          사용자 추가 종목 삭제
 *
 * 저장: Workers KV 바인딩 ALBUM (종목 목록·뉴스·번역 캐시)
 * 정기 수집: Cron Trigger — 20분마다 4개 종목씩 순환(종목당 약 3시간 주기)으로 최신 뉴스 누적
 * 데이터 출처: Google News RSS(영문/한글) — 차단(503)·시간초과 시 Bing News RSS 폴백, Yahoo Finance RSS, Seeking Alpha RSS, Yahoo chart(종목명)
 * 번역: 묶음 번역(8~12건/요청) — Google 웹 번역 translate-pa(배열) → gtx 묶음(줄 수 대조)
 *       → 빠진 항목만 개별 폴백(gtx → translate-pa → MyMemory)
 * 유료 API·키 없음. 모든 시각 표시는 KST.
 */

const CORS = {
  'Access-Control-Allow-Origin': '*',
  'Access-Control-Allow-Methods': 'GET,POST,DELETE,OPTIONS',
  'Access-Control-Allow-Headers': 'Content-Type',
  'Access-Control-Max-Age': '86400',
};

const UA =
  'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/124.0.0.0 Safari/537.36';

const NEWS_TTL = 900; // 15분
const GN_TIMEOUT = 4000; // Google News 자동쿼리 차단(503 "Sorry...")은 5~9초 뒤에 오므로 짧게 끊고 Bing으로 폴백
const BING_TIMEOUT = 6000;
const CRON_MIN_AGE = 1800; // cron은 30분 지난 종목만 다시 수집
const CRON_BATCH = 4; // cron 1회에 처리할 종목 수 (무료 외부 subrequest 한도 50 보수적 설계)
const MAX_ITEMS = 60;
const MAX_CUSTOM = 60;
const TICKER_RE = /^[A-Z0-9.^=\-]{1,12}$/;
// Workers Free: 외부 subrequest 50회/실행 (KV는 별도 한도 1000).
// 번역은 묶음 1회 요청이 여러 건을 처리하므로 예산이 남는다(폴백 시에만 건당 소모).
// 실행 단위 예산으로 외부 subrequest 50/실행 한도를 넘지 않게 막는다.
const WEB_TR_BUDGET = 40; // /api/news · /api/tickers (RSS·Bing 폴백·radar 몫 최대 7 제외)
const CRON_TR_BUDGET = 24; // cron 1회(4종목)가 공유하는 번역 예산 (RSS 최대 12 + Bing 폴백 최대 8 + radar 1 = 21 제외)
const MAX_TR_NEW = 30; // 1회 수집에서 새로 번역할 기사 상한
const TR_CONCURRENCY = 5; // 개별 번역 폴백 동시 5건 안팎 (묶음 번역이 우선)
// 묶음 번역: 제목 8~12건 / 약 2,400자 단위를 1~3회 요청에 통째로 번역
const TR_BATCH_MAX_ITEMS = 12;
const TR_BATCH_MAX_CHARS = 2400;
const TR_TIMEOUT = 3500; // 번역 요청 1회 타임아웃 (느린 1건이 전체를 붙잡지 않게)
const TR_PA_URL = 'https://translate-pa.googleapis.com/v1/translateHtml';
// Google 웹 번역 위젯(te_lib)이 쓰는 공개 클라이언트 키(비밀 키 아님).
// 레거시 translate_a/single?client=gtx 가 이그레스 IP 429 차단일 때 같은 Google 번역 백엔드를 배열 입력으로 부른다.
const TR_PA_KEY = 'AIzaSyATBXajvzQLTDHEQbcpq0Ihe0vWDHmO520';
const GTX_WALL_COOLDOWN_MS = 10 * 60 * 1000; // gtx 429/403 벽 감지 시 이 isolate에서 건너뛸 시간
let gtxBlockedUntil = 0;

const BASE_HOLDINGS = [
  {
    "ticker": "MSTR",
    "yf": "MSTR",
    "name": "Strategy",
    "ko": "스트래티지",
    "cat": "코인·크립토",
    "ko_q": "스트래티지 OR MSTR"
  },
  {
    "ticker": "BTC",
    "yf": "BTC-USD",
    "name": "Bitcoin",
    "ko": "비트코인",
    "cat": "코인·크립토",
    "ko_q": "비트코인 시세 OR ETF"
  },
  {
    "ticker": "XRPN",
    "yf": "XRPN",
    "name": "Evernorth Holdings",
    "ko": "에버노스 (아마다)",
    "cat": "코인·크립토",
    "ko_q": "에버노스 XRPN OR XRPL"
  },
  {
    "ticker": "BMNR",
    "yf": "BMNR",
    "name": "BitMine Immersion",
    "ko": "비트마인",
    "cat": "코인·크립토",
    "ko_q": "비트마인 BMNR"
  },
  {
    "ticker": "NVDA",
    "yf": "NVDA",
    "name": "NVIDIA",
    "ko": "엔비디아",
    "cat": "AI·반도체",
    "ko_q": "엔비디아 주가 OR NVDA"
  },
  {
    "ticker": "AVGO",
    "yf": "AVGO",
    "name": "Broadcom",
    "ko": "브로드컴",
    "cat": "AI·반도체",
    "ko_q": "브로드컴 주가 OR AVGO"
  },
  {
    "ticker": "INTC",
    "yf": "INTC",
    "name": "Intel",
    "ko": "인텔",
    "cat": "AI·반도체",
    "ko_q": "인텔 주가 OR INTC"
  },
  {
    "ticker": "SMH",
    "yf": "SMH",
    "name": "VanEck Semiconductor ETF",
    "ko": "반도체 ETF (SMH)",
    "cat": "AI·반도체",
    "ko_q": "반도체 ETF SMH"
  },
  {
    "ticker": "SOXX",
    "yf": "SOXX",
    "name": "iShares Semiconductor ETF",
    "ko": "반도체 ETF (SOXX)",
    "cat": "AI·반도체",
    "ko_q": "반도체 ETF SOXX"
  },
  {
    "ticker": "AAPL",
    "yf": "AAPL",
    "name": "Apple",
    "ko": "애플",
    "cat": "빅테크",
    "ko_q": "애플 주가 OR 아이폰 AAPL"
  },
  {
    "ticker": "MSFT",
    "yf": "MSFT",
    "name": "Microsoft",
    "ko": "마이크로소프트",
    "cat": "빅테크",
    "ko_q": "마이크로소프트 주가 OR MSFT"
  },
  {
    "ticker": "GOOGL",
    "yf": "GOOGL",
    "name": "Alphabet",
    "ko": "알파벳 (구글)",
    "cat": "빅테크",
    "ko_q": "구글 알파벳 주가 OR GOOGL"
  },
  {
    "ticker": "AMZN",
    "yf": "AMZN",
    "name": "Amazon",
    "ko": "아마존",
    "cat": "빅테크",
    "ko_q": "아마존 주가 OR AWS AMZN"
  },
  {
    "ticker": "META",
    "yf": "META",
    "name": "Meta Platforms",
    "ko": "메타",
    "cat": "빅테크",
    "ko_q": "메타 주가 OR META"
  },
  {
    "ticker": "NFLX",
    "yf": "NFLX",
    "name": "Netflix",
    "ko": "넷플릭스",
    "cat": "빅테크",
    "ko_q": "넷플릭스 주가 OR NFLX"
  },
  {
    "ticker": "PLTR",
    "yf": "PLTR",
    "name": "Palantir",
    "ko": "팔란티어",
    "cat": "AI·소프트웨어",
    "ko_q": "팔란티어 주가 OR PLTR"
  },
  {
    "ticker": "DIS",
    "yf": "DIS",
    "name": "Walt Disney",
    "ko": "디즈니",
    "cat": "미디어·소비",
    "ko_q": "디즈니 주가 OR DIS"
  },
  {
    "ticker": "DJT",
    "yf": "DJT",
    "name": "Trump Media & Technology",
    "ko": "트럼프 미디어",
    "cat": "미디어·소비",
    "ko_q": "트럼프 미디어 DJT"
  },
  {
    "ticker": "KO",
    "yf": "KO",
    "name": "Coca-Cola",
    "ko": "코카콜라",
    "cat": "미디어·소비",
    "ko_q": "코카콜라 주가 OR KO"
  },
  {
    "ticker": "DKNG",
    "yf": "DKNG",
    "name": "DraftKings",
    "ko": "드래프트킹즈",
    "cat": "미디어·소비",
    "ko_q": "드래프트킹즈 DKNG"
  },
  {
    "ticker": "V",
    "yf": "V",
    "name": "Visa",
    "ko": "비자",
    "cat": "금융·배당",
    "ko_q": "비자 주가 Visa"
  },
  {
    "ticker": "MA",
    "yf": "MA",
    "name": "Mastercard",
    "ko": "마스터카드",
    "cat": "금융·배당",
    "ko_q": "마스터카드 주가"
  },
  {
    "ticker": "MRK",
    "yf": "MRK",
    "name": "Merck & Co.",
    "ko": "머크",
    "cat": "헬스케어",
    "ko_q": "머크 주가 MRK"
  },
  {
    "ticker": "GFUZ",
    "yf": "GFUZ",
    "name": "General Fusion",
    "ko": "제너럴 퓨전",
    "cat": "에너지·원자력",
    "ko_q": "제너럴 퓨전 GFUZ"
  },
  {
    "ticker": "CEG",
    "yf": "CEG",
    "name": "Constellation Energy",
    "ko": "컨스텔레이션 에너지",
    "cat": "에너지·원자력",
    "ko_q": "컨스텔레이션 에너지 CEG"
  },
  {
    "ticker": "BWXT",
    "yf": "BWXT",
    "name": "BWX Technologies",
    "ko": "BWX 테크놀로지스",
    "cat": "에너지·원자력",
    "ko_q": "BWX 테크놀로지스 BWXT"
  },
  {
    "ticker": "AMSC",
    "yf": "AMSC",
    "name": "American Superconductor",
    "ko": "아메리칸 슈퍼컨덕터",
    "cat": "에너지·원자력",
    "ko_q": "아메리칸 슈퍼컨덕터 AMSC"
  },
  {
    "ticker": "OXY",
    "yf": "OXY",
    "name": "Occidental Petroleum",
    "ko": "옥시덴탈 페트롤리움 (석유·가스)",
    "cat": "에너지·원자력",
    "ko_q": "옥시덴탈 페트롤리움 OXY 주가"
  },
  {
    "ticker": "MP",
    "yf": "MP",
    "name": "MP Materials",
    "ko": "MP 머티리얼즈",
    "cat": "로봇·소재",
    "ko_q": "MP 머티리얼즈 희토류"
  },
  {
    "ticker": "ROBO",
    "yf": "ROBO",
    "name": "ROBO Global Robotics ETF",
    "ko": "로봇 ETF (ROBO)",
    "cat": "로봇·소재",
    "ko_q": "로봇 ETF ROBO"
  }
];

const CAT_ORDER = {
  '코인·크립토': 0,
  'AI·반도체': 1,
  '빅테크': 2,
  'AI·소프트웨어': 3,
  '미디어·소비': 4,
  '금융·배당': 5,
  '헬스케어': 6,
  '에너지·원자력': 7,
  '로봇·소재': 8,
  '신규·기타': 9,
};
const CATS = Object.keys(CAT_ORDER);

// 보유 종목 자동 동기화: stock-radar 공개 JSON의 tickers(보유 목록)를 읽는다.
// 실패·빈 응답·형식 이상 시에만 내장 BASE_HOLDINGS(보유 29 + BTC)로 폴백한다.
const RADAR_URL = 'https://tommyoon007.github.io/stock-radar/data/radar.json';
const RADAR_TTL = 3 * 3600; // radar.json 캐시 3시간 (1~6시간 범위)
const BASE_MAP = new Map(BASE_HOLDINGS.map((h) => [h.ticker, h]));
const BTC_META = BASE_HOLDINGS.find((h) => h.ticker === 'BTC');

function json(data, status = 200) {
  return new Response(JSON.stringify(data), {
    status,
    headers: {
      ...CORS,
      'Content-Type': 'application/json; charset=utf-8',
      'Cache-Control': 'no-store',
    },
  });
}

function nowSec() {
  return Math.floor(Date.now() / 1000);
}

async function fetchTimeout(url, init = {}, ms = 5000) {
  const ctl = new AbortController();
  const timer = setTimeout(() => ctl.abort(), ms);
  try {
    return await fetch(url, { ...init, signal: ctl.signal });
  } finally {
    clearTimeout(timer);
  }
}

function htmlUnescape(s) {
  return String(s || '')
    .replace(/&nbsp;/g, ' ')
    .replace(/&amp;/g, '&')
    .replace(/&lt;/g, '<')
    .replace(/&gt;/g, '>')
    .replace(/&quot;/g, '"')
    .replace(/&#39;|&apos;/g, "'")
    .replace(/&#x([0-9a-f]+);/gi, (_, h) => String.fromCharCode(parseInt(h, 16)))
    .replace(/&#(\d+);/g, (_, d) => String.fromCharCode(parseInt(d, 10)));
}

/** epoch초 → KST 날짜/시각 문자열 */
function kstParts(ts) {
  const d = new Date((ts + 9 * 3600) * 1000);
  const p = (n) => String(n).padStart(2, '0');
  return [
    `${d.getUTCFullYear()}-${p(d.getUTCMonth() + 1)}-${p(d.getUTCDate())}`,
    `${p(d.getUTCHours())}:${p(d.getUTCMinutes())}`,
  ];
}

/* ---------------- RSS ---------------- */

function tagText(block, tag) {
  const m = block.match(new RegExp('<' + tag + '[^>]*>([\\s\\S]*?)<\\/' + tag + '>'));
  if (!m) return '';
  let t = m[1].trim();
  if (t.startsWith('<![CDATA[')) t = t.slice(9);
  if (t.endsWith(']]>')) t = t.slice(0, -3);
  return htmlUnescape(
    t
      .replace(/<[^>]+>/g, ' ')
      .replace(/\s+/g, ' ')
      .trim()
  );
}

function parsePub(pub) {
  const ms = Date.parse(String(pub || '').trim());
  if (!Number.isFinite(ms)) return null;
  return Math.floor(ms / 1000);
}

function parseRss(xml, opts) {
  const out = [];
  const blocks = String(xml).match(/<item[\s>][\s\S]*?<\/item>/g) || [];
  for (const b of blocks) {
    if (out.length >= (opts.limit || 15)) break;
    const title = tagText(b, 'title');
    const link = tagText(b, 'link');
    const pub = tagText(b, 'pubDate');
    if (!title || !link || !pub) continue;
    let source = tagText(b, 'source') || tagText(b, 'News:Source') || opts.source || '';
    let t = title;
    if (source && t.endsWith(' - ' + source)) t = t.slice(0, -(source.length + 3)).trim();
    if (opts.skipSource && source && source.includes(opts.skipSource)) continue;
    const ts = parsePub(pub);
    if (ts === null) continue;
    const [d, tm] = kstParts(ts);
    let summary = '';
    if (opts.withSummary) {
      summary = tagText(b, 'description');
      if (summary === t) summary = '';
    }
    out.push({
      title: t,
      summary,
      link,
      source: source || opts.source || 'News',
      published_ts: ts,
      date_kst: d,
      time_kst: tm,
    });
  }
  return out;
}

async function fetchYahoo(meta, limit = 12) {
  const sym = meta.yf || meta.ticker;
  const url = `https://feeds.finance.yahoo.com/rss/2.0/headline?s=${encodeURIComponent(sym)}&region=US&lang=en-US`;
  const r = await fetchTimeout(url, { headers: { 'User-Agent': UA } }, 6000);
  if (!r.ok) throw new Error('yahoo HTTP ' + r.status);
  return parseRss(await r.text(), { limit, source: 'Yahoo Finance', withSummary: true });
}

async function fetchSeekingAlpha(meta, limit = 8) {
  const sym = meta.yf === 'BTC-USD' ? 'BTC' : meta.ticker;
  const url = `https://seekingalpha.com/api/sa/combined/${encodeURIComponent(sym)}.xml`;
  const r = await fetchTimeout(url, { headers: { 'User-Agent': UA } }, 6000);
  if (!r.ok) throw new Error('sa HTTP ' + r.status);
  return parseRss(await r.text(), { limit, source: 'Seeking Alpha' });
}

/** Google News RSS 요청. 503 "Sorry..."(자동쿼리 차단) HTML이나 시간초과면 예외를 던진다. */
async function fetchGoogleXml(url, label) {
  const r = await fetchTimeout(
    url,
    { headers: { 'User-Agent': UA, 'Accept': 'application/rss+xml, application/xml;q=0.9, */*;q=0.8' } },
    GN_TIMEOUT
  );
  if (!r.ok) throw new Error(label + ' HTTP ' + r.status);
  const xml = await r.text();
  if (!/<rss[\s>]/i.test(xml.slice(0, 400))) throw new Error(label + ' non-RSS response');
  return xml;
}

/** Bing News RSS 링크(apiclick.aspx?...&url=)에서 원문 기사 URL을 꺼낸다. */
function unbingLink(link) {
  try {
    const u = new URL(link);
    if (/(^|\.)bing\.com$/i.test(u.hostname)) {
      const raw = u.searchParams.get('url');
      if (raw && /^https?:\/\//i.test(raw)) return raw;
    }
  } catch (_) {}
  return link;
}

/** Bing News RSS (무료·키 없음) — Google News가 차단(503)·시간초과일 때 폴백 */
async function fetchBingNews(query, limit, market) {
  const ko = market === 'ko';
  const url =
    `https://www.bing.com/news/search?q=${encodeURIComponent(query)}&format=rss&count=${limit}` +
    (ko ? '&mkt=ko-KR' : '');
  const r = await fetchTimeout(
    url,
    {
      headers: {
        'User-Agent': UA,
        'Accept': 'application/rss+xml, application/xml;q=0.9, */*;q=0.8',
        'Accept-Language': ko ? 'ko-KR,ko;q=0.9' : 'en-US,en;q=0.9',
      },
    },
    BING_TIMEOUT
  );
  if (!r.ok) throw new Error('HTTP ' + r.status);
  const xml = await r.text();
  if (!/<rss[\s>]/i.test(xml.slice(0, 400))) throw new Error('non-RSS response');
  const items = parseRss(xml, {
    limit,
    source: 'Bing News',
    withSummary: !ko,
    skipSource: ko ? '' : 'Yahoo Finance',
  });
  return items.map((it) => ({ ...it, link: unbingLink(it.link) }));
}

async function fetchGoogleUS(meta, limit = 10) {
  const q = meta.ticker === 'BTC' ? 'Bitcoin price OR ETF when:5d' : `"${meta.name}" OR ${meta.ticker} stock when:7d`;
  const url = `https://news.google.com/rss/search?q=${encodeURIComponent(q)}&hl=en-US&gl=US&ceid=US:en`;
  try {
    const xml = await fetchGoogleXml(url, 'gn');
    return parseRss(xml, { limit, skipSource: 'Yahoo Finance' });
  } catch (e) {
    // Google News는 Cloudflare 이그레스 IP에서 503 "Sorry..."(자동쿼리 차단)·시간초과가 잦다
    // (헤더·간격과 무관한 IP 평판 차단) → 무료 Bing News RSS로 폴백한다.
    const gMsg = String((e && e.message) || e);
    const bq = meta.ticker === 'BTC' ? 'Bitcoin price ETF' : `${meta.name} ${meta.ticker} stock`;
    try {
      const items = await fetchBingNews(bq, limit, 'en');
      if (!items.length) throw new Error('empty feed');
      return items;
    } catch (be) {
      throw new Error(`${gMsg} / bing ${String((be && be.message) || be)}`);
    }
  }
}

async function fetchGoogleKO(meta, limit = 8) {
  const q = meta.ko_q || `${meta.ko} OR ${meta.ticker} 주가`;
  const url = `https://news.google.com/rss/search?q=${encodeURIComponent(q)}&hl=ko&gl=KR&ceid=KR:ko`;
  try {
    const xml = await fetchGoogleXml(url, 'gn-ko');
    return parseRss(xml, { limit });
  } catch (e) {
    const gMsg = String((e && e.message) || e);
    const bq = q.replace(/\s+OR\s+/gi, ' ').trim();
    try {
      const items = await fetchBingNews(bq, limit, 'ko');
      if (!items.length) throw new Error('empty feed');
      return items;
    } catch (be) {
      throw new Error(`${gMsg} / bing ${String((be && be.message) || be)}`);
    }
  }
}

/* ---------------- 번역 (무료) ---------------- */

function cleanForTr(text) {
  const clean = String(text || '')
    .replace(/\s+/g, ' ')
    .trim();
  if (!clean) return '';
  return clean.length > 450 ? clean.slice(0, 447) + '...' : clean;
}

function cleanTrOut(s) {
  return htmlUnescape(String(s || ''))
    .replace(/[\u200b-\u200d\ufeff]/g, '')
    .trim();
}

function budgetTake(budget) {
  if (!budget) return true;
  if (budget.left <= 0) return false;
  budget.left -= 1;
  return true;
}

function markGtxWall() {
  gtxBlockedUntil = Date.now() + GTX_WALL_COOLDOWN_MS;
}

async function translateViaGtx(text) {
  if (Date.now() < gtxBlockedUntil) return '';
  const url =
    'https://translate.googleapis.com/translate_a/single?client=gtx&sl=en&tl=ko&dt=t&q=' +
    encodeURIComponent(text);
  const r = await fetchTimeout(url, { headers: { 'User-Agent': UA } }, TR_TIMEOUT);
  if (r.status === 429 || r.status === 403) {
    markGtxWall();
    return '';
  }
  if (!r.ok) return '';
  const ct = r.headers.get('content-type') || '';
  if (!ct.includes('json')) {
    markGtxWall();
    return '';
  }
  const j = await r.json();
  if (!Array.isArray(j) || !Array.isArray(j[0])) return '';
  return cleanTrOut(j[0].map((seg) => (seg && seg[0]) || '').join(''));
}

/**
 * gtx 묶음 번역: 제목들을 '\n'으로 이어 1회 요청으로 보내고,
 * 응답의 줄 수가 입력 개수와 정확히 같을 때만 채택한다(다르면 null → 개별 폴백).
 */
async function translateViaGtxBatch(texts) {
  if (Date.now() < gtxBlockedUntil) return null;
  const joined = texts.join('\n');
  const url =
    'https://translate.googleapis.com/translate_a/single?client=gtx&sl=en&tl=ko&dt=t&q=' +
    encodeURIComponent(joined);
  const r = await fetchTimeout(url, { headers: { 'User-Agent': UA } }, TR_TIMEOUT);
  if (r.status === 429 || r.status === 403) {
    markGtxWall();
    return null;
  }
  if (!r.ok) return null;
  const ct = r.headers.get('content-type') || '';
  if (!ct.includes('json')) {
    markGtxWall();
    return null;
  }
  const j = await r.json();
  if (!Array.isArray(j) || !Array.isArray(j[0])) return null;
  const text = cleanTrOut(j[0].map((seg) => (seg && seg[0]) || '').join(''));
  const lines = text.split('\n').map((s) => s.trim());
  if (lines.length !== texts.length) return null;
  return lines;
}

/**
 * Google 웹 번역 위젯(te_lib) 백엔드. 텍스트 배열을 그대로 보내 배열로 받아
 * 순서·개수 짝맞춤이 구조적으로 보장된다(줄바꿈 구분자 파싱 불필요).
 */
async function translateViaTranslatePa(texts) {
  const payload = texts.map((t) =>
    t.replace(/&/g, '&amp;').replace(/</g, '&lt;').replace(/>/g, '&gt;')
  );
  const r = await fetchTimeout(
    TR_PA_URL,
    {
      method: 'POST',
      headers: {
        'Content-Type': 'application/json+protobuf',
        'X-Goog-API-Key': TR_PA_KEY,
        'User-Agent': UA,
      },
      body: JSON.stringify([[payload, 'en', 'ko'], 'te_lib']),
    },
    TR_TIMEOUT
  );
  if (!r.ok) return null;
  let j = null;
  try {
    j = await r.json();
  } catch (_) {
    return null;
  }
  const arr = Array.isArray(j) && Array.isArray(j[0]) ? j[0] : null;
  if (!arr || arr.length !== texts.length) return null;
  return arr.map(cleanTrOut);
}

async function translateViaMyMemory(text) {
  const url =
    'https://api.mymemory.translated.net/get?q=' + encodeURIComponent(text) + '&langpair=en|ko';
  const r = await fetchTimeout(url, { headers: { 'User-Agent': UA } }, TR_TIMEOUT);
  if (!r.ok) return '';
  const j = await r.json();
  if (!j || j.quotaFinished) return '';
  const t = (j.responseData && j.responseData.translatedText) || '';
  if (/MYMEMORY WARNING/i.test(t)) return '';
  return cleanTrOut(t);
}

/** 묶음 번역용: 정리된 텍스트를 8~12건 · 최대 약 2,400자 단위의 청크로 나눈다 */
function packTrChunks(items) {
  const chunks = [];
  let cur = [];
  let curLen = 0;
  for (const it of items) {
    const add = it.text.length + (cur.length ? 1 : 0);
    if (cur.length && (cur.length >= TR_BATCH_MAX_ITEMS || curLen + add > TR_BATCH_MAX_CHARS)) {
      chunks.push(cur);
      cur = [];
      curLen = 0;
    }
    curLen += (cur.length ? 1 : 0) + it.text.length;
    cur.push(it);
  }
  if (cur.length) chunks.push(cur);
  return chunks;
}

/**
 * 여러 텍스트를 묶음(배치)으로 한 번에 번역한다.
 * - 청크마다 translate-pa(배열 입력·순서 보장) → gtx 묶음(줄 수 대조) 순으로 1회씩 시도
 * - 응답이 비었거나 영문 원문 그대로인 항목은 ''로 남겨 호출부가 개별 폴백하게 한다
 * - 외부 요청 1회당 budget({left}) 1을 소모(1회 요청으로 여러 건을 번역하므로 예산이 남는다)
 */
async function translateBatch(texts, budget = null) {
  const out = new Array(texts.length).fill('');
  const items = [];
  texts.forEach((t, i) => {
    const c = cleanForTr(t);
    if (c) items.push({ idx: i, text: c });
  });
  if (!items.length) return out;
  for (const chunk of packTrChunks(items)) {
    const lines = chunk.map((x) => x.text);
    let tr = null;
    if (budgetTake(budget)) {
      try {
        tr = await translateViaTranslatePa(lines);
      } catch (_) {
        tr = null;
      }
    }
    if (!tr && budgetTake(budget)) {
      try {
        tr = await translateViaGtxBatch(lines);
      } catch (_) {
        tr = null;
      }
    }
    if (!tr) continue;
    chunk.forEach((x, k) => {
      const v = tr[k] || '';
      if (!v) return;
      if (v === lines[k] && /[A-Za-z]{4,}/.test(lines[k])) return;
      out[x.idx] = v;
    });
  }
  return out;
}

async function translateText(text, budget = null) {
  const s = cleanForTr(text);
  if (!s) return '';
  try {
    if (budgetTake(budget)) {
      const g = await translateViaGtx(s);
      if (g) return g;
    }
  } catch (_) {}
  try {
    if (budgetTake(budget)) {
      const p = await translateViaTranslatePa([s]);
      if (p && p[0]) return p[0];
    }
  } catch (_) {}
  try {
    if (budgetTake(budget)) {
      const m = await translateViaMyMemory(s);
      if (m) return m;
    }
  } catch (_) {}
  return '';
}

/**
 * 여러 텍스트를 묶음 번역으로 먼저 처리하고, 빠진 항목만 개별 translateText로 보완한다.
 * - 8~12건 / ~2,400자 단위 청크 → 보통 30건이 3회 요청(이전: 건당 30회+)에 끝난다
 * - budget({left})을 넘기면 실행 전체 외부 subrequest 예산 안에서만 시도한다
 */
async function translateMany(texts, max = 8, concurrency = TR_CONCURRENCY, budget = null) {
  const list = texts.slice(0, max);
  if (!list.length) return [];
  const out = await translateBatch(list, budget).catch(() => new Array(list.length).fill(''));
  const miss = [];
  out.forEach((v, i) => {
    if (!v && cleanForTr(list[i])) miss.push(i);
  });
  if (miss.length) {
    let next = 0;
    const run = async () => {
      while (next < miss.length) {
        const i = miss[next++];
        out[i] = await translateText(list[i], budget).catch(() => '');
      }
    };
    const workers = Math.max(1, Math.min(concurrency, miss.length));
    await Promise.all(Array.from({ length: workers }, () => run()));
  }
  return out;
}

/* ---------------- 호재·악재 규칙 판별 (app.py 규칙 이식) ---------------- */

const SENT_TERMS = {"_BULL_TERMS": [["topp?ed (?:wall street )?(?:estimates|expectations|forecasts)|top(?:s|ped)? estimates", 3], ["smash(?:es|ed)? (?:estimates|expectations)|crush(?:es|ed)? (?:estimates|expectations)", 3], ["record high|all-time high|record (?:revenue|profit|quarter|results)", 3], ["(?:raise[sd]?|boost(?:s|ed)?|hike[sd]?|lift(?:s|ed)?) (?:its |the |full-year |annual |2026 |2027 )?(?:guidance|outlook|forecast|dividend|price target|target price)", 3], ["price target[^.]{0,24}(?:raised|hiked|boosted)|(?:raised|hiked) (?:its )?price target", 3], ["initiat(?:e|es|ed) (?:at|with) (?:a )?(?:buy|outperform|overweight)", 2], ["strong (?:demand|growth|results|quarter|sales|revenue|earnings|buying|orders)", 2], ["(?:hits?|reaches|reached|set) (?:a )?(?:record|new high)", 2], ["beat(?:s|ing)?", 3], ["surge(?:s|d)?|surging", 3], ["soar(?:s|ed|ing)?|skyrocket(?:s|ed|ing)?", 3], ["rall(?:y|ies|ied|ying)", 3], ["jump(?:s|ed|ing)?", 2], ["climb(?:s|ed|ing)?", 2], ["upgrade(?:s|d)?", 3], ["outperform(?:s|ed|ing)?", 2], ["approv(?:e|es|ed|al)", 2], ["win(?:s|ning)?|won", 2], ["buyback|share repurchase", 3], ["bullish", 3], ["rebound(?:s|ed|ing)?", 2], ["boost(?:s|ed|ing)?", 2], ["breakthrough", 2], ["exceed(?:s|ed|ing)?", 2], ["doubl(?:e|es|ed) (?:revenue|sales|profit|orders)", 2], ["clear(?:s|ed) (?:of|a hurdle)|acquit(?:s|ted)?", 2], ["contract(?:s)? (?:win|award)|win(?:s)? (?:a )?contract", 2], ["contract", 1], ["partnership|partner(?:s|ed|ing)? with|collaborat(?:e|ion|es)", 1], ["rise|rises|rose|rising", 2], ["gain(?:s|ed|ing)?", 1], ["profitab(?:le|ility)", 1], ["optimis(?:m|tic)", 1], ["upside", 1], ["accelerat(?:e|es|ing|ion)", 1], ["momentum", 1], ["inflow(?:s)?", 1], ["top pick|top picks", 2]], "_BEAR_TERMS": [["(?:cuts?|cutting|lower(?:s|ed)?|slashe?s?|trims?) (?:its |the |full-year |annual )?(?:guidance|forecast|outlook|dividend|price target|target price)", 3], ["price target[^.]{0,24}(?:cut|lowered|slashed|trimmed)|(?:cut|lowers|slashed) (?:its )?price target", 3], ["cuts? (?:jobs|staff|workforce)|job cuts?|layoff(?:s)?|lay off", 2], ["halt(?:s|ed)? (?:trading|production)|suspend(?:s|ed|ing)? (?:trading|production)", 2], ["export (?:ban|curbs?|controls?)|trade war|tariffs?|sanctions?", 2], ["short seller|short-seller|short interest", 1], ["(?:second|secondary|stock) offering(?:s)?|convertible (?:notes|bonds)", 2], ["miss(?:es|ed|ing)?|fell short", 3], ["plunge(?:s|d)?|plunging|plummet(?:s|ed|ing)?", 3], ["tumble(?:s|d)?|tumbling", 3], ["crash(?:es|ed|ing)?", 3], ["slump(?:s|ed|ing)?", 2], ["downgrade(?:s|d)?", 3], ["underperform(?:s|ed|ing)?", 2], ["sell rating|sell-?off|selloff", 2], ["lawsuit(?:s)?|sue[sd]?|suing|class action", 2], ["probe(?:s|d)?|investigation|investigat(?:e|es|ing|ion)", 2], ["subpoena(?:s|ed)?", 2], ["fined|fines|penalt(?:y|ies)", 2], ["recall(?:s|ed|ing)?", 2], ["dilut(?:e|es|ed|ion|ive)", 3], ["bearish", 3], ["bankrupt(?:cy)?", 3], ["delist(?:ing)?", 3], ["warn(?:s|ed|ing|ings)?", 2], ["delay(?:s|ed|ing)?", 1], ["decline(?:s|d)?|declining", 2], ["slide(?:s|d)?|sliding", 2], ["sink(?:s)?|sank", 2], ["fall|falls|falling|fell", 1], ["drop(?:s|ped)?", 1], ["weak(?:ness|er|nesses)?", 2], ["slowdown|slowing|decelerat(?:e|es|ed|ing)", 2], ["headwind(?:s)?", 2], ["pullback|downbeat|disappoint(?:s|ed|ing)?", 2], ["bubble|overvalu(?:ed|ation)", 2], ["outflow(?:s)?|flee(?:s|ing)?|exodus", 2], ["scandal|crisis", 2], ["antitrust", 1], ["concern(?:s|ed)?", 1], ["loss(?:es)?", 2], ["risk(?:s)?", 1], ["restructur(?:e|es|ed|ing)", 1], ["escalat(?:e|es|ing)", 1]], "_KO_BULL_TERMS": [["사상 ?최고|신고가|최고치|신기록|전고점 돌파|고점 돌파", 3], ["어닝 서프라이즈|호실적|실적 호조|실적 개선|최대 실적", 3], ["목표주가 상향|목표가 상향|투자의견 상향|매수 의견|매수의견", 3], ["자사주 매입|자사주 소각|배당 확대|배당 증가|배당 인상", 3], ["급등|폭등|상한가", 3], ["흑자 전환|흑자", 2], ["수주|계약 체결|공급 계약|대규모 계약", 2], ["승인|허가", 2], ["호재|수혜|기대감|낙관", 2], ["무혐의|혐의 벗|승소", 2], ["반등|강세|회복", 2], ["돌파", 2], ["상향", 2], ["상승|오름", 1], ["개선|성장|호조|순매수", 1]], "_KO_BEAR_TERMS": [["어닝 쇼크|실적 부진|실적 악화|부진한 실적|실망스러운 실적", 3], ["목표주가 하향|목표가 하향|투자의견 하향|매도 의견", 3], ["급락|폭락|하한가", 3], ["상장폐지|파산|부도", 3], ["적자 전환|적자", 2], ["소송|집단 소송|피소|제소|법적 분쟁", 2], ["압수수색|금융당국 조사|당국 조사|조사 착수|검찰 조사|규제 조사", 2], ["과징금|벌금|제재", 2], ["리콜|결함", 2], ["유상증자|전환사채|감자", 2], ["감원|구조조정|해고|정리해고", 2], ["악재|악화|위축|둔화|침체|하향 조정", 2], ["관세|수출 규제|수출 금지", 2], ["하향", 2], ["부진|약세", 2], ["하락", 1], ["출시 지연|생산 지연|일정 지연|지연", 1], ["경고|우려|불확실성|리스크", 1], ["이탈|매도 우위|경쟁 심화", 1]]};

function buildSentRe(terms, latin) {
  const names = [];
  const weights = {};
  const parts = terms.map(([pat, w], i) => {
    const n = 't' + i;
    names.push(n);
    weights[n] = w;
    return '(?<' + n + '>' + (latin ? '\\b(?:' + pat + ')\\b' : pat) + ')';
  });
  return { rx: new RegExp(parts.join('|'), 'gi'), names, weights };
}

const BULL_RE = buildSentRe(SENT_TERMS._BULL_TERMS, true);
const BEAR_RE = buildSentRe(SENT_TERMS._BEAR_TERMS, true);
const KO_BULL_RE = buildSentRe(SENT_TERMS._KO_BULL_TERMS, false);
const KO_BEAR_RE = buildSentRe(SENT_TERMS._KO_BEAR_TERMS, false);

const NEG_EN_RE =
  /\b(?:not|no|never|without|den(?:y|ies|ied)|dismiss(?:es|ed)?|reject(?:s|ed)?|avoid(?:s|ed)?|fail(?:s|ed)? to|cleared of)\b/i;
const NEG_KO_RE = /무혐의|해소|철회|취소|면했|불발|무산|부인|반박|지 ?않|아니다|아니라|없음|없다/;
const SOFT_RE = /\bvs\.?\b|\bversus\b|\bwhy\b|\bshould you\b/i;

function isNegated(text, start, end) {
  const before = text.slice(Math.max(0, start - 18), start);
  const after = text.slice(end, end + 14);
  if (NEG_EN_RE.test(before)) return true;
  if (NEG_KO_RE.test(before) || NEG_KO_RE.test(after)) return true;
  return false;
}

function classifySentiment(title, title_ko = '', summary = '', summary_ko = '') {
  const text = [title, title_ko, summary, summary_ko].filter(Boolean).join(' ');
  if (!text.trim()) return 'neutral';
  const low = text.toLowerCase();
  let score = 0;
  for (const [sr, sign] of [
    [BULL_RE, 1],
    [BEAR_RE, -1],
    [KO_BULL_RE, 1],
    [KO_BEAR_RE, -1],
  ]) {
    const rx = sr.rx;
    rx.lastIndex = 0;
    let m;
    while ((m = rx.exec(low)) !== null) {
      if (m[0].length === 0) {
        rx.lastIndex++;
        continue;
      }
      let name = null;
      if (m.groups) {
        for (const n of sr.names) {
          if (m.groups[n] !== undefined) {
            name = n;
            break;
          }
        }
      }
      if (!name) continue;
      let w = sr.weights[name] * sign;
      if (isNegated(low, m.index, m.index + m[0].length)) w = -w;
      score += w;
    }
  }
  const head = [title, title_ko].filter(Boolean).join(' ');
  const ask =
    String(title || '')
      .trim()
      .endsWith('?') ||
    String(title_ko || '')
      .trim()
      .endsWith('?');
  if (ask || SOFT_RE.test(head)) score = Math.trunc(score * 0.5);
  if (score >= 2) return 'bull';
  if (score <= -2) return 'bear';
  return 'neutral';
}

/* ---------------- KV 상태 ---------------- */

function kv(env) {
  return env.ALBUM;
}

async function getCustom(env) {
  return (await kv(env).get('cfg:custom', 'json')) || [];
}

async function readStats(env) {
  return (await kv(env).get('idx:stats', 'json')) || {};
}

async function writeStats(env, stats) {
  await kv(env).put('idx:stats', JSON.stringify(stats));
}

async function getRadarData(env) {
  const now = nowSec();
  let cache = null;
  try {
    cache = await kv(env).get('cache:radar', 'json');
  } catch (_) {}
  if (cache && Array.isArray(cache.tickers) && cache.tickers.length && now - (cache.ts || 0) < RADAR_TTL) {
    return cache;
  }
  try {
    const r = await fetchTimeout(RADAR_URL, {}, 5000);
    if (r.ok) {
      const j = await r.json();
      const src = j && j.tickers;
      if (src && typeof src === 'object' && !Array.isArray(src)) {
        const tickers = [];
        const names = {};
        for (const [t, v] of Object.entries(src)) {
          const tk = String(t || '').toUpperCase().trim();
          if (!tk || tickers.includes(tk)) continue;
          tickers.push(tk);
          names[tk] = (v && (v.name || v.ko)) || tk;
        }
        if (tickers.length) {
          const data = {
            ts: now,
            tickers,
            names,
            count: tickers.length,
            generated_at: j.generated_at || null,
            generated_at_kst: j.generated_at_kst || null,
          };
          await kv(env).put('cache:radar', JSON.stringify(data));
          return data;
        }
      }
    }
  } catch (_) {}
  return null;
}

function catRank(cat) {
  return cat in CAT_ORDER ? CAT_ORDER[cat] : 9;
}

/**
 * 보유 목록 = stock-radar radar.json tickers 자동 동기화(+BTC 항상 포함) + 사용자 추가 종목.
 * radar.json 조회 실패·빈 응답·형식 이상 시 내장 BASE_HOLDINGS(보유 29 + BTC)로 폴백.
 * 반환: { list, source: 'stock-radar'|'fallback', radar_count, radar_generated_at, radar_generated_at_kst }
 */
async function buildHoldings(env) {
  const [custom, radar] = await Promise.all([getCustom(env), getRadarData(env)]);
  const out = [];
  const seen = new Set();
  let source = 'fallback';
  if (radar && Array.isArray(radar.tickers) && radar.tickers.length) {
    source = 'stock-radar';
    for (const t of radar.tickers) {
      if (seen.has(t)) continue;
      const base = BASE_MAP.get(t);
      if (base) {
        out.push({ ...base, custom: false });
      } else {
        const nm = (radar.names && radar.names[t]) || t;
        out.push({
          ticker: t,
          yf: t,
          name: nm,
          ko: nm,
          cat: '신규·기타',
          ko_q: `${nm} OR ${t} 주가`,
          custom: false,
        });
      }
      seen.add(t);
    }
  } else {
    for (const h of BASE_HOLDINGS) {
      out.push({ ...h, custom: false });
      seen.add(h.ticker);
    }
  }
  // BTC는 radar.json에 없으므로 항상 보유 섹션에 포함
  if (!seen.has('BTC') && BTC_META) {
    out.push({ ...BTC_META, custom: false });
    seen.add('BTC');
  }
  for (const c of custom) {
    if (seen.has(c.ticker)) continue;
    out.push({
      ticker: c.ticker,
      yf: c.yf || c.ticker,
      name: c.name || c.ticker,
      ko: c.ko || c.name || c.ticker,
      cat: c.cat || '신규·기타',
      ko_q: c.ko_q || `${c.ko || c.name || c.ticker} OR ${c.ticker} 주가`,
      custom: true,
    });
    seen.add(c.ticker);
  }
  out.sort((a, b) => catRank(a.cat) - catRank(b.cat) || a.ticker.localeCompare(b.ticker));
  return {
    list: out,
    source,
    radar_count: radar && Array.isArray(radar.tickers) ? radar.tickers.length : 0,
    radar_generated_at: (radar && radar.generated_at) || null,
    radar_generated_at_kst: (radar && radar.generated_at_kst) || null,
  };
}

function publicInfo(meta) {
  return {
    ticker: meta.ticker,
    name: meta.name,
    ko: meta.ko,
    cat: meta.cat,
    custom: !!meta.custom,
  };
}

/* ---------------- 수집 ---------------- */

function hashId(str) {
  let h = 2166136261 >>> 0;
  for (let i = 0; i < str.length; i++) {
    h ^= str.charCodeAt(i);
    h = Math.imul(h, 16777619) >>> 0;
  }
  return h.toString(36);
}

function normTitle(t) {
  return String(t || '')
    .toLowerCase()
    .replace(/[^a-z0-9가-힣]/g, '')
    .slice(0, 50);
}

// 기사 동일성 키: 링크 + 제목. Seeking Alpha 뉴스 모음 기사는 여러 건이 같은 링크를
// 주므로 링크만으로 합치면 서로 다른 기사의 title_ko가 섞인다.
function newsItemKey(it) {
  return String(it.link || '') + '|' + normTitle(it.title);
}

/**
 * 종목 하나의 뉴스를 수집·번역·병합해 KV에 저장.
 * opts.stats 를 넘기면 공유 stats 객체를 갱신만 하고(쓰기는 호출자가), 없으면 읽어서 갱신 후 바로 씀.
 */
async function refreshTicker(env, meta, opts = {}) {
  const ticker = meta.ticker;
  const now = nowSec();
  const ownedStats = !opts.stats;
  const stats = opts.stats || (await readStats(env));
  const key = 'news:' + ticker;

  const existingDoc = await kv(env).get(key, 'json');
  const existingRaw = (existingDoc && existingDoc.items) || [];
  // 예전 링크 기준 병합 버그로 id가 겹치거나 같은 링크에 제목이 다른 항목이 있으면
  // 제목까지 포함한 새 id로 다시 발급하고 번역을 비워 다음 묶음 번역에서 채운다.
  const idCount = new Map();
  const linkTitles = new Map();
  for (const it of existingRaw) {
    idCount.set(it.id, (idCount.get(it.id) || 0) + 1);
    if (!linkTitles.has(it.link)) linkTitles.set(it.link, new Set());
    linkTitles.get(it.link).add(normTitle(it.title));
  }
  let healedChanged = false;
  const existing = existingRaw.map((it) => {
    const newId = ticker + '__' + hashId(newsItemKey(it));
    const sharedTitleLink = (linkTitles.get(it.link) || new Set()).size > 1;
    const collided = (idCount.get(it.id) || 0) > 1 || sharedTitleLink;
    if (!collided || it.id === newId) return it;
    healedChanged = true;
    return {
      ...it,
      id: newId,
      title_ko: '',
      summary_ko: '',
    };
  });
  const byKey = new Map(existing.map((it) => [newsItemKey(it), it]));

  let fetch_error = null;
  let usItems = [];
  const results = await Promise.allSettled([
    fetchYahoo(meta, 12).catch((e) => {
      throw new Error('yahoo ' + ((e && e.message) || e));
    }),
    fetchSeekingAlpha(meta, 8).catch((e) => {
      throw new Error('seekingalpha ' + ((e && e.message) || e));
    }),
    fetchGoogleUS(meta, 10).catch((e) => {
      throw new Error('google-us ' + ((e && e.message) || e));
    }),
  ]);
  const srcNames = ['yahoo', 'seekingalpha', 'google-us'];
  results.forEach((r, i) => {
    if (r.status === 'fulfilled') usItems = usItems.concat(r.value);
    else fetch_error = fetch_error || `${srcNames[i]}: ${String((r.reason && r.reason.message) || r.reason)}`;
  });
  usItems.sort((a, b) => b.published_ts - a.published_ts);
  const seenT = new Set();
  const dedup = [];
  for (const it of usItems) {
    const n = normTitle(it.title);
    if (!n || seenT.has(n)) continue;
    seenT.add(n);
    dedup.push(it);
  }

  let koFallback = [];
  if (dedup.length < 3) {
    try {
      koFallback = await fetchGoogleKO(meta, 8);
    } catch (e) {
      fetch_error = fetch_error || String((e && e.message) || e);
    }
  }

  const fresh = [];
  for (const it of dedup) {
    const k = newsItemKey(it);
    const ex = byKey.get(k);
    if (ex) {
      fresh.push({
        ...ex,
        title: it.title || ex.title,
        summary: ex.summary || it.summary || '',
        source: ex.source || it.source,
      });
    } else {
      fresh.push({
        id: ticker + '__' + hashId(k),
        title: it.title,
        title_ko: '',
        summary: it.summary || '',
        summary_ko: '',
        link: it.link,
        source: it.source,
        published_ts: it.published_ts,
        date_kst: it.date_kst,
        time_kst: it.time_kst,
      });
    }
  }
  for (const it of koFallback) {
    const k = newsItemKey(it);
    const ex = byKey.get(k);
    if (ex) continue;
    if (seenT.has(normTitle(it.title))) continue;
    fresh.push({
      id: ticker + '__' + hashId(k),
      title: it.title,
      title_ko: it.title,
      summary: '',
      summary_ko: '',
      link: it.link,
      source: it.source || 'Google News',
      published_ts: it.published_ts,
      date_kst: it.date_kst,
      time_kst: it.time_kst,
    });
  }

  // 링크+제목 키로 중복을 막는다(신규 항목 우선).
  const seenKeys = new Set();
  const merged = [];
  for (const x of fresh.concat(existing)) {
    const k = newsItemKey(x);
    if (seenKeys.has(k)) continue;
    seenKeys.add(k);
    merged.push(x);
  }
  merged.sort((a, b) => b.published_ts - a.published_ts);
  const capped = merged.slice(0, MAX_ITEMS);

  const trBudget = opts.budget || { left: WEB_TR_BUDGET };
  const needTr = capped
    .filter((it) => !it.title_ko && /[A-Za-z]{4,}/.test(it.title) && !/[가-힣]/.test(it.title))
    .slice(0, MAX_TR_NEW);
  let trChanged = false;
  if (needTr.length) {
    const tr = await translateMany(
      needTr.map((it) => it.title),
      MAX_TR_NEW,
      TR_CONCURRENCY,
      trBudget
    );
    tr.forEach((v, i) => {
      if (v) {
        needTr[i].title_ko = v;
        trChanged = true;
      }
    });
  }

  for (const it of capped) {
    it.sentiment = classifySentiment(it.title, it.title_ko || '', it.summary || '', it.summary_ko || '');
  }

  const newCount = capped.filter((it) => !byKey.has(newsItemKey(it))).length;
  const needWrite =
    newCount > 0 ||
    healedChanged ||
    !existingDoc ||
    capped.length !== existing.length ||
    trChanged ||
    !!opts.forceWrite;
  if (needWrite) {
    await kv(env).put(key, JSON.stringify({ items: capped, updated_ts: now, source_updated: now }));
  }

  stats[ticker] = {
    count: capped.length,
    latest_date: capped[0] ? capped[0].date_kst : null,
    updated_ts: now,
    last_attempt_ts: now,
  };
  if (ownedStats) await writeStats(env, stats);

  return { items: capped, error: fetch_error, stats };
}

/* ---------------- 핸들러 ---------------- */

async function handleLoad(env) {
  const [built, stats] = await Promise.all([buildHoldings(env), readStats(env)]);
  const holdings = built.list;
  const items = holdings.map((h) => {
    const s = stats[h.ticker] || {};
    return {
      ...publicInfo(h),
      count: s.count || 0,
      latest_date: s.latest_date || null,
    };
  });
  return json({
    holdings: items,
    total: items.length,
    holdings_source: built.source,
    radar_count: built.radar_count,
    radar_generated_at: built.radar_generated_at,
    radar_generated_at_kst: built.radar_generated_at_kst,
    base_total: items.filter((x) => !x.custom).length,
  });
}

async function handleNews(env, url) {
  const ticker = (url.searchParams.get('ticker') || '').toUpperCase().trim();
  const force = url.searchParams.get('refresh') === '1';
  if (!ticker) return json({ error: 'missing ticker' }, 400);
  const built = await buildHoldings(env);
  const meta = built.list.find((h) => h.ticker === ticker);
  if (!meta) return json({ error: 'unknown ticker' }, 400);

  const stats = await readStats(env);
  const st = stats[ticker] || {};
  const now = nowSec();
  let items;
  let fetch_error = null;
  const stale = !st.updated_ts || now - st.updated_ts >= NEWS_TTL;
  if (force || stale) {
    const r = await refreshTicker(env, meta, { stats });
    items = r.items;
    fetch_error = r.error;
    if (!st.updated_ts || now - st.updated_ts >= 60 || force) await writeStats(env, stats);
  } else {
    const doc = await kv(env).get('news:' + ticker, 'json');
    items = (doc && doc.items) || [];
  }
  const news = items.map((it) => ({
    ...it,
    sentiment:
      it.sentiment || classifySentiment(it.title, it.title_ko || '', it.summary || '', it.summary_ko || ''),
  }));
  return json({ ticker, info: publicInfo(meta), news, fetch_error });
}

async function findItem(env, id) {
  const idx = String(id || '').indexOf('__');
  if (idx <= 0) return { error: 'missing id' };
  const ticker = id.slice(0, idx);
  const doc = await kv(env).get('news:' + ticker, 'json');
  const items = (doc && doc.items) || [];
  const it = items.find((x) => x.id === id);
  if (!it) return { error: 'not found' };
  return { ticker, doc, items, it };
}

async function handleArticle(env, url) {
  const id = url.searchParams.get('id') || '';
  const found = await findItem(env, id);
  if (found.error) return json({ error: found.error }, found.error === 'not found' ? 404 : 400);
  const { ticker, doc, items, it } = found;
  let title_ko = it.title_ko || '';
  let summary_ko = it.summary_ko || '';
  let changed = false;
  const wantTitle = !title_ko && /[A-Za-z]{4,}/.test(it.title);
  const wantSummary = !summary_ko && !!it.summary;
  if (wantTitle || wantSummary) {
    // 제목·요약을 묶음 번역 1회 요청으로 함께 번역 (실패 항목은 개별 폴백)
    const jobs = [];
    if (wantTitle) jobs.push({ key: 'title', text: it.title });
    if (wantSummary) jobs.push({ key: 'summary', text: it.summary });
    const tr = await translateMany(
      jobs.map((j) => j.text),
      jobs.length,
      2,
      null
    ).catch(() => []);
    jobs.forEach((j, i) => {
      const v = tr[i] || '';
      if (!v) return;
      if (j.key === 'title') {
        title_ko = v;
        changed = true;
      } else {
        summary_ko = v;
        changed = true;
      }
    });
  }
  if (changed) {
    it.title_ko = title_ko;
    it.summary_ko = summary_ko;
    it.sentiment = classifySentiment(it.title, title_ko, it.summary || '', summary_ko);
    await kv(env).put('news:' + ticker, JSON.stringify({ items, updated_ts: (doc && doc.updated_ts) || nowSec() }));
  }
  return json({
    id: it.id,
    title: it.title,
    title_ko: title_ko || it.title,
    summary: it.summary || '',
    summary_ko: summary_ko || it.summary || '',
    sentiment: it.sentiment || 'neutral',
    source: it.source,
    date_kst: it.date_kst,
    time_kst: it.time_kst,
    link: it.link,
  });
}

function extractParagraphs(rawHtml) {
  const ps = String(rawHtml || '').match(/<p[^>]*>([\s\S]*?)<\/p>/g) || [];
  const bad = [
    'AdBlock',
    'function(',
    'Privacy',
    'Terms of',
    'Sign in',
    'Copyright',
    'Cookie',
    'GuruFocus has detected',
    'DCF calculator',
    'Our AI stock portfolio',
    'Discover the stocks',
    'Subscribe',
    'All rights reserved',
    'Click here',
    'Read more:',
  ];
  const clean = [];
  const seen = new Set();
  for (const p of ps) {
    let txt = htmlUnescape(p.replace(/<[^>]+>/g, '')).trim();
    txt = txt.replace(/\s+/g, ' ');
    if (txt.length < 55) continue;
    if (bad.some((b) => txt.includes(b))) continue;
    if (seen.has(txt)) continue;
    seen.add(txt);
    clean.push(txt);
    if (clean.length >= 7) break;
  }
  return clean;
}

async function handleFullArticle(env, url) {
  const id = url.searchParams.get('id') || '';
  const found = await findItem(env, id);
  if (found.error) return json({ error: found.error }, found.error === 'not found' ? 404 : 400);
  const { it } = found;
  const cached = await kv(env).get('full:' + id, 'text');
  if (cached) return json({ id, full_ko: cached });

  const link = it.link || '';
  if (link.includes('news.google.com/rss/')) {
    return json({
      id,
      full_ko: '',
      blocked: '구글 뉴스 링크는 보안 리다이렉트로 직접 본문을 가져올 수 없어요. 아래 원문 링크를 눌러 확인해 주세요.',
    });
  }
  let paras;
  try {
    const r = await fetchTimeout(link, { headers: { 'User-Agent': UA } }, 6000);
    if (!r.ok) throw new Error('HTTP ' + r.status);
    paras = extractParagraphs(await r.text());
  } catch (e) {
    return json({ id, full_ko: '', blocked: `원문 사이트 접속이 지연되고 있어요 (${e.message || e}).` });
  }
  if (!paras.length) {
    return json({ id, full_ko: '', blocked: '이 언론사는 본문 추출이 막혀 있어요. 원문 링크로 확인해 주세요.' });
  }
  let full_ko;
  if (/[가-힣]{5,}/.test(paras[0])) {
    full_ko = paras.join('\n\n');
  } else {
    const tr = await translateMany(paras.slice(0, 6), 6, 6);
    full_ko = paras
      .slice(0, 6)
      .map((p, i) => tr[i] || p)
      .join('\n\n');
  }
  await kv(env).put('full:' + id, full_ko);
  return json({ id, full_ko });
}

async function lookupYahoo(ticker) {
  try {
    const url = `https://query1.finance.yahoo.com/v8/finance/chart/${encodeURIComponent(ticker)}?range=1d&interval=1d`;
    const r = await fetchTimeout(url, { headers: { 'User-Agent': UA } }, 5000);
    if (!r.ok) return null;
    const j = await r.json();
    const m = j && j.chart && j.chart.result && j.chart.result[0] && j.chart.result[0].meta;
    if (!m) return null;
    return {
      name: m.longName || m.shortName || m.symbol || ticker,
      shortName: m.shortName || '',
      exchange: m.exchangeName || '',
      type: m.instrumentType || '',
    };
  } catch (_) {
    return null;
  }
}

async function handleAddTicker(req, env) {
  let body = {};
  try {
    body = await req.json();
  } catch (_) {
    return json({ error: 'JSON 본문이 필요해요' }, 400);
  }
  const ticker = String(body.ticker || '')
    .trim()
    .toUpperCase();
  if (!TICKER_RE.test(ticker)) {
    return json({ error: '티커 형식을 확인해 주세요 (예: TSLA, 005930.KS, BRK-B)' }, 400);
  }
  const built = await buildHoldings(env);
  if (built.list.some((h) => h.ticker === ticker)) {
    return json({ error: `${ticker}는 이미 목록에 있는 종목이에요` }, 409);
  }
  const custom = await getCustom(env);
  if (custom.length >= MAX_CUSTOM) {
    return json({ error: `추가 종목은 최대 ${MAX_CUSTOM}개까지 저장할 수 있어요` }, 400);
  }
  const y = await lookupYahoo(ticker);
  const name = String(body.name || (y && y.name) || ticker).trim();
  const ko = String(body.ko || body.name || (y && (y.shortName || y.name)) || ticker).trim();
  const cat = CATS.includes(body.cat) ? body.cat : '신규·기타';
  const entry = {
    ticker,
    yf: ticker,
    name,
    ko,
    cat,
    ko_q: `${ko} OR ${ticker} 주가`,
    added_ts: nowSec(),
  };
  custom.push(entry);
  await kv(env).put('cfg:custom', JSON.stringify(custom));

  const meta = { ...entry, custom: true };
  const stats = await readStats(env);
  const r = await refreshTicker(env, meta, { stats });
  await writeStats(env, stats);
  const news = r.items.map((it) => ({
    ...it,
    sentiment:
      it.sentiment || classifySentiment(it.title, it.title_ko || '', it.summary || '', it.summary_ko || ''),
  }));
  return json({
    ok: true,
    ticker,
    info: publicInfo(meta),
    count: news.length,
    news,
    fetch_error: r.error,
    found_on_yahoo: !!y,
  });
}

async function handleDeleteTicker(req, env, url) {
  let ticker = (url.searchParams.get('ticker') || '').toUpperCase().trim();
  if (!ticker) {
    try {
      const body = await req.json();
      ticker = String(body.ticker || '')
        .toUpperCase()
        .trim();
    } catch (_) {}
  }
  if (!ticker) return json({ error: 'ticker가 필요해요' }, 400);
  const custom = await getCustom(env);
  if (!custom.some((c) => c.ticker === ticker)) {
    if (BASE_HOLDINGS.some((h) => h.ticker === ticker)) {
      return json({ error: '보유 종목은 삭제할 수 없어요 (직접 추가한 종목만 삭제 가능)' }, 400);
    }
    return json({ error: '목록에 없는 종목이에요' }, 404);
  }
  const doc = await kv(env).get('news:' + ticker, 'json');
  const items = (doc && doc.items) || [];
  for (const it of items) {
    try {
      await kv(env).delete('full:' + it.id);
    } catch (_) {}
  }
  await kv(env).delete('news:' + ticker);
  await kv(env).put(
    'cfg:custom',
    JSON.stringify(custom.filter((c) => c.ticker !== ticker))
  );
  const stats = await readStats(env);
  delete stats[ticker];
  await writeStats(env, stats);
  return json({ ok: true, ticker });
}

/* ---------------- 번역 프록시 (미니앱 app.py가 쓰는 무료 번역 통로) ---------------- */

async function handleTranslate(req, env, url) {
  let texts = [];
  if (req.method === 'POST') {
    try {
      const body = await req.json();
      if (body && Array.isArray(body.texts)) texts = body.texts.slice(0, 5);
    } catch (_) {}
  } else {
    const q = url.searchParams.get('q');
    if (q) texts = [q];
  }
  texts = texts.map((t) => String(t || '').slice(0, 450)).filter((t) => t.trim());
  if (!texts.length) return json({ error: 'texts가 필요해요' }, 400);
  texts = texts.slice(0, 5);
  // 최대 5건을 묶음 번역 1회로 처리하고, 빠진 항목만 최대 2회 재시도 (응답 형태는 기존과 동일)
  const out = await translateMany(texts, texts.length, TR_CONCURRENCY, null);
  for (let k = 0; k < 2; k++) {
    const miss = [];
    out.forEach((v, i) => {
      if (!v) miss.push(i);
    });
    if (!miss.length) break;
    const retry = await translateMany(
      miss.map((i) => texts[i]),
      miss.length,
      2,
      null
    ).catch(() => []);
    miss.forEach((i, j) => {
      if (retry[j]) out[i] = retry[j];
    });
  }
  return json({ translations: out });
}

/* ---------------- Cron ---------------- */

async function runCron(env) {
  const now = nowSec();
  const stats = await readStats(env);
  // radar.json 자동 동기화 결과(cron 실행 시 만료되었으면 여기서 갱신)
  const built = await buildHoldings(env);
  const list = built.list.map((h) => h.ticker);
  if (!list.length) return;

  let cursor = 0;
  try {
    const c = await kv(env).get('cron:cursor', 'json');
    cursor = Number.isInteger(c) ? c : 0;
  } catch (_) {}
  const start = ((cursor % list.length) + list.length) % list.length;

  const tickers = [];
  for (let i = 0; i < CRON_BATCH && i < list.length; i++) {
    const idx = (start + i) % list.length;
    tickers.push(list[idx]);
  }

  const metaMap = new Map(built.list.map((h) => [h.ticker, h]));

  let statsChanged = false;
  const trBudget = { left: CRON_TR_BUDGET };
  for (const t of tickers) {
    const meta = metaMap.get(t);
    if (!meta) continue;
    const st = stats[t] || {};
    if (st.updated_ts && now - st.updated_ts < CRON_MIN_AGE) continue;
    try {
      await refreshTicker(env, meta, { stats, budget: trBudget });
      statsChanged = true;
    } catch (e) {
      // 한 종목 실패가 다음 종목을 막지 않게
      stats[t] = { ...st, last_attempt_ts: now, error: String((e && e.message) || e) };
      statsChanged = true;
    }
  }
  if (statsChanged) await writeStats(env, stats);
  await kv(env).put('cron:cursor', JSON.stringify((start + CRON_BATCH) % list.length));
}

/* ---------------- 라우터 ---------------- */

export default {
  async fetch(req, env) {
    const url = new URL(req.url);
    if (req.method === 'OPTIONS') {
      return new Response(null, { status: 204, headers: CORS });
    }
    try {
      if (url.pathname === '/api/health') {
        let kvOk = false;
        try {
          await kv(env).get('cfg:custom');
          kvOk = true;
        } catch (_) {}
        return json({ ok: true, service: 'stock-news-album-api', ts: nowSec(), kv: kvOk });
      }
      if (url.pathname === '/api/load' && req.method === 'GET') return await handleLoad(env);
      if (url.pathname === '/api/news' && req.method === 'GET') return await handleNews(env, url);
      if (url.pathname === '/api/article' && req.method === 'GET') return await handleArticle(env, url);
      if (url.pathname === '/api/full_article' && req.method === 'GET') return await handleFullArticle(env, url);
      if (url.pathname === '/api/translate' && (req.method === 'GET' || req.method === 'POST')) return await handleTranslate(req, env, url);
      if (url.pathname === '/api/tickers' && req.method === 'POST') return await handleAddTicker(req, env);
      if (url.pathname === '/api/tickers' && req.method === 'DELETE') return await handleDeleteTicker(req, env, url);
      if (url.pathname === '/api/tickers/delete' && req.method === 'POST') return await handleDeleteTicker(req, env, url);
      if (url.pathname === '/' || url.pathname === '') {
        return json({ ok: true, service: 'stock-news-album-api', endpoints: ['/api/health', '/api/load', '/api/news?ticker=', '/api/article?id=', '/api/full_article?id=', 'POST /api/tickers', 'DELETE /api/tickers?ticker='] });
      }
      return json({ error: 'not found' }, 404);
    } catch (e) {
      return json({ error: String((e && e.message) || e) }, 500);
    }
  },

  async scheduled(event, env, ctx) {
    ctx.waitUntil(runCron(env));
  },
};
