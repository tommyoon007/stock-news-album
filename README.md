# 🗂️ 종목 뉴스_앨범 (stock-news-album)

보유 종목 29개 + 비트코인(`BTC`)에 **직접 추가한 종목**까지, 뉴스를 무료 소스에서 모아 한글 제목·요약·번역으로 보여 주는 독립 웹앱입니다.
기존 피클 미니앱 `🗂️ 종목 뉴스_앨범`의 기능을 모두 옮기고, 종목 카드를 콤팩트하게 줄이고 `＋ 종목 추가`(Cloudflare KV 동기화 저장)를 더했습니다.

- 라이브: https://stock-news-album.pages.dev
- API(Worker): https://stock-news-album-api.tommyoon007.workers.dev
- 저장소: https://github.com/tommyoon007/stock-news-album

## 구조

| 경로 | 역할 |
| --- | --- |
| `public/index.html` | Cloudflare Pages 정적 프론트 (검색 바로 시작 · 보유 종목/관심 종목 섹션 분리 · 티커 A→Z 정렬 · 상단 `− 종목 삭제`(삭제 모드) · URL 해시 `#ticker=` 상태 유지 · 당겨서 새로고침) |
| `public/manifest.json`, `public/favicon.ico`, `public/icons/` | PWA 매니페스트(192·512 `any maskable`) · favicon · apple-touch-icon · 안드로이드 둥근 마스킹 안전권(66~70%) 안에 심볼을 그린 아이콘(실측 최대 반경 63.3%) |
| `worker/index.js` | Cloudflare Worker API · Cron 수집 (KV 바인딩 `ALBUM`) |
| `worker/wrangler.toml` | Worker 설정 참고본 (실제 배포는 스크립트 사용) |
| `data/base_holdings.json` | 보유 29종목 + `BTC` 기본 메타(한글명·카테고리·검색어) |
| `scripts/deploy_worker.py` | Worker direct upload + KV 바인딩 + Cron 등록 |
| `scripts/deploy_pages.py` | Pages direct upload (blake3 자산 키, 3-step) |

## API (모두 KST 시각)

- `GET /api/health` 상태
- `GET /api/load` 종목 목록 (보유 = stock-radar `radar.json` tickers 자동 동기화 + `BTC` + 추가 종목), 각 `count`·`latest_date`. 응답의 `holdings_source`(`stock-radar` | `fallback`)·`radar_count`·`radar_generated_at(_kst)`·`base_total` 로 출처를 투명하게 표시
- `GET /api/news?ticker=NVDA[&refresh=1]` 뉴스 60건 (15분 캐시, 오래되면 실시간 수집)
- `GET /api/article?id=NVDA__abc123` 제목·요약 한글 번역
- `GET /api/full_article?id=NVDA__abc123` 원문 본문 추출 + 한글 번역 (최대 6문단)
- `POST /api/tickers` `{ticker,name?,ko?,cat?}` 추가 + 즉시 뉴스 수집·번역
- `DELETE /api/tickers?ticker=TSLA` 직접 추가한 종목만 삭제
- `GET|POST /api/translate?q=...` 무료 번역 프록시 (피클 미니앱 `app.py`가 Cloudflare 이그레스로 번역할 때 사용; 최대 5개·재시도 3회)

## 데이터·수집

- 뉴스 소스: Yahoo Finance RSS, Seeking Alpha RSS, Google News RSS(영문/한글) — 기존 미니앱 `app.py`와 동일한 무료 소스
- Google News는 Cloudflare Workers 이그레스 IP에서 자동쿼리 차단(HTTP 503 "Sorry..." HTML)이 잦아 4초 타임아웃으로 짧게 끊고, 실패·차단 시 무료 Bing News RSS(영문/한국어 `mkt=ko-KR`)로 폴백합니다. Bing 링크는 `url=` 원문 기사 URL로 풀어 저장합니다.
- 번역: 제목 8~12건 / 약 2,400자 단위로 묶어 1~3회 요청에 통째로 번역합니다(`translateMany` → `translateBatch`). 1순위는 Google 웹 번역 위젯 백엔드 `translate-pa/v1/translateHtml`(배열 입력·배열 출력으로 순서 보장), 실패 시 레거시 `gtx` 묶음(`\n` 결합 후 줄 수 대조), 그래도 빠진 항목만 개별 `translateText`(gtx → translate-pa → MyMemory)로 보완합니다. 1회 수집에서 최대 30건(1회 12건·2,400자 청크), Workers Free 외부 subrequest 50건/실행 한도를 넘지 않도록 실행 단위 번역 예산(`WEB_TR_BUDGET`·`CRON_TR_BUDGET`)을 둡니다.
- 이미 `title_ko`가 있는 기사는 다시 번역하지 않고 KV에서 그대로 반환합니다. (15분 캐시가 신선하면 뉴스 수집 자체를 건너뜀)
- 호재·악재·중립 배지: 기존 `app.py` 규칙(영어·한국어 가중치 + 부정어 반전) 이식
- 저장(Cloudflare KV `stock-news-album`):
  - `cfg:custom` 사용자 추가 종목 목록
  - `news:{TICKER}` 종목별 뉴스 60건
  - `idx:stats` 종목별 기사 수·최신일·수집 시각
  - `full:{id}` 본문 번역 캐시, `cache:radar` stock-radar 종목명 캐시(12시간)
- 보유 목록은 `https://tommyoon007.github.io/stock-radar/data/radar.json`의 `tickers`(보유 종목)를 자동 동기화합니다(Worker KV `cache:radar` 에 3시간 캐시, cron 실행 때도 만료되었으면 갱신). `BTC`는 항상 보유 섹션에 포함하고, radar.json 조회 실패·빈 응답·형식 이상 시에만 저장소 `data/base_holdings.json`의 내장 기본 29종목+`BTC`로 폴백합니다. 한글명·카테고리는 내장 메타에서 합칩니다.
- Cron Trigger `*/20 * * * *`: 20분마다 4종목씩 순환 수집 → 종목 약 34개 기준 종목당 약 3시간 주기로 최신 뉴스 누적 (무료 Workers subrequest 한도 50 안에서 동작하도록 배치 4개, 순차 처리)

## 무료 한도

- Cloudflare Workers Free: 100,000 요청/일, CPU 10ms/요청 — 수집은 회당 수 종목·소규모 RSS만 파싱
- Workers KV Free: 읽기 100,000/일, 쓰기 1,000/일 — cron 쓰기는 종목 수집당 stats 1회 위주(하루 수백 회 미만)
- Cloudflare Pages: 정적 파일 무료
- 외부 유료 API·키 없음 (운영 비용 0원)

## 배포

```bash
CLOUDFLARE_API_TOKEN=... python3 scripts/deploy_worker.py
CLOUDFLARE_API_TOKEN=... python3 scripts/deploy_pages.py "deploy: ..."
```

- 계정 ID: `c535b3712d48ece07ab1b67d33b8ffe4`
- KV 네임스페이스 `stock-news-album` ID: `e949cb552fd740339d709f4cee3025d1`
- 토큰은 환경변수/vault 에서만 읽으며 저장소에 넣지 않습니다.

## 피클 미니앱 동기화

`mini-apps/stock-news-album/index.html`·`app.py`도 같은 콤팩트 UI와 `＋ 종목 추가`/삭제 기능을 갖도록 수정했습니다.
미니앱은 자체 백엔드(`app.py`, SQLite)로 같은 API 경로(`api/...`)를 제공하고, 기존 `prompt:` '모아에게 요약 부탁하기' 링크를 유지합니다.
