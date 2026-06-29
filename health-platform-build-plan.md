# Open Health — Build Plan & Guide

*A realistic, phased roadmap for building "Grafana for Human Health."*

---

## 0. Read this before you write any code

The spec you started from is a **vision document**, not a sprint backlog. It lists ~250 features across 18 categories. That is roughly 3–5 years of work for a funded team. If you try to build it all at once, you will spend three months wiring up Kafka and never ship a working heart-rate chart.

This plan does three things instead:

1. **Finds the core.** ~80% of the perceived value of WHOOP/Oura comes from a small loop: *ingest wearable data → normalize it → compute a few well-understood scores (recovery, sleep, strain) → show them on a clean dashboard.* Everything else is an elaboration of that loop.
2. **Sequences it into phases that each ship something usable.** You should have a working personal dashboard by the end of Phase 1, not Phase 5.
3. **Parks the hard/exotic stuff** (streaming infra, GNNs, illness prediction, mobile apps, FHIR) until there's data and users that justify the complexity.

### The three rules that should govern every decision

- **Normalization is the moat, not the AI.** The genuinely hard, valuable, defensible part of this project is turning 11 vendors' incompatible, badly-documented, differently-sampled data into one clean canonical schema. Spend your best engineering hours here. The ML is comparatively easy and comes later.
- **Use boring, documented algorithms before ML.** RMSSD, SDNN, ACWR, sleep efficiency, EWMA baselines — these are published, deterministic, and explainable. They'll get you a credible recovery score on day one. LSTMs and "predict illness before symptoms" need months of *your own* data before they mean anything.
- **This is a wellness/analytics tool, not a medical device.** Say so, in writing, everywhere. See §9.

---

## 1. Architecture — what to actually deploy, and when

The spec lists a heavyweight streaming stack (Kafka → Flink → Spark → ClickHouse → TimescaleDB → InfluxDB → Redis). **Do not deploy this on day one.** Wearable data is low-volume — a person generates maybe a few thousand data points a day. You do not need Flink to process one user's heart rate. You need it at ~10k+ active users. Until then it's pure operational drag.

### Phase 1 stack (build this first — runs on one laptop / one small VM)

```
Wearable / CSV / API
        │
   FastAPI ingest endpoints  ──── OAuth + connector adapters
        │
   Normalizer (canonical schema)
        │
   TimescaleDB  (Postgres + time-series extension — ONE database)
        │
   FastAPI query API  ──── REST + WebSocket
        │
   Next.js dashboard (Recharts)
        │
   Redis (cache + simple pub/sub for "live" updates)
```

That's it. Postgres+TimescaleDB covers both relational data (users, devices, consent) and time-series (metrics). Redis covers caching and the "real-time" feel via pub/sub. You can run the whole thing with one `docker compose up`.

### When to add the heavy stuff (Phase 4–5, only if metrics justify it)

| Component | Add it when… | Replaces / augments |
|---|---|---|
| Kafka | You have many concurrent live device streams and ingest spikes | Direct FastAPI writes |
| ClickHouse | Cross-user analytical queries get slow (research/cohort features) | Timescale for OLAP |
| Flink / Spark Streaming | You need real-time windowed aggregation at scale | Python workers |
| InfluxDB | You have a specific need Timescale can't meet | (probably never — pick one TSDB) |

Picking **both** TimescaleDB and InfluxDB and ClickHouse is a red flag. Choose Timescale for the OLTP/time-series core; add ClickHouse only for the research/OLAP workload later. Drop InfluxDB.

---

## 2. The canonical data model (the heart of the project)

Every vendor reports differently: Fitbit gives you HRV in milliseconds nightly, Apple gives you beat-to-beat in HealthKit, Oura gives you a proprietary "readiness" number, Garmin gives you "Body Battery." Your job is to map all of it onto **one schema you control**.

Base it on **[Open mHealth](https://www.openmhealth.org/) schemas** — they already solved a lot of this. Don't invent your own from scratch.

### Core tables (Timescale)

```
users(id, created_at, ...)
devices(id, user_id, vendor, kind, ...)
consents(id, user_id, scope, granted_at, revoked_at)

-- hypertable, the time-series core:
metrics(
  time          TIMESTAMPTZ,    -- partition key
  user_id       UUID,
  metric_type   TEXT,           -- canonical enum: hr, hrv_rmssd, spo2, sleep_stage...
  value         DOUBLE PRECISION,
  unit          TEXT,           -- canonical unit
  source_vendor TEXT,           -- fitbit, apple_health, oura...
  source_device UUID,
  confidence    REAL,           -- some vendors are estimates
  raw           JSONB           -- keep the original payload, always
)

scores(time, user_id, score_type, value, version, inputs JSONB)
events(time, user_id, kind, payload JSONB)  -- workouts, meals, meds, journal
```

**Two non-negotiables:**
- Always keep `raw`. When (not if) you discover your normalization was wrong, you re-derive from the original payload instead of re-syncing everyone's account.
- Version your scores (`version` column). Your recovery formula *will* change; you need to know which formula produced which historical number.

### Connector adapter interface

Every data source implements the same interface so the rest of the system never knows or cares which vendor it came from:

```python
class Connector(Protocol):
    vendor: str
    def authorize(self, user) -> AuthFlow: ...
    def fetch(self, user, since: datetime) -> list[RawRecord]: ...
    def normalize(self, raw: RawRecord) -> list[Metric]: ...  # → canonical schema
```

Build the **CSV/Apple Health export** connector first (no OAuth, no rate limits, instant testing), then **one real OAuth API** (Fitbit is the most developer-friendly), *then* the rest.

---

## 3. The roadmap

### Phase 0 — Foundations (week 1–2)
- [ ] Repo, monorepo layout (§8), MIT license, README, CI (GitHub Actions: lint + test)
- [ ] `docker compose` with FastAPI + TimescaleDB + Redis + Next.js
- [ ] Auth: email/password + JWT (add OAuth social login later)
- [ ] Define the canonical schema and metric-type enum (§2)
- [ ] One connector: **CSV / Apple Health `export.xml`** → normalized rows in Timescale
- [ ] One chart in Next.js reading from the query API
- **Done = you can upload your own Apple Health export and see your resting HR over time.**

### Phase 1 — The MVP: a personal recovery dashboard (week 3–8)
This is the smallest thing that feels like WHOOP.
- [ ] **Fitbit** OR **Apple Health** as the first *live* source (full OAuth + nightly sync)
- [ ] Ingest: HR, RHR, HRV (RMSSD), sleep stages, steps
- [ ] Compute three scores with documented formulas (§7): **Sleep score, Recovery score, Daily strain**
- [ ] Dashboard: today's scores, 7/30-day trends, HRV graph, sleep graph (Recharts)
- [ ] Dark/light mode, mobile-responsive (it's a PWA, not a native app yet)
- **Done = you open it each morning and it tells you how recovered you are. Ship it. Get 5 real users.**

### Phase 2 — Multi-source + personal baselines (month 3–4)
- [ ] Add 2–3 more connectors (Oura, Garmin, Withings) through the same adapter interface
- [ ] **De-duplication & priority** logic: when Apple Watch AND Oura both report sleep, which wins? (per-metric source priority)
- [ ] **Personal baseline learning**: EWMA + rolling 30/60-day baselines per metric — this is what makes scores *personalized* instead of population-average
- [ ] More scores: readiness, sleep consistency, training load (ACWR)
- [ ] More visualizations: recovery calendar, HRV trend, sleep calendar

### Phase 3 — Real-time + notifications (month 5–6)
- [ ] WebSocket live metrics (live HR during a workout from a connected device)
- [ ] Rules engine for notifications: low HRV, elevated RHR, poor recovery, possible-illness *flag* (anomaly vs. baseline — framed as "your RHR is unusually high," never "you are sick")
- [ ] Daily/weekly summary generation
- [ ] PDF report export (use the data you already have; a "doctor report" is just a well-formatted PDF)

### Phase 4 — Actual ML & the AI assistant (month 7–10)
Now you have months of data, so ML finally has something to chew on.
- [ ] **Anomaly detection** first (Isolation Forest / autoencoder on multivariate daily features) — highest value, lowest risk
- [ ] **Forecasting** (start with EWMA/Prophet-style, only reach for LSTM if it beats the baseline — it often won't)
- [ ] **AI assistant**: LangChain/LlamaIndex over the user's own metrics — natural-language Q&A, explain-this-anomaly, generate-summary. This is a RAG-over-personal-data problem, very tractable.
- [ ] MLflow for experiment tracking, ONNX for serving

### Phase 5 — Scale & breadth (month 10+, demand-driven)
- [ ] Streaming infra (Kafka/Flink) *if and only if* load requires it
- [ ] ClickHouse + research/cohort/population analytics (with strict anonymization)
- [ ] FHIR / HL7 / Open mHealth export
- [ ] Native mobile (React Native or Flutter — one codebase) + Apple Watch / Wear OS
- [ ] Plugin architecture + public SDK + Swagger docs for community connectors

---

## 4. Tech stack — choices & rationale

| Layer | Use | Why / notes |
|---|---|---|
| Backend | **FastAPI (Python)** | Async, great for ingest + ML in one language. Skip the Node.js backend — one backend language. |
| DB (core) | **TimescaleDB** | Postgres you already know + hypertables for time-series. Covers OLTP *and* TSDB. |
| DB (OLAP, later) | ClickHouse | Only for research/cohort queries at Phase 5 |
| Cache / pubsub | **Redis** | Cache + "live" updates without Kafka |
| Frontend | **Next.js + TS + Tailwind + Recharts** | Recharts first (easy); add ECharts/D3 only for the exotic viz (heatmaps, radar) |
| Auth | JWT + OAuth2 (social login Phase 2+) | Don't build social login on day one |
| ML | scikit-learn → XGBoost → PyTorch | In that order. Most wins come from the first two. |
| LLM | LangChain/LlamaIndex + your model of choice | RAG over personal data |
| Infra | Docker Compose → Kubernetes (later) | Compose until you outgrow one box |
| Observability | Prometheus + Grafana + Sentry | Add when you have real traffic |

**Things to deliberately *not* build early:** Kafka, Flink, Spark, InfluxDB, ClickHouse, GNNs, survival models, voice assistant, native mobile, multi-cloud, FHIR. None of them are wrong — they're just premature. Every one you defer is weeks you spend shipping value instead.

---

## 5. Algorithms — buildable order, with formulas

Build them in this order. The first block is deterministic and ships in Phase 1.

**HRV (from RR intervals, in ms):**
- `RMSSD = sqrt(mean((RRᵢ₊₁ − RRᵢ)²))`
- `SDNN = std(RR intervals)`
- `pNN50 = (count of |RRᵢ₊₁ − RRᵢ| > 50ms) / total × 100`

**Baselines (makes everything personal):**
- `EWMA: Sₜ = α·xₜ + (1−α)·Sₜ₋₁` (α ≈ 0.1–0.2 for a ~7–14 day feel)
- Rolling 30/60-day mean & std → express today as a z-score vs. *your own* normal

**Sleep:**
- `Sleep efficiency = time asleep / time in bed`
- Sleep latency, fragmentation (count of awakenings) → composite sleep score

**Training load:**
- `TRIMP = duration × avgHR_fraction × weighting`
- `ACWR = acute load (7-day) / chronic load (28-day)` — the standard overtraining signal; ~0.8–1.3 is the "sweet spot," >1.5 is elevated injury/overtraining risk
- Banister impulse-response model for fitness/fatigue (later)

**Recovery score (a credible first version):** weighted, baseline-relative composite of HRV (z vs. baseline), RHR (z vs. baseline, inverted), and sleep score. Tune weights, version the formula, show users *what drove the number*.

**Then ML (Phase 4):** Isolation Forest / autoencoder for anomaly detection → forecasting → personalized models. Always benchmark a fancy model against the boring baseline; ship the fancy one only if it actually wins.

---

## 6. First week, concretely

1. `git init`, monorepo layout (§8), MIT license, README stating the vision + the wellness-not-medical disclaimer.
2. `docker-compose.yml`: `fastapi`, `timescaledb`, `redis`, `nextjs`.
3. Run the TimescaleDB migration creating `users`, `metrics` (hypertable), `scores`.
4. Write the **Apple Health export parser** (`export.xml` → canonical `Metric` rows). No OAuth, instant feedback loop with your own data.
5. One FastAPI endpoint: `GET /metrics?type=resting_hr&from=...&to=...`.
6. One Next.js page: line chart of your resting HR.
7. Commit. You now have the skeleton of the whole system end-to-end. Every future feature is filling this in.

---

## 7. Repo structure

```
open-health/
├── docker-compose.yml
├── LICENSE                # MIT
├── README.md
├── backend/
│   ├── app/
│   │   ├── main.py        # FastAPI
│   │   ├── api/           # REST + WS routes
│   │   ├── connectors/    # one module per vendor, shared Connector interface
│   │   ├── normalize/     # → canonical schema
│   │   ├── scores/        # HRV, sleep, recovery, strain (versioned)
│   │   ├── ml/            # Phase 4
│   │   └── db/            # models, migrations
│   └── tests/
├── frontend/              # Next.js + TS + Tailwind
│   ├── app/
│   ├── components/charts/
│   └── lib/api/
├── packages/
│   └── schema/            # shared canonical schema (the contract)
└── docs/                  # mkdocs; architecture, connector how-to, API
```

The `packages/schema` directory is the most important folder in the repo — it's the contract every connector and every chart agrees on.

---

## 8. Pitfalls that will actually bite you

- **Scope creep** — the #1 killer. The spec is seductive. Resist. Ship Phase 1, get users, let *them* tell you what's next.
- **OAuth & rate limits** — every vendor's OAuth is subtly broken in its own way, with token refresh quirks and tight rate limits (Fitbit: 150 req/hr/user). Sync in batches, cache aggressively, handle 429s with backoff. Budget more time here than you think.
- **Normalization hell** — units, timezones, sampling rates, and "what does *this* vendor mean by HRV" will eat weeks. Keeping `raw` JSONB is your safety net.
- **De-duplication** — multiple devices reporting the same metric is the norm, not the exception. Decide source priority per metric early.
- **Apple's walled garden** — there is no Apple Health *server* API. Data only leaves the phone via a native app (HealthKit) or a manual export. Plan for "export upload" first; native iOS app is the real solution and it's Phase 5.
- **Privacy law** — health data is among the most regulated categories. See §9.

---

## 9. Legal & medical — do not skip this

- **This is a wellness and analytics tool, not a medical device.** Diagnostic-sounding claims ("predict illness," "detect disease") can pull you into FDA/MDR medical-device regulation. Frame outputs as *informational signals relative to your own baseline*, never diagnoses. "Your resting heart rate is unusually elevated" — never "you have an infection."
- **HIPAA** generally applies to *covered entities* (providers, insurers) and their business associates — not automatically to a personal wellness app. But the moment you integrate with a clinic, it can. Design encryption, audit logs, and access control as if it applies; claim "HIPAA-ready architecture," not "HIPAA compliant," until a real audit says otherwise.
- **GDPR / consent** — health data is a "special category." You need explicit, granular, revocable consent (the `consents` table exists for this) and real data-export/delete. Build it in from Phase 0; retrofitting consent is miserable.
- Put a plain-language disclaimer in the README, the app footer, and every report. Get a lawyer's eyes on it before you have real users.

*(I'm flagging the legal landscape, not giving legal advice — confirm specifics for your jurisdiction with a professional.)*

---

## TL;DR

Build the loop *ingest → normalize → score → dashboard* for **one** data source, end to end, in the next two weeks. Make it tell you your recovery each morning. Then add sources, then baselines, then real-time, then ML — in that order. Treat the canonical schema as the crown jewel, keep raw data forever, version your scores, and write "not a medical device" everywhere. Defer Kafka/ClickHouse/GNNs/mobile until users and load force your hand.

Ship the morning dashboard. Everything else is elaboration.
