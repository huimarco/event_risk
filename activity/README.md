# Unusual activity

This is an additive research feature in event-risk-v2. It collects public executions,
records live Polymarket books, groups wallet/asset/minute episodes, creates point-in-time
features, labels observed additional repricing, trains real-data models, and serves an
authenticated dashboard. It never assigns an inferred insider-status label.

## Running

Install the repository requirements. `DB` defaults to `md:geo_odds_v2`; the worker needs
the existing MotherDuck write token. Run `ACTIVITY_WORKER=1 python launch.py` in a
separate service with a persistent volume mounted at `ACTIVITY_DATA_DIR` (production:
`/data`). The existing web service runs `python launch.py` without that flag.

The worker resumes public trade pagination, preserves coverage/errors, updates outcome
labels as observations arrive, trains every six hours, and publishes analytical changes
to MotherDuck every two minutes. Actual cycle length depends on venue/DB response time.
Only one worker may own a volume. Live selected markets are bounded and historical
recovery proceeds through a separate queue; collection scope is shown in the UI.
After successful analytical publication, the hot spool retains bounded recent trades,
episodes, scores and book snapshots. Full published history stays in MotherDuck and
the original-message archive. Recorded feature evidence is preserved when an older
supporting book leaves the hot cache. Independent research can restore published
history to a separate larger spool; production training uses its current hot population.

`ACTIVITY_CATALOG_LIMIT=20000`, `ACTIVITY_LIVE_MARKETS=20`,
`ACTIVITY_HISTORY_MARKETS_PER_CYCLE=6`, `ACTIVITY_HISTORY_PAGES=10` control the initial
budget. Initial catalog includes graph markets and prioritized company leadership.
A checked-in initial 45-market sampling manifest prioritizes a diverse historical
research set, including the Jensen example; it contains metadata, not labels.
Historical exhaustion means that the particular API partition has no next cursor;
it does not establish that every execution ever made is retained by the source.

Raw original messages are gzip JSONL on the volume and uploaded to an S3-compatible
bucket. Set `ACTIVITY_S3_ENDPOINT`, `ACTIVITY_S3_BUCKET`, `ACTIVITY_S3_REGION`,
`ACTIVITY_S3_ACCESS_KEY`, and `ACTIVITY_S3_SECRET_KEY` through Railway reference
variables. Never put credentials in this repository. Abruptly interrupted archive
segments are preserved and marked partial. If the spool approaches exhaustion,
capture fails visibly rather than silently discarding messages.

## Historical research commands

Run commands with `python -m activity.cli COMMAND --root PATH`:

* `discover --markets 20000`: refresh the scoped market catalog from V2.
* `backfill --markets 30 --pages 20`: bounded, resumable execution recovery.
* `import-parquet --url https://r2v2.pmxt.dev/...parquet`: import actual PMXT v2
  book snapshots for known outcome assets. Source/row/byte limits are explicit.
* `dataset`: calculate episode features and measurable outcome labels.
* `train`: train candidates, preserve the exact training population, record test results.
* `score`: score episodes using the latest locally trusted artifact.
* `export --output PATH`: write current episode rows as JSONL.
* `publish`: mirror committed analytical records to MotherDuck.
* `metrics --markets 100`: calculate and publish the next bounded set of derived risk metrics from full published history.
* `restore`: restore published records into an empty persistent spool.

Use a separate root for independent experiments. Do not run another process against
the production worker's SQLite file. `ACTIVITY_ARCHIVE_URLS` can specify a JSON list
of historical Parquet URLs to attempt on startup. Missing slices are recorded as
unavailable. Live books are never presented as historical books before collection.

## Models and evidence

Features include relative notional, execution-flow imbalance, prior volatility,
preceding book depth where actually available, time context and captured wallet
history. Wallet history is limited to the captured market, not global wallet age.
Absent news context is explicit. No news-before-trade conclusion is generated.

The automatic label is additional directional trade-price movement between windows
around +5 and +60 minutes, persisting around +75 minutes. It requires actually
observed prices in every window, excludes the immediate trigger, and leaves missing
outcomes unlabelled. These targets can contain bid/ask bounce and are not causal
or insider findings. Human reviews have a separate append-only table and never
silently replace this target. The worker imports review labels and trains a separate
review-ranking challenger once its chronological training sample contains at least
100 reviewed episodes, including 20 positive and 20 public-information examples.
Inconclusive reviews remain unlabelled. This model predicts reviewer interest, not
private information. Training snapshots include the exact review manifest.

Isolation Forest learns the earlier captured population. Its score is an empirical
anomaly percentile, not an insider probability. The supervised challenger is a fixed
HistGradientBoostingClassifier predicting the automatic outcome, with chronological
distinct-date train/validation/test periods and an 80-minute embargo. Calibration
is not claimed. Evaluation reports PR-AUC, Brier score, top-k precision, a relative-size
baseline, and a separate unseen-family slice. Event ids are only approximate families;
shared underlying news can correlate different events. Future research should strengthen
these groups and use cluster-level uncertainty before relying on performance claims.

Books are excluded from model inputs until at least 200 training examples contain
observed preceding books. Sparse labels prevent training a supervised challenger;
they never trigger fabricated labels or synthetic production rows. Small positive
samples are highlighted. Models remain research candidates; training rows and
out-of-time rows are distinguished. Training data snapshots are archived by dataset
hash; model artifacts have SHA-256 digests and must come from the trusted worker.

## App and operations

### Derived risk metrics (`activity-risk-v1`)

These independent descriptive measurements do not modify the existing anomaly model,
forecast inputs or repricing labels. The worker computes them from full published
MotherDuck history, rather than its bounded hot trade cache. Results persist in
`activity_metrics`. Market fingerprints include execution/book/episode row counts and
update times. Batches retry safely; local checkpoints advance only after publication.
Each batch shares capacity between changed partitions (oldest refresh first) and
untouched history (largest captured execution populations first), so live updates and
historical backfill both continue to progress.
Source row estimates bound batch memory; a large market is loaded on its own.
An episode updated after its metric was computed appears pending until recalculated.
The spool retains 75k metric rows; the complete published history stays in MotherDuck.

**Probability-shock percentile.** At the episode's minute-end cutoff, calculate the
signed five-minute change in the same outcome token's execution-price proxy. Each
endpoint uses the median price at the latest observed timestamp, no more than 60 seconds
old; the ending observation must be strictly before the cutoff. Rank the absolute move
against prior non-overlapping UTC five-minute windows fully within the preceding 30 days
and ending at or before the current window starts. Both historical endpoints must also
be fresh. Require at least 100 valid windows across 3 UTC dates. Empirical midrank is
`100 * (number smaller + 0.5 * number equal) / number of comparisons`. All-zero history
with a zero current move therefore ranks at 50, not 100. No future observations are
used. The absolute rank is direction-independent; the signed token move is displayed
alongside it. Endpoint times/prices, sample count, UTC-date count and baseline range are
retained as evidence. Missing endpoint prices and insufficient history stay unavailable.
This is a rank within captured history, not a calibrated probability or a causal impact.
Execution-price bounce and changing probability levels/expiry can affect comparability;
this version does not stratify by probability level or time to expiry.

**Liquidity consumption.** Use the latest book strictly before the episode's first
execution, no more than 60 seconds old. Sum BUY and SELL contract quantities separately.
BUY compares with displayed ask quantity through best ask +0.05; SELL compares with bid
quantity through best bid -0.05, inclusive. The ratio uses contract quantity on both
sides, not mismatched traded dollars and book quantities. Mixed episodes retain both
ratios and rank by their maximum. Book source/time/age, best prices, executed quantities
and depth denominators are retained. Empty, malformed or crossed books, missing preceding
books, stale books and incomplete fills have explicit reasons and no numeric ratio.
Ratios can exceed 100%. This describes trade size relative to displayed depth, not
verified aggressor flow or actual depletion; hidden orders/replenishment/cancellations
are unobserved. Historical executions cannot reconstruct missing order books.

The websocket collector samples only actually observed book updates, at most once per
asset per 30 seconds, preserving preceding states while the worker is busy. The bounded
1,000-snapshot queue is drained into the durable spool; overflow drops are counted in
the heartbeat. Original feed messages continue to be archived. Disconnects invalidate
current reconstruction; previously captured snapshots retain their actual timestamps.

The app includes metric columns, full-dataset sort/filter controls, detailed episode
evidence, a Risk metrics definitions/coverage tab, and enriched UI training exports.
`GET /activity/metrics` uses the same authentication as all activity data endpoints.
Default filters preserve unavailable rows; positive metric thresholds exclude them.

The Unusual activity tab displays episodes, evidence, model results, source coverage,
and downloadable training rows. Review actions use the existing API-key authentication.
Episode rows show BUY/SELL and the authoritative token outcome (YES/NO), with explicit
exposure in detail. Mixed episodes retain their mixed action. Kalshi public executions
are normalized to the YES book, so SELL YES has NO exposure. Opaque Polymarket tokens
without authoritative outcome metadata remain UNKNOWN rather than guessed by index.
First execution and individual fill timestamps are UTC at the retained source precision;
the minute-end scoring cutoff is labelled separately. Detail execution rows match the
episode wallet, asset and minute; the price chart includes surrounding market context.
Native venue links resolve through public Gamma/Kalshi metadata and are cached hourly.
Metadata failures leave episode evidence available and mark the link unavailable.
Training exports include action, outcome, exposure and execution/cutoff timestamps;
training and coverage tables also offer native venue links.
External findings require a source URL. Available routes:

* `GET /activity/status`, `/activity/models`, `/activity/coverage`
* `GET /activity/episodes`, `/activity/episodes/{id}`, `/activity/dataset`
* `POST /activity/episodes/{id}/reviews`

`GET /activity/dataset` returns `next_cursor`; follow it with the same `limit` to
export the complete published episode population without offset duplication.
Worker recovery restores bounded hot data; independent CLI research restoration
with `ACTIVITY_WORKER=0` can restore the full published history into a larger spool.

Production worker health is `/health`; captured freshness and errors are in the
authenticated status endpoint. A stale heartbeat is never treated as an empty market.
The existing collector/graph and pricing jobs are independent of this worker.

Run `python -m pytest tests -q`. Tests cover lookahead, missing labels, duplicate
pagination, volume persistence/mirroring, feed gaps, real training code on explicitly
synthetic test fixtures, API authentication, and review separation.
