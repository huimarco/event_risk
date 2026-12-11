CREATE TABLE IF NOT EXISTS activity_markets (
 market_key VARCHAR PRIMARY KEY, venue VARCHAR, market_id VARCHAR, event_id VARCHAR,
 title VARCHAR, condition_id VARCHAR, assets_json VARCHAR, close_ts DOUBLE,
 priority INTEGER, updated_at DOUBLE);
CREATE TABLE IF NOT EXISTS activity_trades (
 trade_id VARCHAR PRIMARY KEY, venue VARCHAR, market_id VARCHAR, condition_id VARCHAR,
 asset_id VARCHAR, wallet VARCHAR, ts DOUBLE, side VARCHAR, price DOUBLE, size DOUBLE,
 notional DOUBLE, transaction_hash VARCHAR, id_quality VARCHAR, source VARCHAR, updated_at DOUBLE);
CREATE TABLE IF NOT EXISTS activity_books (
 book_id VARCHAR PRIMARY KEY, venue VARCHAR, market_id VARCHAR, asset_id VARCHAR,
 ts DOUBLE, bids VARCHAR, asks VARCHAR, source VARCHAR, updated_at DOUBLE);
CREATE TABLE IF NOT EXISTS activity_coverage (
 coverage_id VARCHAR PRIMARY KEY, venue VARCHAR, market_id VARCHAR, mode VARCHAR,
 state VARCHAR, cursor VARCHAR, pages INTEGER, rows_seen INTEGER, first_ts DOUBLE,
 last_ts DOUBLE, error VARCHAR, updated_at DOUBLE);
CREATE TABLE IF NOT EXISTS activity_episodes (
 episode_id VARCHAR PRIMARY KEY, venue VARCHAR, market_id VARCHAR, asset_id VARCHAR,
 wallet VARCHAR, start_ts DOUBLE, cutoff_ts DOUBLE, direction INTEGER, notional DOUBLE,
 n_fills INTEGER, price DOUBLE, features VARCHAR, quality VARCHAR, feature_version VARCHAR,
 label INTEGER, label_details VARCHAR, family_id VARCHAR, updated_at DOUBLE);
CREATE TABLE IF NOT EXISTS activity_models (
 model_id VARCHAR PRIMARY KEY, model_type VARCHAR, status VARCHAR, dataset_hash VARCHAR,
 feature_version VARCHAR, metrics VARCHAR, artifact VARCHAR, artifact_sha VARCHAR, updated_at DOUBLE);
CREATE TABLE IF NOT EXISTS activity_scores (
 score_id VARCHAR PRIMARY KEY, episode_id VARCHAR, model_id VARCHAR, anomaly DOUBLE,
 repricing_score DOUBLE, forecast_status VARCHAR, reasons VARCHAR, updated_at DOUBLE,
 review_score DOUBLE, review_status VARCHAR);
CREATE TABLE IF NOT EXISTS activity_reviews (
 review_id VARCHAR PRIMARY KEY, episode_id VARCHAR, label VARCHAR, note VARCHAR,
 evidence_url VARCHAR, reviewer VARCHAR, updated_at DOUBLE);
CREATE TABLE IF NOT EXISTS activity_runs (
 run_id VARCHAR PRIMARY KEY, job VARCHAR, status VARCHAR, started_at DOUBLE,
 finished_at DOUBLE, stats VARCHAR, error VARCHAR, updated_at DOUBLE);
CREATE TABLE IF NOT EXISTS activity_heartbeat (
 worker_id VARCHAR PRIMARY KEY, details VARCHAR, updated_at DOUBLE);
CREATE TABLE IF NOT EXISTS activity_archive (
 archive_id VARCHAR PRIMARY KEY, source VARCHAR, uri VARCHAR, sha256 VARCHAR,
 size_bytes BIGINT, rows_seen BIGINT, state VARCHAR, updated_at DOUBLE);
CREATE TABLE IF NOT EXISTS activity_metrics (
 episode_id VARCHAR PRIMARY KEY, venue VARCHAR, market_id VARCHAR, metric_version VARCHAR,
 shock_percentile DOUBLE, shock_change DOUBLE, shock_status VARCHAR, shock_details VARCHAR,
 liquidity_ratio DOUBLE, liquidity_status VARCHAR, liquidity_details VARCHAR, updated_at DOUBLE);
