"""Pure point-in-time episode features and measurable outcome labels.

No function here labels a trader as an insider. Features never read past cutoff.
Missing books, wallets, or future prices remain missing evidence.
"""
from __future__ import annotations

import bisect
import hashlib
import json
import math
import statistics
from collections import defaultdict
from datetime import datetime, timezone

FEATURE_VERSION = "episode-v1"
LABEL_VERSION = "persistent-repricing-60m-v1"
FEATURES = ["log_notional", "relative_notional", "log_fills", "buy_fraction",
            "signed_flow", "episode_move", "volatility", "probability", "weekend",
            "hour_sin", "hour_cos", "log_wallet_prior_fills", "wallet_share",
            "spread", "log_ask_depth", "depth_fraction", "book_available", "warmup"]


class PriceSeries:
    def __init__(self, points):
        self.points = sorted((float(ts), float(p)) for ts, p in points if 0 < p < 1)


def digest(value):
    return hashlib.sha256(json.dumps(value, sort_keys=True, separators=(",", ":"), default=str).encode()).hexdigest()


def epoch(value):
    if value is None:
        raise ValueError("missing timestamp")
    try:
        n = float(value)
        return n / 1000 if n > 1e11 else n
    except (ValueError, TypeError):
        return datetime.fromisoformat(str(value).replace("Z", "+00:00")).replace(tzinfo=timezone.utc).timestamp() if "+" not in str(value) and "Z" not in str(value) else datetime.fromisoformat(str(value).replace("Z", "+00:00")).timestamp()


def normalize_trade(row, venue, market_id, condition_id=None):
    """Stable execution key. Preserve asset/outcome and source; never infer wallet identity."""
    ts = epoch(row.get("timestamp", row.get("created_time")))
    raw_price = row.get("price", row.get("yes_price_dollars"))
    price = float(raw_price)
    size = float(row.get("size", row.get("count_fp", row.get("count", 0))))
    if not 0 < price < 1 or size <= 0 or not math.isfinite(size):
        raise ValueError("non-tradable price or quantity")
    wallet = str(row.get("proxy_wallet", row.get("proxyWallet", row.get("wallet", ""))) or "").lower()
    asset = str(row.get("token_id", row.get("asset_id", row.get("asset", row.get("assetId", "YES")))))
    side = str(row.get("side", "")).upper()
    if venue == "kalshi":
        # Kalshi public prices are expressed on the YES book. Direction comes from book_side.
        direction = row.get("taker_book_side")
        if direction is not None:
            side = "BUY" if direction == "bid" else "SELL"
        else:
            side = "BUY" if row.get("taker_outcome_side", row.get("taker_side")) == "yes" else "SELL"
    if side not in {"BUY", "SELL"}:
        raise ValueError("unknown trade direction")
    transaction = str(row.get("transaction_hash", row.get("transactionHash", row.get("trade_id", ""))))
    source_id = row.get("id", row.get("trade_id", row.get("log_index")))
    # Identical public rows without execution ids cannot be disambiguated; counted as such in coverage.
    key = digest([venue, str(market_id), asset, source_id, transaction, wallet, ts, price, size, side])
    return dict(trade_id=key, venue=venue, market_id=str(market_id), condition_id=condition_id,
                asset_id=asset, wallet=wallet, ts=ts, side=side, price=price, size=size,
                notional=price * size, transaction_hash=transaction,
                id_quality="execution_id" if source_id is not None else "public_row_fingerprint")


def levels(value):
    if isinstance(value, str):
        value = json.loads(value)
    result = []
    for r in value or []:
        p, q = (r.get("price"), r.get("size")) if isinstance(r, dict) else r[:2]
        p, q = float(p), float(q)
        if 0 <= p <= 1 and q > 0 and math.isfinite(q):
            result.append((p, q))
    return result


def book_summary(book):
    bids, asks = levels(book.get("bids")), levels(book.get("asks"))
    bid = max((p for p, _ in bids), default=None)
    ask = min((p for p, _ in asks), default=None)
    valid = bid is not None and ask is not None and ask >= bid
    depth = sum(p * q for p, q in asks if ask is not None and p <= ask + .05)
    return dict(bid=bid, ask=ask, spread=ask - bid if valid else None,
                ask_depth=depth if valid else None, valid=valid)


def build_episodes(trades, books=(), now=None):
    """One wallet/asset/minute episode; anonymous executions are separate market-minute groups.
    Baseline excludes the episode. Book must precede the first fill by <=60 seconds.
    Wallet history is explicitly limited to the captured market history.
    """
    grouped, book_index = defaultdict(list), defaultdict(list)
    for t in trades:
        if now is None or t["ts"] <= now:
            grouped[(t["venue"], t["market_id"], t["asset_id"])].append(t)
    for b in books:
        book_index[(b["venue"], b["market_id"], b["asset_id"])].append(b)
    result = []
    for key, history in grouped.items():
        history.sort(key=lambda x: (x["ts"], x["trade_id"]))
        times = [t["ts"] for t in history]
        bs = sorted(book_index[key], key=lambda x: x["ts"])
        bt = [b["ts"] for b in bs]
        buckets = defaultdict(list)
        for t in history:
            buckets[(t["wallet"], int(t["ts"] // 60))].append(t)
        wallet_times = defaultdict(list)
        for t in history:
            if t["wallet"]:
                wallet_times[t["wallet"]].append(t["ts"])
        for (wallet, minute), fills in sorted(buckets.items(), key=lambda x: (x[0][1], x[0][0])):
            cutoff = (minute + 1) * 60.0
            if now is not None and cutoff > now:
                continue  # a live minute isn't yet a completed training/scoring opportunity
            start = fills[0]["ts"]
            end_index = bisect.bisect_left(times, start)
            before = history[max(0, bisect.bisect_left(times, start - 86400)):end_index]
            amounts = [t["notional"] for t in before[-500:]]
            typical = statistics.median(amounts) if amounts else None
            notional = sum(t["notional"] for t in fills)
            buys = sum(t["notional"] for t in fills if t["side"] == "BUY")
            buy_fraction = buys / notional
            direction = 1 if buy_fraction >= .5 else -1
            prices = [t["price"] for t in before[-100:]]
            diffs = [abs(b - a) for a, b in zip(prices, prices[1:])]
            vol = statistics.median(diffs) if diffs else 0.0
            bidx = bisect.bisect_right(bt, start) - 1
            book = bs[bidx] if bidx >= 0 and start - bt[bidx] <= 60 else None
            bsum = book_summary(book) if book else {}
            has_book = bool(bsum.get("valid"))
            depth = bsum.get("ask_depth") if has_book else None
            dt = datetime.fromtimestamp(cutoff, timezone.utc)
            recent = history[bisect.bisect_left(times, start - 300):bisect.bisect_left(times, cutoff)]
            total_recent = sum(t["notional"] for t in recent)
            prior_wallet = bisect.bisect_left(wallet_times[wallet], start) if wallet else 0
            start_price = before[-1]["price"] if before else fills[0]["price"]
            f = dict(log_notional=math.log1p(notional),
                     relative_notional=min(1000, notional / max(typical or notional, .01)),
                     log_fills=math.log1p(len(fills)), buy_fraction=buy_fraction,
                     signed_flow=sum(t["notional"] * (1 if t["side"] == "BUY" else -1) for t in recent) / max(total_recent, .01),
                     episode_move=direction * (fills[-1]["price"] - start_price), volatility=vol,
                     probability=fills[-1]["price"], weekend=int(dt.weekday() >= 5),
                     hour_sin=math.sin(dt.hour / 24 * 2 * math.pi), hour_cos=math.cos(dt.hour / 24 * 2 * math.pi),
                     log_wallet_prior_fills=math.log1p(prior_wallet), wallet_share=notional / max(total_recent, notional),
                     spread=bsum.get("spread") if has_book else 0,
                     log_ask_depth=math.log1p(depth or 0),
                     depth_fraction=min(1000, notional / depth) if depth and direction > 0 else 0,
                     book_available=int(has_book), warmup=int(len(before) >= 20))
            eid = digest([FEATURE_VERSION, *key, wallet, minute])
            result.append(dict(episode_id=eid, venue=key[0], market_id=key[1], asset_id=key[2], wallet=wallet,
                               start_ts=start, cutoff_ts=cutoff, direction=direction, notional=notional,
                               n_fills=len(fills), price=fills[-1]["price"], features=f,
                               feature_version=FEATURE_VERSION,
                               quality=dict(book_available=has_book, baseline_fills=len(before),
                                            wallet_scope="captured market only" if wallet else "unavailable",
                                            news_context="not collected")))
    return sorted(result, key=lambda e: (e["cutoff_ts"], e["episode_id"]))


def label_episode(episode, price_points, observed_until):
    """Measure additional 60m repricing AFTER the triggering minute, with later persistence.
    Require actually observed prices around +5m, +60m, +75m; no carry-forward labels.
    """
    t = episode["cutoff_ts"]
    if observed_until < t + 80 * 60:
        return dict(label=None, reason="horizon_not_mature", label_version=LABEL_VERSION)
    points = price_points.points if isinstance(price_points, PriceSeries) else PriceSeries(price_points).points
    def window(minutes):
        lo = bisect.bisect_left(points, (t + max(1, minutes - 5) * 60, -math.inf))
        hi = bisect.bisect_right(points, (t + (minutes + 5) * 60, math.inf))
        values = [p for _, p in points[lo:hi]]
        return statistics.median(values) if values else None
    base, future, persistent = window(5), window(60), window(75)
    if None in (base, future, persistent):
        return dict(label=None, reason="missing_future_observations", label_version=LABEL_VERSION)
    move = episode["direction"] * (future - base)
    held = episode["direction"] * (persistent - base)
    threshold = max(.02, min(.10, 3 * episode["features"]["volatility"]))
    return dict(label=int(move >= threshold and held >= threshold * .5), reason="observed",
                move=move, persistent_move=held, threshold=threshold, label_version=LABEL_VERSION,
                target="additional directional repricing from +5m to +60m, held at +75m")


def explain(episode):
    f = episode["features"]
    reasons = []
    if f["relative_notional"] >= 5 and f["warmup"]:
        reasons.append(f"Episode size {f['relative_notional']:.1f}× the preceding median fill")
    if f["depth_fraction"] >= .25 and f["book_available"]:
        reasons.append(f"Buying equivalent to {f['depth_fraction']:.0%} of observed ask depth within 5 points")
    if abs(f["signed_flow"]) > .8:
        reasons.append("Strongly one-sided five-minute execution flow")
    if episode["n_fills"] >= 5:
        reasons.append(f"{episode['n_fills']} fills in one minute")
    if not f["book_available"]:
        reasons.append("Historical depth unavailable; trade-only evidence")
    if not f["warmup"]:
        reasons.append("Limited preceding trading history")
    return reasons or ["Ranked relative to the captured training population"]
