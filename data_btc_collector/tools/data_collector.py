#!/usr/bin/env python3
"""
Data Collector for Backtesting

Collects real-time data from:
1. Binance WebSocket - BTC spot prices
2. Coinbase WebSocket - BTC spot prices
3. Polymarket WebSocket - UP/DOWN orderbooks

Saves to CSV files for backtesting analysis.

Usage:
    python tools/data_collector.py --duration 60  # Collect for 60 minutes
    python tools/data_collector.py --windows 4    # Collect for 4 market windows
"""

import os
import sys
import csv
import json
import time
import math
import signal
import asyncio
import argparse
import threading
from datetime import datetime, timezone
from pathlib import Path
from typing import Dict, Optional, List, Tuple
from dataclasses import dataclass, field, asdict
from collections import deque

import websocket
import websockets
import requests

# Add parent directory to path
sys.path.insert(0, str(Path(__file__).parent.parent))

from loguru import logger as _loguru_logger
from core.fair_value import FairValueModel

# Standalone logger — does NOT use the shared bot logger (which writes DEBUG to bot_{date}.log)
_loguru_logger.remove()
_LOGS_DIR = Path(__file__).parent.parent / "logs"
_LOGS_DIR.mkdir(exist_ok=True)
_loguru_logger.add(
    sys.stdout,
    format="<green>{time:HH:mm:ss}</green> | <level>{level: <8}</level> | <cyan>{name}</cyan>:<cyan>{function}</cyan> - <level>{message}</level>",
    level="INFO",
    colorize=True,
)
_loguru_logger.add(
    _LOGS_DIR / "data_collector.log",
    format="{time:YYYY-MM-DD HH:mm:ss.SSS} | {level: <8} | {name}:{function}:{line} - {message}",
    level="INFO",
    rotation="00:00",
    retention="7 days",
    compression="gz",
)
logger = _loguru_logger.bind(name="data_collector")


# ============================================================================
# Data Structures
# ============================================================================

@dataclass
class MarketTick:
    """Single market data point"""
    timestamp: float
    datetime_utc: str

    # BTC Spot Prices
    binance_btc: Optional[float] = None
    coinbase_btc: Optional[float] = None
    avg_btc: Optional[float] = None

    # Polymarket UP Token
    up_best_bid: Optional[float] = None
    up_best_ask: Optional[float] = None
    up_mid: Optional[float] = None
    up_bid_size: Optional[float] = None
    up_ask_size: Optional[float] = None

    # Polymarket DOWN Token
    down_best_bid: Optional[float] = None
    down_best_ask: Optional[float] = None
    down_mid: Optional[float] = None
    down_bid_size: Optional[float] = None
    down_ask_size: Optional[float] = None

    # Window Info
    window_start_ts: Optional[int] = None
    window_start_price: Optional[float] = None
    mins_left: Optional[float] = None

    # Fair Value
    fv_up: Optional[float] = None
    fv_down: Optional[float] = None

    # Price Movement
    price_change_pct: Optional[float] = None


# ============================================================================
# Binance WebSocket
# ============================================================================

class BinanceCollector:
    """Collects spot price from Binance WebSocket for a given symbol."""

    def __init__(self, symbol: str = "BTCUSDT"):
        self.symbol = symbol.upper()
        self.ws_url = f"wss://stream.binance.com:443/ws/{self.symbol.lower()}@trade"
        self.price: Optional[float] = None
        self.last_update: float = 0
        self._running = False
        self._thread: Optional[threading.Thread] = None
        self._ws = None

    def start(self):
        if self._running:
            return
        self._running = True
        self._thread = threading.Thread(target=self._run, daemon=True)
        self._thread.start()

    def stop(self):
        self._running = False
        if self._ws:
            self._ws.close()

    def _run(self):
        while self._running:
            try:
                self._ws = websocket.WebSocketApp(
                    self.ws_url,
                    on_message=self._on_message,
                    on_error=lambda ws, e: logger.debug(f"Binance error: {e}"),
                    on_close=lambda ws, c, m: logger.debug("Binance closed"),
                )
                self._ws.run_forever(ping_interval=30)
            except Exception as e:
                logger.error(f"Binance error: {e}")
            if self._running:
                time.sleep(2)

    def _on_message(self, ws, message):
        try:
            data = json.loads(message)
            if "p" in data:  # Trade price
                self.price = float(data["p"])
                self.last_update = time.time()
        except:
            pass


# ============================================================================
# Coinbase WebSocket
# ============================================================================

class CoinbaseCollector:
    """Collects spot price from Coinbase WebSocket for a given product."""

    WS_URL = "wss://ws-feed.exchange.coinbase.com"

    def __init__(self, product_id: str = "BTC-USD"):
        self.product_id = product_id.upper()
        self.price: Optional[float] = None
        self.last_update: float = 0
        self._running = False
        self._thread: Optional[threading.Thread] = None
        self._ws = None

    def start(self):
        if self._running:
            return
        self._running = True
        self._thread = threading.Thread(target=self._run, daemon=True)
        self._thread.start()

    def stop(self):
        self._running = False
        if self._ws:
            self._ws.close()

    def _run(self):
        while self._running:
            try:
                self._ws = websocket.WebSocketApp(
                    self.WS_URL,
                    on_open=self._on_open,
                    on_message=self._on_message,
                    on_error=lambda ws, e: logger.debug(f"Coinbase error: {e}"),
                    on_close=lambda ws, c, m: logger.debug("Coinbase closed"),
                )
                self._ws.run_forever(ping_interval=30)
            except Exception as e:
                logger.error(f"Coinbase error: {e}")
            if self._running:
                time.sleep(2)

    def _on_open(self, ws):
        subscribe = {
            "type": "subscribe",
            "product_ids": [self.product_id],
            "channels": ["ticker"]
        }
        ws.send(json.dumps(subscribe))

    def _on_message(self, ws, message):
        try:
            data = json.loads(message)
            if data.get("type") == "ticker" and data.get("product_id") == self.product_id:
                self.price = float(data["price"])
                self.last_update = time.time()
        except:
            pass


# ============================================================================
# Polymarket WebSocket
# ============================================================================

class PolymarketCollector:
    """Collects orderbook data from Polymarket WebSocket"""

    WS_URL = "wss://ws-subscriptions-clob.polymarket.com/ws/market"

    def __init__(self, up_token_id: str, down_token_id: str):
        self.up_token_id = up_token_id
        self.down_token_id = down_token_id

        # Orderbook snapshots
        self.up_bids: List[Tuple[float, float]] = []
        self.up_asks: List[Tuple[float, float]] = []
        self.down_bids: List[Tuple[float, float]] = []
        self.down_asks: List[Tuple[float, float]] = []

        # v20: Trade event buffer for persistence
        self._trade_events: List[dict] = []
        self._trade_lock = threading.Lock()

        self.last_update: float = 0
        self._running = False
        self._thread: Optional[threading.Thread] = None
        self._ws = None
        self._connected = False

    def start(self):
        if self._running:
            return
        self._running = True
        self._thread = threading.Thread(target=self._run, daemon=True)
        self._thread.start()

    def stop(self):
        self._running = False
        if self._ws:
            self._ws.close()

    def _run(self):
        while self._running:
            try:
                self._ws = websocket.WebSocketApp(
                    self.WS_URL,
                    on_open=self._on_open,
                    on_message=self._on_message,
                    on_error=lambda ws, e: logger.debug(f"Polymarket error: {e}"),
                    on_close=self._on_close,
                )
                # Don't use client-side pings - Polymarket handles it server-side
                self._ws.run_forever()
            except Exception as e:
                logger.error(f"Polymarket error: {e}")
            if self._running:
                self._connected = False
                time.sleep(2)

    def _on_close(self, ws, close_status_code, close_msg):
        logger.debug(f"Polymarket closed: {close_status_code}")
        self._connected = False

    def _on_open(self, ws):
        # Subscribe to both UP and DOWN tokens with correct format
        subscribe = {
            "assets_ids": [self.up_token_id, self.down_token_id],
            "type": "market",
        }
        ws.send(json.dumps(subscribe))
        logger.info(f"Subscribed to Polymarket tokens")
        self._connected = True

    def _on_message(self, ws, message):
        try:
            data = json.loads(message)

            # Handle list of messages
            if isinstance(data, list):
                for item in data:
                    self._process_data(item)
            else:
                self._process_data(data)

        except Exception as e:
            logger.debug(f"Polymarket parse error: {e}")

    def drain_trade_events(self) -> List[dict]:
        """Drain buffered trade events (thread-safe). Returns list of trade dicts."""
        with self._trade_lock:
            events = self._trade_events
            self._trade_events = []
            return events

    def _process_data(self, data):
        # v20: Capture last_trade_price events for backtesting
        event_type = data.get("event_type")
        if event_type == "last_trade_price":
            token_id = data.get("asset_id", "")
            if token_id in (self.up_token_id, self.down_token_id):
                try:
                    trade = {
                        "timestamp": float(data.get("timestamp", time.time() * 1000)) / 1000.0,
                        "token_id": token_id,
                        "direction": "UP" if token_id == self.up_token_id else "DOWN",
                        "price": float(data.get("price", 0)),
                        "size": float(data.get("size", 0)),
                        "side": data.get("side", "BUY").upper(),
                    }
                    with self._trade_lock:
                        self._trade_events.append(trade)
                except Exception as e:
                    logger.debug(f"Trade event parse error: {e}")
            return

        if "asset_id" not in data:
            return

        token_id = data["asset_id"]

        # Parse bids and asks
        bids = []
        asks = []

        for bid in data.get("bids", []):
            try:
                if isinstance(bid, dict):
                    bids.append((float(bid["price"]), float(bid["size"])))
                else:
                    bids.append((float(bid[0]), float(bid[1])))
            except (ValueError, IndexError, KeyError):
                pass

        for ask in data.get("asks", []):
            try:
                if isinstance(ask, dict):
                    asks.append((float(ask["price"]), float(ask["size"])))
                else:
                    asks.append((float(ask[0]), float(ask[1])))
            except (ValueError, IndexError, KeyError):
                pass

        # Sort bids descending, asks ascending
        bids.sort(key=lambda x: x[0], reverse=True)
        asks.sort(key=lambda x: x[0])

        # Update the appropriate token
        if token_id == self.up_token_id:
            self.up_bids = bids
            self.up_asks = asks
        elif token_id == self.down_token_id:
            self.down_bids = bids
            self.down_asks = asks

        self.last_update = time.time()

    def get_up_book(self) -> Tuple[Optional[float], Optional[float], Optional[float], Optional[float]]:
        """Returns (best_bid, best_ask, bid_size, ask_size) for UP token"""
        best_bid = self.up_bids[0][0] if self.up_bids else None
        best_ask = self.up_asks[0][0] if self.up_asks else None
        bid_size = self.up_bids[0][1] if self.up_bids else None
        ask_size = self.up_asks[0][1] if self.up_asks else None
        return best_bid, best_ask, bid_size, ask_size

    def get_down_book(self) -> Tuple[Optional[float], Optional[float], Optional[float], Optional[float]]:
        """Returns (best_bid, best_ask, bid_size, ask_size) for DOWN token"""
        best_bid = self.down_bids[0][0] if self.down_bids else None
        best_ask = self.down_asks[0][0] if self.down_asks else None
        bid_size = self.down_bids[0][1] if self.down_bids else None
        ask_size = self.down_asks[0][1] if self.down_asks else None
        return best_bid, best_ask, bid_size, ask_size

    def fetch_orderbook_rest(self, token_id: str) -> Tuple[List, List]:
        """Fetch orderbook via REST API as fallback"""
        try:
            url = f"https://clob.polymarket.com/book?token_id={token_id}"
            resp = requests.get(url, timeout=5)
            data = resp.json()

            bids = []
            asks = []

            for bid in data.get("bids", []):
                try:
                    bids.append((float(bid["price"]), float(bid["size"])))
                except:
                    pass

            for ask in data.get("asks", []):
                try:
                    asks.append((float(ask["price"]), float(ask["size"])))
                except:
                    pass

            # Sort
            bids.sort(key=lambda x: x[0], reverse=True)
            asks.sort(key=lambda x: x[0])

            return bids, asks
        except Exception as e:
            logger.debug(f"REST orderbook error: {e}")
            return [], []

    def refresh_orderbooks_rest(self):
        """Refresh orderbooks from REST API"""
        self.up_bids, self.up_asks = self.fetch_orderbook_rest(self.up_token_id)
        self.down_bids, self.down_asks = self.fetch_orderbook_rest(self.down_token_id)
        self.last_update = time.time()


# ============================================================================
# Trader Activity Collector
# ============================================================================

@dataclass
class TraderTrade:
    """Single trade from a tracked trader"""
    timestamp: float
    datetime_utc: str
    trader: str
    slug: str
    asset: str  # BTC, ETH, SOL, etc.
    timeframe: str  # 15m, 1h, 1d
    side: str  # BUY or SELL
    outcome: str  # Up or Down
    price: float
    size: float
    usdc_size: float
    tx_hash: str


class TraderCollector:
    """Collects trade activity from tracked Polymarket traders"""

    API_URL = "https://data-api.polymarket.com/activity"

    def __init__(self, wallet_address: str, trader_name: str = "unknown"):
        self.wallet_address = wallet_address
        self.trader_name = trader_name
        self.seen_tx_hashes: set = set()
        self.trades: List[TraderTrade] = []
        self.last_fetch: float = 0

    def fetch_recent_trades(self, limit: int = 100) -> List[TraderTrade]:
        """Fetch recent trades from the trader"""
        try:
            params = {
                "user": self.wallet_address,
                "limit": limit
            }
            resp = requests.get(self.API_URL, params=params, timeout=10)
            data = resp.json()

            new_trades = []
            for item in data:
                # Only process TRADE type
                if item.get("type") != "TRADE":
                    continue

                tx_hash = item.get("transactionHash", "")
                if tx_hash in self.seen_tx_hashes:
                    continue

                slug = item.get("slug", "")

                # Determine asset and timeframe from slug
                asset = "UNKNOWN"
                timeframe = "UNKNOWN"

                # 5-minute markets: btc-updown-5m-{timestamp}
                if "-updown-5m" in slug:
                    timeframe = "5m"
                    for prefix in ("btc", "eth", "sol", "xrp"):
                        if slug.startswith(prefix):
                            asset = prefix.upper()
                            break
                # 15-minute markets: btc-updown-15m-{timestamp}
                elif "-updown-15m" in slug:
                    timeframe = "15m"
                    for prefix in ("btc", "eth", "sol", "xrp"):
                        if slug.startswith(prefix):
                            asset = prefix.upper()
                            break
                # 1-hour markets: bitcoin-up-or-down-{date}-{time}-et
                elif "-up-or-down-" in slug and slug.count("-") >= 6:
                    timeframe = "1h"
                    if slug.startswith("bitcoin"):
                        asset = "BTC"
                    elif slug.startswith("ethereum"):
                        asset = "ETH"
                # Daily markets: bitcoin-up-or-down-on-{date}
                elif "-up-or-down-on-" in slug:
                    timeframe = "1d"
                    if slug.startswith("bitcoin"):
                        asset = "BTC"
                    elif slug.startswith("ethereum"):
                        asset = "ETH"

                if asset == "UNKNOWN":
                    continue

                trade = TraderTrade(
                    timestamp=item.get("timestamp", 0),
                    datetime_utc=datetime.fromtimestamp(item.get("timestamp", 0), tz=timezone.utc).isoformat(),
                    trader=self.trader_name,
                    slug=slug,
                    timeframe=timeframe,
                    asset=asset,
                    side=item.get("side", ""),
                    outcome=item.get("outcome", ""),
                    price=float(item.get("price", 0)),
                    size=float(item.get("size", 0)),
                    usdc_size=float(item.get("usdcSize", 0)),
                    tx_hash=tx_hash
                )

                self.seen_tx_hashes.add(tx_hash)
                new_trades.append(trade)
                self.trades.append(trade)

            self.last_fetch = time.time()
            return new_trades

        except Exception as e:
            logger.debug(f"Failed to fetch trader activity: {e}")
            return []


# Known profitable traders to track
TRACKED_TRADERS = {
    "0x8dxd": "0x63ce342161250d705dc0b16df89036c8e5f9ba9a",
}


# ============================================================================
# Market Info Structure
# ============================================================================

@dataclass
class MarketInfo:
    """Information about an active market"""
    slug: str
    timeframe: str  # "15m", "1h", "1d"
    asset: str  # "BTC", "ETH", etc.
    window_ts: int
    condition_id: str
    up_token_id: str
    down_token_id: str
    mins_left: float
    end_time: datetime


# ============================================================================
# Market Discovery - Multi-Timeframe
# ============================================================================

def get_active_markets(asset: str = "BTC", timeframes: List[str] = None) -> List[MarketInfo]:
    """
    Find all active markets for an asset across multiple timeframes.

    Args:
        asset: "BTC", "ETH", "SOL", etc.
        timeframes: List of ["15m", "1h", "1d"] - defaults to all

    Returns:
        List of MarketInfo for each active market

    Note:
        Different timeframes use different discovery methods:
        - 15m: Timestamp-based slug (btc-updown-15m-{timestamp})
        - 1h: Tag-based search (1H tag)
        - 1d: Tag-based search (daily tag)
    """
    if timeframes is None:
        timeframes = ["5m", "15m", "1h", "1d"]

    markets = []
    now = datetime.now(timezone.utc)
    now_ts = int(now.timestamp())

    # Asset name mapping for title matching
    asset_names = {
        "BTC": "bitcoin",
        "ETH": "ethereum",
        "SOL": "solana",
        "XRP": "xrp",
    }
    asset_name = asset_names.get(asset.upper(), asset.lower())

    for tf in timeframes:
        try:
            if tf == "5m":
                # 5-minute markets use timestamp-based slugs
                market_info = _find_5m_market(asset, now, now_ts)
                if market_info:
                    markets.append(market_info)

            elif tf == "15m":
                # 15-minute markets use timestamp-based slugs
                market_info = _find_15m_market(asset, now, now_ts)
                if market_info:
                    markets.append(market_info)

            elif tf == "1h":
                # Hourly markets use tag-based discovery (tag: 1H)
                market_info = _find_tagged_market(
                    asset=asset,
                    asset_name=asset_name,
                    tag="1H",
                    timeframe="1h",
                    interval_seconds=3600,
                    title_pattern="up or down",  # "Bitcoin Up or Down - February 4, 6PM ET"
                    now=now,
                    now_ts=now_ts
                )
                if market_info:
                    markets.append(market_info)

            elif tf == "1d":
                # Daily markets use tag-based discovery (tag: daily)
                market_info = _find_tagged_market(
                    asset=asset,
                    asset_name=asset_name,
                    tag="daily",
                    timeframe="1d",
                    interval_seconds=86400,
                    title_pattern="up or down on",  # "Bitcoin Up or Down on February 5?"
                    now=now,
                    now_ts=now_ts
                )
                if market_info:
                    markets.append(market_info)

        except Exception as e:
            logger.debug(f"Error finding {asset} {tf} market: {e}")
            continue

    return markets


def _find_5m_market(asset: str, now: datetime, now_ts: int) -> Optional[MarketInfo]:
    """Find 5-minute market using timestamp-based slug."""
    interval = 300  # 5 minutes

    current_window = (now_ts // interval) * interval

    for i in range(4):
        window_ts = current_window + (i * interval)
        slug = f"{asset.lower()}-updown-5m-{window_ts}"

        try:
            url = "https://gamma-api.polymarket.com/events"
            params = {"slug": slug}
            resp = requests.get(url, params=params, timeout=10)
            events = resp.json()

            if not events:
                continue

            market_info = _parse_event_to_market_info(
                event=events[0],
                slug=slug,
                timeframe="5m",
                asset=asset,
                window_ts=window_ts,
                now=now
            )
            if market_info:
                return market_info

        except Exception as e:
            logger.debug(f"Error finding {slug}: {e}")
            continue

    return None


def _find_15m_market(asset: str, now: datetime, now_ts: int) -> Optional[MarketInfo]:
    """Find 15-minute market using timestamp-based slug."""
    interval = 900  # 15 minutes

    # Calculate current window
    current_window = (now_ts // interval) * interval

    # Try current and next few windows
    for i in range(4):
        window_ts = current_window + (i * interval)
        slug = f"{asset.lower()}-updown-15m-{window_ts}"

        try:
            url = "https://gamma-api.polymarket.com/events"
            params = {"slug": slug}
            resp = requests.get(url, params=params, timeout=10)
            events = resp.json()

            if not events:
                continue

            market_info = _parse_event_to_market_info(
                event=events[0],
                slug=slug,
                timeframe="15m",
                asset=asset,
                window_ts=window_ts,
                now=now
            )
            if market_info:
                return market_info

        except Exception as e:
            logger.debug(f"Error finding {slug}: {e}")
            continue

    return None


def _find_tagged_market_by_window_ts(
    asset: str,
    tag: str,
    timeframe: str,
    interval_seconds: int,
    title_pattern: str,
    target_window_ts: int,
) -> Optional[MarketInfo]:
    """Pre-subscribe helper: find a tag-listed market whose computed window_ts
    matches `target_window_ts`. Used to look up the *next* hourly/daily market
    a few seconds before the current one expires, so we can subscribe to its
    orderbook ahead of the boundary."""
    asset_names = {
        "BTC": "bitcoin",
        "ETH": "ethereum",
        "SOL": "solana",
        "XRP": "xrp",
    }
    asset_name = asset_names.get(asset.upper(), asset.lower())
    try:
        url = "https://gamma-api.polymarket.com/events"
        params = {"tag_slug": tag, "limit": 100, "closed": "false"}
        resp = requests.get(url, params=params, timeout=10)
        events = resp.json() or []
        now = datetime.now(timezone.utc)
        for event in events:
            title = (event.get("title") or "").lower()
            if asset_name not in title or title_pattern not in title:
                continue
            end_str = event.get("endDate")
            if not end_str:
                continue
            try:
                end_time = datetime.fromisoformat(end_str.replace("Z", "+00:00"))
            except Exception:
                continue
            cand_window_ts = int(end_time.timestamp()) - interval_seconds
            if cand_window_ts != target_window_ts:
                continue
            ev_markets = event.get("markets", [])
            if not ev_markets or not ev_markets[0].get("acceptingOrders", False):
                continue
            return _parse_event_to_market_info(
                event=event, slug=event.get("slug", ""),
                timeframe=timeframe, asset=asset,
                window_ts=cand_window_ts, now=now,
            )
    except Exception as e:
        logger.debug(f"_find_tagged_market_by_window_ts failed: {e}")
    return None


def _find_tagged_market(
    asset: str,
    asset_name: str,
    tag: str,
    timeframe: str,
    interval_seconds: int,
    title_pattern: str,
    now: datetime,
    now_ts: int
) -> Optional[MarketInfo]:
    """Find market using tag-based discovery."""
    try:
        url = "https://gamma-api.polymarket.com/events"
        params = {
            "tag_slug": tag,
            "limit": 100,
            "closed": "false"
        }
        resp = requests.get(url, params=params, timeout=15)
        events = resp.json()

        if not events:
            return None

        # Filter for the correct asset and title pattern
        asset_events = []
        for e in events:
            title = e.get("title", "").lower()
            if asset_name in title and title_pattern in title:
                asset_events.append(e)

        if not asset_events:
            return None

        # Pick the currently-active market: the one whose window is open right now
        # (window_ts <= now < end_time, equivalently 0 < mins_left <= interval_minutes).
        # If none active (Polymarket gap), fall back to the soonest-starting future market.
        # Previous logic picked max mins_left, which selected a *future* hour and made
        # window_start_price + fair-value uncomputable for 1h.
        interval_minutes = interval_seconds / 60.0
        best_active = None       # smallest positive mins_left within current window
        best_active_mins = float("inf")
        best_future = None       # soonest-starting future market (fallback)
        best_future_mins = float("inf")

        for event in asset_events:
            try:
                slug = event.get("slug", "")
                end_date_str = event.get("endDate")

                if not end_date_str:
                    continue

                end_time = datetime.fromisoformat(end_date_str.replace("Z", "+00:00"))
                mins_left = (end_time - now).total_seconds() / 60

                # Skip markets that have ended or are very close to ending
                if mins_left <= 0:
                    continue

                # Check if market is accepting orders
                event_markets = event.get("markets", [])
                if not event_markets:
                    continue

                market = event_markets[0]
                if not market.get("acceptingOrders", False):
                    continue

                # Calculate window_ts from end time
                # For 1h: window starts 1 hour before end
                # For 1d: window starts at midnight ET (adjust for timezone)
                window_ts = int(end_time.timestamp()) - interval_seconds

                candidate = {
                    "event": event,
                    "slug": slug,
                    "window_ts": window_ts,
                    "end_time": end_time,
                    "mins_left": mins_left
                }

                if mins_left <= interval_minutes:
                    # Currently-active window. Prefer the one with smallest mins_left
                    # (= the one closest to closing, in case Polymarket lists
                    # overlapping markets).
                    if mins_left < best_active_mins:
                        best_active_mins = mins_left
                        best_active = candidate
                else:
                    # Future market — only used if no active market is found.
                    if mins_left < best_future_mins:
                        best_future_mins = mins_left
                        best_future = candidate

            except Exception as e:
                logger.debug(f"Error parsing event: {e}")
                continue

        best_market = best_active or best_future

        if not best_market:
            return None

        return _parse_event_to_market_info(
            event=best_market["event"],
            slug=best_market["slug"],
            timeframe=timeframe,
            asset=asset,
            window_ts=best_market["window_ts"],
            now=now
        )

    except Exception as e:
        logger.debug(f"Error in tag-based search for {tag}: {e}")
        return None


def _parse_event_to_market_info(
    event: dict,
    slug: str,
    timeframe: str,
    asset: str,
    window_ts: int,
    now: datetime
) -> Optional[MarketInfo]:
    """Parse a Polymarket event into a MarketInfo object."""
    try:
        if event.get("closed", False):
            return None

        event_markets = event.get("markets", [])
        if not event_markets:
            return None

        market = event_markets[0]
        if not market.get("acceptingOrders", False):
            return None

        # Get end time
        end_date_str = event.get("endDate")
        if not end_date_str:
            return None

        try:
            end_time = datetime.fromisoformat(end_date_str.replace("Z", "+00:00"))
            mins_left = (end_time - now).total_seconds() / 60
            if mins_left <= 0:
                return None
        except:
            return None

        # Get token IDs
        clob_token_ids = market.get("clobTokenIds", [])
        if isinstance(clob_token_ids, str):
            try:
                clob_token_ids = json.loads(clob_token_ids)
            except:
                clob_token_ids = []

        if len(clob_token_ids) < 2:
            return None

        # Handle token ordering
        raw_outcomes = market.get("outcomes", ["Up", "Down"])
        if isinstance(raw_outcomes, str):
            try:
                raw_outcomes = json.loads(raw_outcomes)
            except:
                raw_outcomes = ["Up", "Down"]

        up_token = clob_token_ids[0]
        down_token = clob_token_ids[1]

        first_outcome = str(raw_outcomes[0]).lower() if raw_outcomes else "up"
        if first_outcome in ["no", "down"]:
            up_token, down_token = down_token, up_token

        market_info = MarketInfo(
            slug=slug,
            timeframe=timeframe,
            asset=asset.upper(),
            window_ts=window_ts,
            condition_id=market.get("conditionId", ""),
            up_token_id=up_token,
            down_token_id=down_token,
            mins_left=mins_left,
            end_time=end_time
        )

        logger.debug(f"Found {asset} {timeframe} market: {slug} | mins_left: {mins_left:.1f}")
        return market_info

    except Exception as e:
        logger.debug(f"Error parsing event to MarketInfo: {e}")
        return None


def get_current_btc_market() -> Tuple[Optional[str], Optional[str], Optional[str]]:
    """
    Legacy function - Find the current active BTC 15-minute market.
    Returns: (condition_id, up_token_id, down_token_id)
    """
    markets = get_active_markets("BTC", ["15m"])
    if markets:
        m = markets[0]
        return m.condition_id, m.up_token_id, m.down_token_id
    return None, None, None


def get_window_info() -> Tuple[int, float]:
    """
    Get current window start timestamp and minutes remaining.

    Returns:
        (window_start_ts, mins_remaining)
    """
    now = time.time()
    # 15-minute windows aligned to clock
    window_start = int(now // 900) * 900
    window_end = window_start + 900
    mins_remaining = (window_end - now) / 60
    return window_start, mins_remaining


def fetch_window_open_price(window_ts: int, symbol: str = "BTCUSDT") -> Optional[float]:
    """Fetch spot price at window open from Binance klines for the given symbol."""
    try:
        url = "https://api.binance.com/api/v3/klines"
        params = {
            "symbol": symbol.upper(),
            "interval": "1m",
            "startTime": window_ts * 1000,
            "limit": 1
        }
        resp = requests.get(url, params=params, timeout=5)
        data = resp.json()
        if data:
            return float(data[0][1])  # Open price
    except Exception as e:
        logger.error(f"Failed to fetch window open price: {e}")
    return None


# ============================================================================
# Multi-Timeframe Orderbook Tick
# ============================================================================

@dataclass
class MultiTimeframeTick:
    """Market data point with all timeframes"""
    timestamp: float
    datetime_utc: str

    # BTC Spot Prices
    binance_btc: Optional[float] = None
    coinbase_btc: Optional[float] = None
    avg_btc: Optional[float] = None

    # 5-minute market
    m5_slug: Optional[str] = None
    m5_window_ts: Optional[int] = None
    m5_window_start_price: Optional[float] = None
    m5_mins_left: Optional[float] = None
    m5_up_bid: Optional[float] = None
    m5_up_ask: Optional[float] = None
    m5_down_bid: Optional[float] = None
    m5_down_ask: Optional[float] = None
    m5_fv_up: Optional[float] = None
    m5_fv_down: Optional[float] = None
    m5_up_depth_bids: Optional[str] = None   # JSON: [[price, size], ...]
    m5_up_depth_asks: Optional[str] = None
    m5_down_depth_bids: Optional[str] = None
    m5_down_depth_asks: Optional[str] = None

    # 15-minute market
    m15_slug: Optional[str] = None
    m15_window_ts: Optional[int] = None
    m15_window_start_price: Optional[float] = None
    m15_mins_left: Optional[float] = None
    m15_up_bid: Optional[float] = None
    m15_up_ask: Optional[float] = None
    m15_down_bid: Optional[float] = None
    m15_down_ask: Optional[float] = None
    m15_fv_up: Optional[float] = None
    m15_fv_down: Optional[float] = None

    # v20: 10-level depth (15m only, for queue position modeling)
    m15_up_depth_bids: Optional[str] = None   # JSON: [[price, size], ...]
    m15_up_depth_asks: Optional[str] = None
    m15_down_depth_bids: Optional[str] = None
    m15_down_depth_asks: Optional[str] = None

    # 1-hour market
    h1_slug: Optional[str] = None
    h1_window_ts: Optional[int] = None
    h1_window_start_price: Optional[float] = None
    h1_mins_left: Optional[float] = None
    h1_up_bid: Optional[float] = None
    h1_up_ask: Optional[float] = None
    h1_down_bid: Optional[float] = None
    h1_down_ask: Optional[float] = None
    h1_fv_up: Optional[float] = None
    h1_fv_down: Optional[float] = None

    # Full orderbook depth (JSON: [[price, size], ...])
    h1_up_depth_bids: Optional[str] = None
    h1_up_depth_asks: Optional[str] = None
    h1_down_depth_bids: Optional[str] = None
    h1_down_depth_asks: Optional[str] = None

    # 1-day market
    d1_slug: Optional[str] = None
    d1_window_ts: Optional[int] = None
    d1_window_start_price: Optional[float] = None
    d1_mins_left: Optional[float] = None
    d1_up_bid: Optional[float] = None
    d1_up_ask: Optional[float] = None
    d1_down_bid: Optional[float] = None
    d1_down_ask: Optional[float] = None
    d1_fv_up: Optional[float] = None
    d1_fv_down: Optional[float] = None


# ============================================================================
# Data Collector Main Class
# ============================================================================

class DataCollector:
    """Main data collection orchestrator - Multi-timeframe support"""

    # Asset → exchange-specific symbols. Mirrors core/price_feed.py.
    BINANCE_SYMBOLS = {"BTC": "BTCUSDT", "ETH": "ETHUSDT", "SOL": "SOLUSDT", "XRP": "XRPUSDT"}
    COINBASE_PRODUCTS = {"BTC": "BTC-USD", "ETH": "ETH-USD", "SOL": "SOL-USD", "XRP": "XRP-USD"}

    def __init__(self, output_dir: str = "data", track_traders: bool = True,
                 timeframes: List[str] = None, asset: str = "BTC"):
        self.output_dir = Path(output_dir)
        self.output_dir.mkdir(parents=True, exist_ok=True)

        self.asset = asset.upper()
        self.timeframes = timeframes or ["5m", "15m", "1h", "1d"]

        if self.asset not in self.BINANCE_SYMBOLS:
            raise ValueError(f"Unsupported asset: {self.asset}. Supported: {list(self.BINANCE_SYMBOLS)}")

        self.binance_symbol = self.BINANCE_SYMBOLS[self.asset]
        self.coinbase_product = self.COINBASE_PRODUCTS[self.asset]

        # Initialize collectors with asset-specific symbols
        self.binance = BinanceCollector(symbol=self.binance_symbol)
        self.coinbase = CoinbaseCollector(product_id=self.coinbase_product)

        # Multi-market tracking: {timeframe: {market_info, polymarket_collector, window_start_price}}
        self.markets: Dict[str, dict] = {}

        # Fair value model
        self.fv_model = FairValueModel()

        # Data buffer
        self.ticks: List[MultiTimeframeTick] = []

        # CSV file handles
        self.csv_file = None
        self.csv_writer = None

        # Trader tracking
        self.track_traders = track_traders
        self.trader_collectors: List[TraderCollector] = []
        self.trades_csv_file = None
        self.trades_csv_writer = None

        # v20: Trade events CSV (last_trade_price from Polymarket WS)
        self.trade_events_csv_file = None
        self.trade_events_csv_writer = None
        self._trade_event_count = 0

        self._running = False
        self._last_market_refresh = 0
        # tf -> {"collector": PolymarketCollector, "info": MarketInfo,
        #         "window_ts": int}. Populated by collect_tick when we
        # subscribe to a NEXT window's tokens before the current boundary,
        # consumed by refresh_markets when that window becomes active.
        self._pre_sub = {}

    def refresh_markets(self):
        """Refresh market tokens for all timeframes"""
        active_markets = get_active_markets(self.asset, self.timeframes)

        # Track which timeframes we found
        found_tfs = set()

        for market_info in active_markets:
            tf = market_info.timeframe
            found_tfs.add(tf)
            existing = self.markets.get(tf)

            # Check if we need to update (new window or no existing)
            if not existing or existing.get("window_ts") != market_info.window_ts:
                # Stop old collector if exists
                if existing and existing.get("collector"):
                    try:
                        existing["collector"].stop()
                    except:
                        pass

                # Use pre-subscribed collector if its window matches the
                # newly-active market, else create+start a fresh one.
                ps = self._pre_sub.get(tf)
                if ps and ps["window_ts"] == market_info.window_ts:
                    collector = ps["collector"]
                    self._pre_sub.pop(tf, None)
                    logger.info(f"[{tf}] Using pre-subscribed collector (0s latency)")
                else:
                    collector = PolymarketCollector(
                        market_info.up_token_id,
                        market_info.down_token_id
                    )
                    collector.start()

                # Fetch window start price using this asset's Binance symbol
                window_start_price = fetch_window_open_price(market_info.window_ts, self.binance_symbol)

                self.markets[tf] = {
                    "info": market_info,
                    "collector": collector,
                    "window_ts": market_info.window_ts,
                    "window_start_price": window_start_price
                }

                logger.info(f"[{tf}] New market: {market_info.slug} | "
                           f"UP: {market_info.up_token_id[:16]}... | "
                           f"Start: ${window_start_price:,.2f}" if window_start_price else
                           f"[{tf}] New market: {market_info.slug}")

        # Warn about missing timeframes (only on first refresh)
        if self._last_market_refresh == 0:
            missing = set(self.timeframes) - found_tfs
            if missing:
                logger.warning(f"Timeframes not available on Polymarket: {', '.join(missing)}")
                logger.warning("Note: Polymarket currently only has 15-minute BTC updown markets")

        self._last_market_refresh = time.time()

    def start(self):
        """Start all data collectors"""
        logger.info("="*60)
        logger.info("Starting Multi-Timeframe Data Collector")
        logger.info("="*60)
        logger.info(f"Asset: {self.asset}")
        logger.info(f"Binance symbol: {self.binance_symbol} | Coinbase product: {self.coinbase_product}")
        logger.info(f"Timeframes: {', '.join(self.timeframes)}")
        logger.info("="*60)

        # Start price feeds
        self.binance.start()
        self.coinbase.start()

        # Wait for price connections
        logger.info("Waiting for price feed connections...")
        time.sleep(3)

        if not self.binance.price:
            logger.warning(f"Binance ({self.binance_symbol}) not connected")
        else:
            logger.info(f"Binance ({self.binance_symbol}) connected: ${self.binance.price:,.2f}")

        if not self.coinbase.price:
            logger.warning(f"Coinbase ({self.coinbase_product}) not connected")
        else:
            logger.info(f"Coinbase ({self.coinbase_product}) connected: ${self.coinbase.price:,.2f}")

        # Find and subscribe to markets
        self.refresh_markets()

        if not self.markets:
            logger.error("No active markets found!")
            return False

        # Wait for orderbook connections
        logger.info("Waiting for orderbook connections...")
        time.sleep(3)

        # Open CSV file (asset-tagged so multi-asset containers don't collide)
        timestamp_str = datetime.now().strftime("%Y%m%d_%H%M%S")
        csv_path = self.output_dir / f"market_data_{self.asset}_{timestamp_str}.csv"
        self.csv_file = open(csv_path, "w", newline="")

        # CSV header - multi-timeframe
        fieldnames = [
            "timestamp", "datetime_utc",
            "binance_btc", "coinbase_btc", "avg_btc",
            # 5m
            "m5_slug", "m5_window_ts", "m5_window_start_price", "m5_mins_left",
            "m5_up_bid", "m5_up_ask", "m5_down_bid", "m5_down_ask",
            "m5_fv_up", "m5_fv_down",
            "m5_up_depth_bids", "m5_up_depth_asks",
            "m5_down_depth_bids", "m5_down_depth_asks",
            # 15m
            "m15_slug", "m15_window_ts", "m15_window_start_price", "m15_mins_left",
            "m15_up_bid", "m15_up_ask", "m15_down_bid", "m15_down_ask",
            "m15_fv_up", "m15_fv_down",
            "m15_up_depth_bids", "m15_up_depth_asks",
            "m15_down_depth_bids", "m15_down_depth_asks",
            # 1h
            "h1_slug", "h1_window_ts", "h1_window_start_price", "h1_mins_left",
            "h1_up_bid", "h1_up_ask", "h1_down_bid", "h1_down_ask",
            "h1_fv_up", "h1_fv_down",
            "h1_up_depth_bids", "h1_up_depth_asks",
            "h1_down_depth_bids", "h1_down_depth_asks",
            # 1d
            "d1_slug", "d1_window_ts", "d1_window_start_price", "d1_mins_left",
            "d1_up_bid", "d1_up_ask", "d1_down_bid", "d1_down_ask",
            "d1_fv_up", "d1_fv_down",
        ]
        self.csv_writer = csv.DictWriter(self.csv_file, fieldnames=fieldnames)
        self.csv_writer.writeheader()

        logger.info(f"Saving data to: {csv_path}")

        # v20: Trade events CSV — DISABLED (saves ~39GB/30d, keep only market data + 0x8dxd trades)
        # trade_events_csv_file and trade_events_csv_writer remain None from __init__
        logger.info("Trade events CSV collection DISABLED (keeping market data + trader trades only)")

        # Initialize trader collectors
        if self.track_traders:
            for name, wallet in TRACKED_TRADERS.items():
                collector = TraderCollector(wallet, name)
                self.trader_collectors.append(collector)
                logger.info(f"Tracking trader: {name} ({wallet[:10]}...)")

            trades_csv_path = self.output_dir / f"trader_trades_{self.asset}_{timestamp_str}.csv"
            self.trades_csv_file = open(trades_csv_path, "w", newline="")
            trades_fieldnames = [
                "timestamp", "datetime_utc", "trader", "slug", "asset", "timeframe",
                "side", "outcome", "price", "size", "usdc_size", "tx_hash"
            ]
            self.trades_csv_writer = csv.DictWriter(self.trades_csv_file, fieldnames=trades_fieldnames)
            self.trades_csv_writer.writeheader()
            logger.info(f"Saving trader trades to: {trades_csv_path}")

        self._running = True
        return True

    def stop(self):
        """Stop all collectors"""
        self._running = False

        self.binance.stop()
        self.coinbase.stop()

        # Stop all market collectors
        for tf, data in self.markets.items():
            if data.get("collector"):
                try:
                    data["collector"].stop()
                except:
                    pass

        if self.csv_file:
            self.csv_file.close()

        if self.trades_csv_file:
            self.trades_csv_file.close()

        if self.trade_events_csv_file:
            self.trade_events_csv_file.close()

        total_trader_trades = sum(len(tc.trades) for tc in self.trader_collectors)
        logger.info(f"Data collection stopped. Collected {len(self.ticks)} ticks, "
                     f"{self._trade_event_count} trade events, {total_trader_trades} trader trades.")

    def collect_tick(self) -> Optional[MultiTimeframeTick]:
        """Collect a single market tick with all timeframes"""
        now = time.time()
        now_ts = int(now)

        # ----- 5m: boundary refresh + pre-sub (existing fast path) -----
        current_5m_ts = (now_ts // 300) * 300
        next_5m_ts = current_5m_ts + 300
        secs_until_next = next_5m_ts - now_ts
        m5_market = self.markets.get("5m")

        if not m5_market or m5_market.get("window_ts") != current_5m_ts:
            # New 5-min window — refresh immediately to capture from second 0
            self.refresh_markets()
        elif secs_until_next <= 10 and self._pre_sub.get("5m", {}).get("window_ts") != next_5m_ts:
            # Pre-subscribe to next window 10s before it starts
            try:
                next_markets = get_active_markets(self.asset, ["5m"])
                for mi in next_markets:
                    if mi.window_ts == next_5m_ts:
                        collector = PolymarketCollector(mi.up_token_id, mi.down_token_id)
                        collector.start()
                        self._pre_sub["5m"] = {
                            "collector": collector, "info": mi,
                            "window_ts": mi.window_ts,
                        }
                        logger.info(f"[5m] Pre-subscribed to next window: {mi.slug}")
                        break
            except Exception as e:
                logger.debug(f"5m pre-sub failed (ok): {e}")
        elif now - self._last_market_refresh > 30:
            # Fallback: still refresh every 30s for other timeframes
            self.refresh_markets()

        # ----- 15m: boundary refresh + pre-sub (independent of 5m) -----
        if "15m" in self.timeframes:
            current_15m_ts = (now_ts // 900) * 900
            next_15m_ts = current_15m_ts + 900
            secs_until_15 = next_15m_ts - now_ts
            m15_market = self.markets.get("15m")
            if m15_market and m15_market.get("window_ts") != current_15m_ts:
                # 15m boundary crossed — fast-path refresh (5m branch above
                # may not have triggered if its own boundary didn't coincide).
                self.refresh_markets()
            elif (m15_market and 0 < secs_until_15 <= 30
                  and self._pre_sub.get("15m", {}).get("window_ts") != next_15m_ts):
                try:
                    next_markets = get_active_markets(self.asset, ["15m"])
                    for mi in next_markets:
                        if mi.window_ts == next_15m_ts:
                            collector = PolymarketCollector(mi.up_token_id, mi.down_token_id)
                            collector.start()
                            self._pre_sub["15m"] = {
                                "collector": collector, "info": mi,
                                "window_ts": mi.window_ts,
                            }
                            logger.info(f"[15m] Pre-subscribed to next window: {mi.slug}")
                            break
                except Exception as e:
                    logger.debug(f"15m pre-sub failed (ok): {e}")

        # ----- 1h: boundary refresh + pre-sub (tag-based discovery) -----
        if "1h" in self.timeframes:
            h1_market = self.markets.get("1h")
            h1_info = h1_market.get("info") if h1_market else None
            if h1_info:
                h1_secs_left = h1_info.end_time.timestamp() - now
                next_h1_window_ts = h1_info.window_ts + 3600
                if h1_secs_left <= 0:
                    # Active 1h window ended — refresh to swap in next market.
                    self.refresh_markets()
                elif (h1_secs_left <= 60
                      and self._pre_sub.get("1h", {}).get("window_ts") != next_h1_window_ts):
                    try:
                        next_mi = _find_tagged_market_by_window_ts(
                            asset=self.asset,
                            tag="1H",
                            timeframe="1h",
                            interval_seconds=3600,
                            title_pattern="up or down",
                            target_window_ts=next_h1_window_ts,
                        )
                        if next_mi:
                            collector = PolymarketCollector(
                                next_mi.up_token_id, next_mi.down_token_id)
                            collector.start()
                            self._pre_sub["1h"] = {
                                "collector": collector, "info": next_mi,
                                "window_ts": next_mi.window_ts,
                            }
                            logger.info(f"[1h] Pre-subscribed to next window: {next_mi.slug}")
                    except Exception as e:
                        logger.debug(f"1h pre-sub failed (ok): {e}")

        # Get spot prices
        binance_btc = self.binance.price
        coinbase_btc = self.coinbase.price
        prices = [p for p in [binance_btc, coinbase_btc] if p]
        avg_btc = sum(prices) / len(prices) if prices else None

        # Create tick
        tick = MultiTimeframeTick(
            timestamp=now,
            datetime_utc=datetime.fromtimestamp(now, tz=timezone.utc).isoformat(),
            binance_btc=binance_btc,
            coinbase_btc=coinbase_btc,
            avg_btc=avg_btc,
        )

        # Always set 5m/15m window_ts and mins_left even before market discovery
        # This ensures Binance BTC data is associated with the correct window from second 0
        now_ts = int(now)
        current_5m_ts = (now_ts // 300) * 300
        current_15m_ts = (now_ts // 900) * 900
        tick.m5_window_ts = current_5m_ts
        tick.m5_mins_left = round(max(0, (current_5m_ts + 300 - now) / 60), 2)
        tick.m15_window_ts = current_15m_ts
        tick.m15_mins_left = round(max(0, (current_15m_ts + 900 - now) / 60), 2)

        # Collect data for each timeframe
        for tf, data in self.markets.items():
            collector = data.get("collector")
            info = data.get("info")
            window_start_price = data.get("window_start_price")

            if not collector or not info:
                continue

            # Fetch orderbooks via REST for reliability
            if now - getattr(collector, '_last_rest_fetch', 0) > 1.0:
                collector.refresh_orderbooks_rest()
                collector._last_rest_fetch = now

            up_bid, up_ask, _, _ = collector.get_up_book()
            down_bid, down_ask, _, _ = collector.get_down_book()

            # Calculate fair value
            fv_up = None
            fv_down = None
            if avg_btc and window_start_price and info.mins_left > 0:
                fv_up = self.fv_model.calculate_fair_value(
                    avg_btc, window_start_price, info.mins_left, is_above_strike=True
                )
                fv_down = 1.0 - fv_up

            # Update mins_left in real-time
            mins_left = (info.end_time - datetime.now(timezone.utc)).total_seconds() / 60
            mins_left = max(0, mins_left)

            # Set fields based on timeframe
            if tf == "5m":
                tick.m5_slug = info.slug
                tick.m5_window_ts = info.window_ts
                tick.m5_window_start_price = window_start_price
                tick.m5_mins_left = round(mins_left, 2)
                tick.m5_up_bid = up_bid
                tick.m5_up_ask = up_ask
                tick.m5_down_bid = down_bid
                tick.m5_down_ask = down_ask
                tick.m5_fv_up = round(fv_up, 4) if fv_up else None
                tick.m5_fv_down = round(fv_down, 4) if fv_down else None
                if collector.up_bids:
                    tick.m5_up_depth_bids = json.dumps([[p, s] for p, s in collector.up_bids])
                if collector.up_asks:
                    tick.m5_up_depth_asks = json.dumps([[p, s] for p, s in collector.up_asks])
                if collector.down_bids:
                    tick.m5_down_depth_bids = json.dumps([[p, s] for p, s in collector.down_bids])
                if collector.down_asks:
                    tick.m5_down_depth_asks = json.dumps([[p, s] for p, s in collector.down_asks])
            elif tf == "15m":
                tick.m15_slug = info.slug
                tick.m15_window_ts = info.window_ts
                tick.m15_window_start_price = window_start_price
                tick.m15_mins_left = round(mins_left, 2)
                tick.m15_up_bid = up_bid
                tick.m15_up_ask = up_ask
                tick.m15_down_bid = down_bid
                tick.m15_down_ask = down_ask
                tick.m15_fv_up = round(fv_up, 4) if fv_up else None
                tick.m15_fv_down = round(fv_down, 4) if fv_down else None
                # v21: Store full orderbook depth as JSON (all levels)
                if collector.up_bids:
                    tick.m15_up_depth_bids = json.dumps([[p, s] for p, s in collector.up_bids])
                if collector.up_asks:
                    tick.m15_up_depth_asks = json.dumps([[p, s] for p, s in collector.up_asks])
                if collector.down_bids:
                    tick.m15_down_depth_bids = json.dumps([[p, s] for p, s in collector.down_bids])
                if collector.down_asks:
                    tick.m15_down_depth_asks = json.dumps([[p, s] for p, s in collector.down_asks])
            elif tf == "1h":
                tick.h1_slug = info.slug
                tick.h1_window_ts = info.window_ts
                tick.h1_window_start_price = window_start_price
                tick.h1_mins_left = round(mins_left, 2)
                tick.h1_up_bid = up_bid
                tick.h1_up_ask = up_ask
                tick.h1_down_bid = down_bid
                tick.h1_down_ask = down_ask
                tick.h1_fv_up = round(fv_up, 4) if fv_up else None
                tick.h1_fv_down = round(fv_down, 4) if fv_down else None
                if collector.up_bids:
                    tick.h1_up_depth_bids = json.dumps([[p, s] for p, s in collector.up_bids])
                if collector.up_asks:
                    tick.h1_up_depth_asks = json.dumps([[p, s] for p, s in collector.up_asks])
                if collector.down_bids:
                    tick.h1_down_depth_bids = json.dumps([[p, s] for p, s in collector.down_bids])
                if collector.down_asks:
                    tick.h1_down_depth_asks = json.dumps([[p, s] for p, s in collector.down_asks])
            elif tf == "1d":
                tick.d1_slug = info.slug
                tick.d1_window_ts = info.window_ts
                tick.d1_window_start_price = window_start_price
                tick.d1_mins_left = round(mins_left, 2)
                tick.d1_up_bid = up_bid
                tick.d1_up_ask = up_ask
                tick.d1_down_bid = down_bid
                tick.d1_down_ask = down_ask
                tick.d1_fv_up = round(fv_up, 4) if fv_up else None
                tick.d1_fv_down = round(fv_down, 4) if fv_down else None

        # v20: Drain trade events from all collectors and write to CSV
        self._flush_trade_events()

        return tick

    def _flush_trade_events(self):
        """Drain trade events from all market collectors and write to CSV."""
        if not self.trade_events_csv_writer:
            return
        for tf, data in self.markets.items():
            collector = data.get("collector")
            info = data.get("info")
            if not collector:
                continue
            events = collector.drain_trade_events()
            for ev in events:
                ev["datetime_utc"] = datetime.fromtimestamp(ev["timestamp"], tz=timezone.utc).isoformat()
                ev["window_ts"] = info.window_ts if info else ""
                self.trade_events_csv_writer.writerow(ev)
                self._trade_event_count += 1
            if events:
                self.trade_events_csv_file.flush()

    def write_tick(self, tick: MultiTimeframeTick):
        """Write tick to CSV"""
        if self.csv_writer:
            self.csv_writer.writerow(asdict(tick))
            self.csv_file.flush()
        self.ticks.append(tick)

    def collect_trader_trades(self):
        """Poll trader activity and write new trades to CSV"""
        for collector in self.trader_collectors:
            # Poll every 5 seconds
            if time.time() - collector.last_fetch < 5:
                continue

            new_trades = collector.fetch_recent_trades(limit=50)

            for trade in new_trades:
                if self.trades_csv_writer:
                    self.trades_csv_writer.writerow(asdict(trade))
                    self.trades_csv_file.flush()

                # Log trades
                logger.info(
                    f"[{trade.trader}] [{trade.timeframe}] {trade.side} {trade.outcome} @ {trade.price:.2f} | "
                    f"${trade.usdc_size:.2f} | {trade.slug}"
                )

    def run(self, duration_minutes: Optional[int] = None, num_windows: Optional[int] = None, interval_ms: int = 500, max_size_gb: Optional[float] = None):
        """
        Run data collection.

        Args:
            duration_minutes: How long to collect (minutes)
            num_windows: How many 15-min windows to collect
            interval_ms: Sampling interval in milliseconds
            max_size_gb: Stop when CSV file reaches this size in GB
        """
        if not self.start():
            return

        # Calculate end time
        if duration_minutes:
            end_time = time.time() + (duration_minutes * 60)
        elif num_windows:
            end_time = time.time() + (num_windows * 15 * 60)
        else:
            end_time = None  # Run forever

        # Max file size in bytes
        max_size_bytes = int(max_size_gb * 1024 * 1024 * 1024) if max_size_gb else None

        interval_sec = interval_ms / 1000
        tick_count = 0
        last_m15_window = None
        windows_completed = 0

        logger.info(f"Starting data collection (interval: {interval_ms}ms)")
        logger.info("-" * 60)

        try:
            while self._running:
                tick = self.collect_tick()

                if tick:
                    self.write_tick(tick)
                    tick_count += 1

                    # Track 15m window changes
                    if tick.m15_window_ts != last_m15_window:
                        if last_m15_window is not None:
                            windows_completed += 1
                        last_m15_window = tick.m15_window_ts

                    # Log progress every 30 seconds
                    if tick_count % int(30 / interval_sec) == 0:
                        spot_str = f"${tick.avg_btc:,.2f}" if tick.avg_btc else "N/A"
                        logger.info(f"Tick #{tick_count} | {self.asset}: {spot_str}")

                        # Log each timeframe
                        if (tick.m5_up_bid and tick.m5_up_ask and tick.m5_down_bid
                                and tick.m5_down_ask and tick.m5_fv_up):
                            logger.info(f"  [5m]  FV={tick.m5_fv_up:.3f} | UP: {tick.m5_up_bid:.3f}/{tick.m5_up_ask:.3f} | "
                                       f"DOWN: {tick.m5_down_bid:.3f}/{tick.m5_down_ask:.3f} | mins_left={tick.m5_mins_left:.1f}")
                        elif tick.m5_slug:
                            logger.info(f"  [5m]  Waiting for orderbook data...")

                        if (tick.m15_up_bid and tick.m15_up_ask and tick.m15_down_bid
                                and tick.m15_down_ask and tick.m15_fv_up):
                            logger.info(f"  [15m] FV={tick.m15_fv_up:.3f} | UP: {tick.m15_up_bid:.3f}/{tick.m15_up_ask:.3f} | "
                                       f"DOWN: {tick.m15_down_bid:.3f}/{tick.m15_down_ask:.3f} | mins_left={tick.m15_mins_left:.1f}")
                        else:
                            logger.info(f"  [15m] Waiting for orderbook data...")

                        if (tick.h1_up_bid and tick.h1_up_ask and tick.h1_down_bid
                                and tick.h1_down_ask and tick.h1_fv_up):
                            logger.info(f"  [1h]  FV={tick.h1_fv_up:.3f} | UP: {tick.h1_up_bid:.3f}/{tick.h1_up_ask:.3f} | "
                                       f"DOWN: {tick.h1_down_bid:.3f}/{tick.h1_down_ask:.3f} | mins_left={tick.h1_mins_left:.1f}")
                        elif tick.h1_slug:
                            logger.info(f"  [1h]  Waiting for orderbook data... ({tick.h1_slug[:40]})")

                        if (tick.d1_up_bid and tick.d1_up_ask and tick.d1_down_bid
                                and tick.d1_down_ask and tick.d1_fv_up):
                            logger.info(f"  [1d]  FV={tick.d1_fv_up:.3f} | UP: {tick.d1_up_bid:.3f}/{tick.d1_up_ask:.3f} | "
                                       f"DOWN: {tick.d1_down_bid:.3f}/{tick.d1_down_ask:.3f} | mins_left={tick.d1_mins_left:.1f}")
                        elif tick.d1_slug:
                            logger.info(f"  [1d]  Waiting for orderbook data... ({tick.d1_slug[:40]})")

                        # v20: Show trade event count
                        if self._trade_event_count > 0:
                            logger.info(f"  Trade events (last_trade_price): {self._trade_event_count}")

                        # Show trader trade count
                        if self.track_traders:
                            total_trades = sum(len(tc.trades) for tc in self.trader_collectors)
                            logger.info(f"  Trader trades collected: {total_trades}")

                # Collect trader activity
                if self.track_traders:
                    self.collect_trader_trades()

                # Check end conditions
                if end_time and time.time() >= end_time:
                    logger.info("Duration reached, stopping...")
                    break

                if num_windows and windows_completed >= num_windows:
                    logger.info(f"Completed {num_windows} windows, stopping...")
                    break

                # Check file size
                if max_size_bytes and self.csv_file:
                    current_size = self.csv_file.tell()
                    if current_size >= max_size_bytes:
                        size_gb = current_size / (1024 * 1024 * 1024)
                        logger.info(f"File size limit reached ({size_gb:.2f} GB), stopping...")
                        break

                time.sleep(interval_sec)

        except KeyboardInterrupt:
            logger.info("Interrupted by user")
        finally:
            self.stop()


# ============================================================================
# Main
# ============================================================================

def main():
    parser = argparse.ArgumentParser(description="Collect market data for backtesting")
    parser.add_argument("--duration", type=int, help="Collection duration in minutes")
    parser.add_argument("--windows", type=int, help="Number of 15-min windows to collect")
    parser.add_argument("--interval", type=int, default=500, help="Sampling interval in ms (default: 500)")
    parser.add_argument("--output", type=str, default="data", help="Output directory (default: data)")
    parser.add_argument("--max-size", type=float, help="Stop when file reaches this size in GB (e.g., 3.0)")
    parser.add_argument("--no-traders", action="store_true", help="Disable trader tracking")
    parser.add_argument("--asset", type=str, default="BTC", help="Asset to track (default: BTC)")
    parser.add_argument("--timeframes", type=str, default="5m,15m,1h,1d",
                        help="Comma-separated timeframes: 5m,15m,1h,1d (default: all)")

    args = parser.parse_args()

    if not args.duration and not args.windows and not args.max_size:
        print("Multi-Timeframe Data Collector")
        print("="*50)
        print("Please specify --duration, --windows, or --max-size")
        print("")
        print("Examples:")
        print("  python data_collector.py --duration 60              # Collect for 60 minutes")
        print("  python data_collector.py --duration 7200            # Collect for 5 days")
        print("  python data_collector.py --windows 4                # Collect 4 x 15-min windows")
        print("  python data_collector.py --max-size 3.0             # Collect until 3GB")
        print("")
        print("Options:")
        print("  --asset BTC              # Asset to track (default: BTC)")
        print("  --timeframes 5m,15m,1h,1d  # Timeframes to collect (default: all)")
        print("  --no-traders             # Disable 0x8dxd trade tracking")
        print("  --interval 500           # Sampling interval in ms")
        sys.exit(1)

    # Parse timeframes
    timeframes = [tf.strip() for tf in args.timeframes.split(",")]
    valid_tfs = ["5m", "15m", "1h", "1d"]
    timeframes = [tf for tf in timeframes if tf in valid_tfs]

    if not timeframes:
        print(f"Invalid timeframes. Valid options: {valid_tfs}")
        sys.exit(1)

    collector = DataCollector(
        output_dir=args.output,
        track_traders=not args.no_traders,
        asset=args.asset,
        timeframes=timeframes
    )

    # Handle Ctrl+C gracefully
    def signal_handler(sig, frame):
        logger.info("Shutting down...")
        collector.stop()
        sys.exit(0)

    signal.signal(signal.SIGINT, signal_handler)

    collector.run(
        duration_minutes=args.duration,
        num_windows=args.windows,
        interval_ms=args.interval,
        max_size_gb=args.max_size
    )


if __name__ == "__main__":
    main()
