# data_btc collector (legacy 100 ms CSV grid)

The collector that produced the historical `market_data_BTC_*.csv` dataset — the
57-column fixed-grid archive (BTC spot from Binance/Coinbase + Polymarket m5/m15/h1
up/down quotes with aggregate depth + fair-value columns) that the bulk of the
backtests/analyses were built on. Superseded for m15 by the event-driven full-depth
`recorder_v2` stack (repo root), but kept here for provenance and because it is the
only collector that covered the m5 and h1 timeframes.

Layout preserved exactly as deployed (`python3 -m tools.data_collector` from this
folder). `core/fair_value.py` is its one internal dependency (pure math model).
Read-only public feeds; no credentials, no order placement.

Production invocation (docker, as run on the AWS box):
```
python3 -m tools.data_collector --asset BTC --timeframes 5m,15m,1h --no-traders \
        --max-size 3.0 --interval 100
```
- `--interval 100` = 100 ms sampling grid (default 500)
- one CSV per UTC day, ~2.4-2.8 GB/day at 100 ms

Provenance (sha256 of the deployed files):
e5df96694668b023c10bfc76f7e9c21d36069846117f91511e90e38c68fd8dcc    tools/data_collector.py
73c5a8f87ae8b832162f4f6546dc5a7361f4183af3bb1f8b06dccd7397fd2068    core/fair_value.py
