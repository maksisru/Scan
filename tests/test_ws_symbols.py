import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).parents[1] / "src"))

from spreads.exchanges.base import to_canonical_symbol, to_exchange_symbol
from spreads.exchanges.ws_feeds import BingXWSFeed, MexcWSFeed, KucoinWSFeed


def test_exchange_symbol_roundtrip():
    assert to_exchange_symbol("BTCUSDT", "mexc") == "BTC_USDT"
    assert to_exchange_symbol("BTCUSDT", "bingx") == "BTC-USDT"
    assert to_exchange_symbol("BTCUSDT", "kucoin") == "XBTUSDTM"
    assert to_exchange_symbol("BTCUSDT", "gate") == "BTC_USDT"
    assert to_canonical_symbol("BTC_USDT") == "BTCUSDT"
    assert to_canonical_symbol("BTC-USDT") == "BTCUSDT"
    assert to_canonical_symbol("XBTUSDTM") == "BTCUSDT"


def test_mexc_parser_uses_native_symbol_and_bbo():
    f = MexcWSFeed(["BTCUSDT"])
    f._handle('{"channel":"push.ticker","data":{"symbol":"BTC_USDT","lastPrice":100,"bid1":99.5,"ask1":100.5,"fairPrice":100.1,"fundingRate":0.001}}')
    p = f.get_prices()["BTCUSDT"]
    assert p.bid == "99.5"
    assert p.ask == "100.5"
    assert p.funding == "0.001"


def test_bingx_depth_parser_canonicalizes_dash_symbol():
    f = BingXWSFeed(["BTCUSDT"])
    f._handle('{"dataType":"BTC-USDT@depth5","data":{"bids":[[99.5,"1"]],"asks":[[100.5,"2"]]}}')
    p = f.get_prices()["BTCUSDT"]
    assert p.bid == "99.5"
    assert p.ask == "100.5"


def test_kucoin_ticker_v2_parser_canonicalizes_xbt():
    f = KucoinWSFeed(["BTCUSDT"])
    f._handle('{"type":"message","subject":"tickerV2","data":{"symbol":"XBTUSDTM","bestBidPrice":"99.5","bestAskPrice":"100.5"}}')
    p = f.get_prices()["BTCUSDT"]
    assert p.bid == "99.5"
    assert p.ask == "100.5"


def test_bybit_partial_ticker_does_not_zero_existing_bid_ask():
    from spreads.exchanges.ws_feeds import BybitWSFeed

    f = BybitWSFeed(["BTCUSDT"])
    f._handle('{"topic":"tickers.BTCUSDT","data":{"symbol":"BTCUSDT","bid1Price":"64016.8","ask1Price":"64016.9","lastPrice":"64016.85"}}', None)
    f._handle('{"topic":"tickers.BTCUSDT","data":{"symbol":"BTCUSDT","ask1Price":"64017.0"}}', None)
    p = f.get_prices()["BTCUSDT"]
    assert p.bid == "64016.8"
    assert p.ask == "64017.0"


def test_pairwise_spreads_are_executable_percentages():
    from spreads.models import ExchangePrice
    from spreads.services.spread import compute_spreads

    prices = [
        ExchangePrice(exchange="mexc", bid="64016.8", ask="64016.9", last="64016.9", mark="64017.3"),
        ExchangePrice(exchange="bingx", bid="64045.03", ask="64056.89", last="64050.96", mark="64050.96"),
        ExchangePrice(exchange="bybit", bid="0", ask="64018.9", last="0", mark="0"),
    ]
    arb, pairwise = compute_spreads(prices)
    assert float(pairwise["bingx_mexc"]) > 0.04
    assert float(pairwise["bingx_mexc"]) < 0.05
    assert arb.best_bid.exchange == "bingx"
    assert arb.best_ask.exchange == "mexc"
    assert 0.04 < arb.spread_pct < 0.05
