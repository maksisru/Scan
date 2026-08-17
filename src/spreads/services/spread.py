from ..models import Arbitrage, BestPrice, ExchangePrice
from ..utils import to_decimal_str


def compute_spreads(prices: list[ExchangePrice]) -> tuple[Arbitrage, dict[str, str]]:
    # Only positive executable BBO quotes may participate in arbitrage.  A
    # venue can still be returned by /v1/prices for diagnostics, but a 0 bid
    # or ask must never become the best price or distort pairwise spreads.
    valid = []
    for p in prices:
        try:
            bid = float(p.bid or "0")
            ask = float(p.ask or "0")
            if bid > 0 and ask > 0 and ask >= bid:
                valid.append(p)
        except (TypeError, ValueError):
            continue

    if len(valid) < 2:
        return (
            Arbitrage(
                best_bid=BestPrice(exchange="", price="0"),
                best_ask=BestPrice(exchange="", price="0"),
                spread_pct=0.0,
                net_spread_pct=0.0,
                direction="No arbitrage",
            ),
            {},
        )

    # Pairwise spread is the best executable cross-exchange edge for the two
    # venues, expressed as a percentage. Positive means an actual buy-low /
    # sell-high opportunity; negative means no executable cross-arbitrage.
    by_ex: dict[str, ExchangePrice] = {p.exchange: p for p in valid}
    ex_names = sorted(by_ex.keys())
    pairwise: dict[str, str] = {}
    for i in range(len(ex_names)):
        for j in range(i + 1, len(ex_names)):
            a, b = ex_names[i], ex_names[j]
            pa, pb = by_ex[a], by_ex[b]
            a_ask = float(pa.ask)
            a_bid = float(pa.bid)
            b_ask = float(pb.ask)
            b_bid = float(pb.bid)
            ab = (b_bid - a_ask) / a_ask * 100.0
            ba = (a_bid - b_ask) / b_ask * 100.0
            pairwise[f"{a}_{b}"] = to_decimal_str(str(round(max(ab, ba), 4)))

    # Find the globally best executable direction across different venues.
    best_edge = None
    for i in range(len(valid)):
        for j in range(i + 1, len(valid)):
            a, b = valid[i], valid[j]
            a_ask, a_bid = float(a.ask), float(a.bid)
            b_ask, b_bid = float(b.ask), float(b.bid)

            edge_ab = (b_bid - a_ask) / a_ask * 100.0
            if best_edge is None or edge_ab > best_edge[0]:
                best_edge = (edge_ab, a, b)  # LONG a / SHORT b

            edge_ba = (a_bid - b_ask) / b_ask * 100.0
            if edge_ba > (best_edge[0] if best_edge else float("-inf")):
                best_edge = (edge_ba, b, a)  # LONG b / SHORT a

    assert best_edge is not None
    spread_pct, long_price, short_price = best_edge
    spread_pct = round(spread_pct, 4)

    # Funding adjustment follows the actual direction: the short venue's
    # funding minus the long venue's funding.
    funding_short = float(short_price.funding_rate or "0")
    funding_long = float(long_price.funding_rate or "0")
    net_spread_pct = round(spread_pct + (funding_short - funding_long) * 100, 4)

    if spread_pct > 0:
        direction = (
            f"LONG on {long_price.exchange} @ {long_price.ask}, "
            f"SHORT on {short_price.exchange} @ {short_price.bid}"
        )
    else:
        direction = "No arbitrage"

    arbitrage = Arbitrage(
        best_bid=BestPrice(exchange=short_price.exchange, price=short_price.bid),
        best_ask=BestPrice(exchange=long_price.exchange, price=long_price.ask),
        spread_pct=spread_pct if spread_pct > 0 else 0.0,
        net_spread_pct=net_spread_pct if spread_pct > 0 else 0.0,
        direction=direction,
    )
    return arbitrage, pairwise
