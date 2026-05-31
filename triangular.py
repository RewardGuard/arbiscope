"""Arbitraje TRIANGULAR intra-exchange (mismo pipeline NETO y honesto).

Mientras el arbitraje ESPACIAL (engine.py) cruza el mismo par entre dos venues,
el TRIANGULAR explota un desajuste entre TRES pares DENTRO de un único exchange:

    BTC/USDT , ETH/USDT , ETH/BTC

Se recorre un ciclo que empieza y termina en USDT, de modo que un beneficio se
mide directamente en USDT sobre el mismo venue. Dos direcciones:

    fwd:  USDT --compra BTC--> BTC --compra ETH--> ETH --vende ETH--> USDT
    bwd:  USDT --compra ETH--> ETH --vende ETH x BTC--> BTC --vende BTC--> USDT

Ventaja honesta frente al espacial: el ciclo es AUTOCONTENIDO en un venue, así
que NO hay transferencia on-chain ni coste de rebalanceo. Pero sigue pagando
comisión taker en CADA una de las 3 piernas (≈0.30% round-trip con 0.10%/pierna)
y slippage por profundidad en cada libro. El neto = bruto − slippage − fees, y
solo es EJECUTABLE si neto > umbral. Igual que en el espacial, con fees reales y
mercados eficientes casi todos los ciclos son negativos: esa es la tesis.

Descomposición de costes (todo en USDT, sobre el MISMO ciclo y cantidades):

    end_top    = ciclo a precios top-of-book, SIN fees      -> bruto
    end_eff    = ciclo a precios EFECTIVOS (camina libro), SIN fees
    end_eff_f  = ciclo a precios efectivos, CON fees por pierna -> neto

    slippage = end_top  − end_eff      (impacto de profundidad, >= 0)
    fees     = end_eff  − end_eff_f    (comisión de las 3 piernas, >= 0)
    neto     = end_eff_f − N           (beneficio real en USDT)
"""

from __future__ import annotations

import time
from dataclasses import dataclass, asdict
from typing import Dict, List, Optional

from config import Config
from state import BookTop
from engine import walk_book


# Símbolos del ciclo triangular (claves canónicas usadas por el estado y los WS).
SYM_BTC_USDT = "BTC/USDT"
SYM_ETH_USDT = "ETH/USDT"
SYM_ETH_BTC = "ETH/BTC"
TRIANGLE_SYMBOLS = (SYM_BTC_USDT, SYM_ETH_USDT, SYM_ETH_BTC)


# --------------------------------------------------------------------------- #
# Estado multi-símbolo (separado del MarketState BTC/USDT espacial).          #
# --------------------------------------------------------------------------- #
class MultiBookState:
    """Top-of-book por ``(exchange, símbolo)`` para el ciclo triangular.

    Vive en memoria del proceso, en paralelo al ``MarketState`` que alimenta la
    detección espacial. Lo escriben los MISMOS clientes WebSocket, que ahora se
    suscriben también a ETH/USDT y ETH/BTC. No fabrica datos: solo guarda lo que
    llega de los streams públicos.
    """

    def __init__(self, exchanges, symbols=TRIANGLE_SYMBOLS) -> None:
        self.symbols = tuple(symbols)
        self._books: Dict[str, Dict[str, BookTop]] = {
            ex: {s: BookTop() for s in self.symbols} for ex in exchanges
        }

    def update_quote(self, exchange: str, symbol: str, bid: float, ask: float,
                     bid_qty: float, ask_qty: float,
                     ts: Optional[float] = None) -> None:
        b = self._books[exchange][symbol]
        b.bid = bid
        b.ask = ask
        b.bid_qty = bid_qty
        b.ask_qty = ask_qty
        b.ts = ts if ts is not None else time.time()
        b.connected = True

    def set_connected(self, exchange: str, connected: bool, status: str) -> None:
        for s in self.symbols:
            b = self._books[exchange][s]
            b.connected = connected
            b.last_status = status

    def get(self, exchange: str, symbol: str) -> BookTop:
        return self._books[exchange][symbol]

    def fresh_triangle(self, exchange: str, now: float,
                       stale_after: float) -> Optional[Dict[str, BookTop]]:
        """Devuelve los 3 libros del venue solo si los TRES están frescos."""
        books = self._books[exchange]
        if all(books[s].is_fresh(now, stale_after) for s in self.symbols):
            return books
        return None

    def snapshot(self) -> Dict[str, Dict[str, dict]]:
        return {ex: {s: asdict(b) for s, b in d.items()}
                for ex, d in self._books.items()}


# --------------------------------------------------------------------------- #
# Oportunidad triangular                                                       #
# --------------------------------------------------------------------------- #
@dataclass
class TriangularOpportunity:
    ts: float
    exchange: str
    direction: str               # "USDT→BTC→ETH→USDT" o "USDT→ETH→BTC→USDT"
    legs: List[str]              # descripción legible por pierna
    notional_usdt: float
    gross_profit: float
    gross_pct: float
    fees_total: float
    slippage_cost: float
    rebalance_cost: float        # SIEMPRE 0: ciclo autocontenido (sin on-chain)
    net_profit: float
    net_pct: float
    executable: bool
    reason: str
    priority: float              # = net_profit (ranking junto al espacial)

    def to_dict(self) -> dict:
        return asdict(self)


def _evaluate_direction(exchange: str, books: Dict[str, BookTop], direction: str,
                        cfg: Config, now: float) -> Optional[TriangularOpportunity]:
    """Evalúa una dirección del ciclo. Devuelve None si los precios no son válidos."""
    btc = books[SYM_BTC_USDT]
    eth_u = books[SYM_ETH_USDT]
    eth_b = books[SYM_ETH_BTC]

    f = cfg.taker_fees[exchange]
    impact = cfg.slippage_impact_pct_per_btc
    N = cfg.max_exposicion_pct * cfg.capital_inicial_usdt  # notional objetivo (USDT)
    if N <= 0:
        return None

    if direction == "fwd":
        # USDT -> BTC (compra) -> ETH (compra con BTC) -> USDT (vende ETH)
        if btc.ask <= 0 or eth_b.ask <= 0 or eth_u.bid <= 0:
            return None
        qty_btc = N / btc.ask                 # cantidades nominales (precio top)
        qty_eth = qty_btc / eth_b.ask
        avg_btc, _ = walk_book(btc.ask, btc.ask_qty, qty_btc, "buy", impact)
        avg_eb, _ = walk_book(eth_b.ask, eth_b.ask_qty, qty_eth, "buy", impact)
        avg_eu, _ = walk_book(eth_u.bid, eth_u.bid_qty, qty_eth, "sell", impact)

        end_top = N * (1.0 / btc.ask) * (1.0 / eth_b.ask) * eth_u.bid
        end_eff = N * (1.0 / avg_btc) * (1.0 / avg_eb) * avg_eu
        end_eff_f = N * (1.0 / avg_btc) * (1.0 - f) * (1.0 / avg_eb) * (1.0 - f) \
            * avg_eu * (1.0 - f)
        dir_label = "USDT→BTC→ETH→USDT"
        legs = [
            f"compra BTC @ {avg_btc:.2f}",
            f"compra ETH @ {avg_eb:.6f} BTC",
            f"vende ETH @ {avg_eu:.2f}",
        ]
    elif direction == "bwd":
        # USDT -> ETH (compra) -> BTC (vende ETH por BTC) -> USDT (vende BTC)
        if eth_u.ask <= 0 or eth_b.bid <= 0 or btc.bid <= 0:
            return None
        qty_eth = N / eth_u.ask
        qty_btc = qty_eth * eth_b.bid
        avg_eu, _ = walk_book(eth_u.ask, eth_u.ask_qty, qty_eth, "buy", impact)
        avg_eb, _ = walk_book(eth_b.bid, eth_b.bid_qty, qty_eth, "sell", impact)
        avg_btc, _ = walk_book(btc.bid, btc.bid_qty, qty_btc, "sell", impact)

        end_top = N * (1.0 / eth_u.ask) * eth_b.bid * btc.bid
        end_eff = N * (1.0 / avg_eu) * avg_eb * avg_btc
        end_eff_f = N * (1.0 / avg_eu) * (1.0 - f) * avg_eb * (1.0 - f) \
            * avg_btc * (1.0 - f)
        dir_label = "USDT→ETH→BTC→USDT"
        legs = [
            f"compra ETH @ {avg_eu:.2f}",
            f"vende ETH @ {avg_eb:.6f} BTC",
            f"vende BTC @ {avg_btc:.2f}",
        ]
    else:  # pragma: no cover
        raise ValueError(f"dirección inválida: {direction!r}")

    gross_profit = end_top - N
    slippage_cost = max(0.0, end_top - end_eff)
    fees_total = max(0.0, end_eff - end_eff_f)
    net_profit = end_eff_f - N
    gross_pct = gross_profit / N if N > 0 else 0.0
    net_pct = net_profit / N if N > 0 else 0.0

    executable = net_profit > cfg.umbral_profit_neto_usdt
    if executable:
        reason = "ejecutable (neto > umbral)"
    else:
        reason = (
            f"rechazada: neto {net_profit:.4f} <= umbral "
            f"{cfg.umbral_profit_neto_usdt:.2f} | bruto {gross_profit:.4f} "
            f"- slip {slippage_cost:.4f} - fees {fees_total:.4f}"
        )

    return TriangularOpportunity(
        ts=now,
        exchange=exchange,
        direction=dir_label,
        legs=legs,
        notional_usdt=N,
        gross_profit=gross_profit,
        gross_pct=gross_pct,
        fees_total=fees_total,
        slippage_cost=slippage_cost,
        rebalance_cost=0.0,
        net_profit=net_profit,
        net_pct=net_pct,
        executable=executable,
        reason=reason,
        priority=net_profit,
    )


def detect_triangular(multistate: MultiBookState, cfg: Config,
                      now: Optional[float] = None) -> List[TriangularOpportunity]:
    """Detecta ciclos triangulares en cada venue con los 3 libros frescos.

    Degradación elegante: un venue al que le falte cualquiera de los 3 libros
    frescos se omite (no se inventa el precio que falta). Devuelve la lista
    ordenada por (ejecutable, prioridad) descendente, comparable con el espacial.
    """
    now = now if now is not None else time.time()
    opps: List[TriangularOpportunity] = []
    for ex in multistate._books:
        books = multistate.fresh_triangle(ex, now, cfg.stale_after_sec)
        if books is None:
            continue
        for direction in ("fwd", "bwd"):
            o = _evaluate_direction(ex, books, direction, cfg, now)
            if o is not None:
                opps.append(o)
    opps.sort(key=lambda o: (o.executable, o.priority), reverse=True)
    return opps


# --------------------------------------------------------------------------- #
# Auto-test: `python triangular.py`                                           #
# --------------------------------------------------------------------------- #
if __name__ == "__main__":
    from config import CONFIG

    def _venue(ms, ex, btc_bid, btc_ask, ethu_bid, ethu_ask, ethb_bid, ethb_ask):
        ms.update_quote(ex, SYM_BTC_USDT, bid=btc_bid, ask=btc_ask,
                        bid_qty=100.0, ask_qty=100.0)
        ms.update_quote(ex, SYM_ETH_USDT, bid=ethu_bid, ask=ethu_ask,
                        bid_qty=100.0, ask_qty=100.0)
        ms.update_quote(ex, SYM_ETH_BTC, bid=ethb_bid, ask=ethb_ask,
                        bid_qty=1000.0, ask_qty=1000.0)

    print("== Test 1: triángulo en equilibrio (debe RECHAZARSE por fees) ==")
    ms = MultiBookState(("binance",))
    # ETH/BTC justo = (ETH/USDT) / (BTC/USDT) = 3650/73000 = 0.05 -> sin arb.
    _venue(ms, "binance",
           btc_bid=72999.9, btc_ask=73000.1,
           ethu_bid=3649.99, ethu_ask=3650.01,
           ethb_bid=0.049999, ethb_ask=0.050001)
    for o in detect_triangular(ms, CONFIG):
        print(f"  {o.exchange} {o.direction} bruto={o.gross_profit:.4f} "
              f"slip={o.slippage_cost:.4f} fees={o.fees_total:.4f} "
              f"neto={o.net_profit:.4f} exec={o.executable}")

    print("\n== Test 2: dislocación de ETH/BTC (fwd debe ser EJECUTABLE) ==")
    ms2 = MultiBookState(("binance",))
    # ETH/BTC barato (0.0495): comprar ETH con BTC sale a cuenta -> ciclo fwd +.
    _venue(ms2, "binance",
           btc_bid=72999.9, btc_ask=73000.1,
           ethu_bid=3650.00, ethu_ask=3650.10,
           ethb_bid=0.049490, ethb_ask=0.049500)
    for o in detect_triangular(ms2, CONFIG):
        print(f"  {o.exchange} {o.direction} bruto={o.gross_profit:.4f} "
              f"slip={o.slippage_cost:.4f} fees={o.fees_total:.4f} "
              f"neto={o.net_profit:.4f} exec={o.executable} prio={o.priority:.4f}")
        print(f"     piernas: {' | '.join(o.legs)}")
