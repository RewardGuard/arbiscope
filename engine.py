"""Motor de detección y cálculo de rentabilidad NETA.

Este es el corazón honesto del proyecto. Una "oportunidad" existe cuando el ASK
de un exchange está por debajo del BID de otro (libros cruzados). Pero un spread
bruto positivo casi nunca sobrevive a los costes reales:

    neto = bruto
         - comisión taker de la pierna de COMPRA
         - comisión taker de la pierna de VENTA
         - slippage estimado por profundidad del libro
         - coste de rebalanceo prorrateado

Solo marcamos como EJECUTABLE si ``neto > umbral`` (por defecto, > 0). Las
oportunidades rechazadas se conservan (con su motivo y desglose de costes) para
demostrar que el filtrado funciona: en BTC/USDT spot, la inmensa mayoría de los
cruces brutos son negativos tras 0.20% de comisiones round-trip.

Se prioriza por ``neto_esperado`` total, que equivale a (neto por unidad ×
volumen ejecutable): así ganan las oportunidades con beneficio real y volumen,
no las de mayor spread bruto nominal.
"""

from __future__ import annotations

import time
from dataclasses import dataclass, asdict, field
from typing import Dict, List, Optional

from config import Config
from state import MarketState, BookTop
from risk import max_exposure_qty


# --------------------------------------------------------------------------- #
# Modelo de fills / slippage por profundidad (compartido con el simulador).   #
# --------------------------------------------------------------------------- #
def walk_book(best_price: float, top_qty: float, qty: float, side: str,
              impact_pct_per_btc: float) -> tuple:
    """Camina el libro para ejecutar ``qty`` y devuelve (precio_medio, slippage).

    Modelo de profundidad:

    * Hasta ``top_qty`` (el nivel 1 REAL observado): todo al ``best_price``,
      slippage cero.
    * Para el volumen que excede el L1: impacto de precio LINEAL (suposición
      explícita, ya que los canales públicos elegidos exponen sobre todo el top
      del libro). El precio marginal se aleja ``impact_pct_per_btc`` por BTC, de
      modo que el precio medio del tramo excedente es
      ``best_price * (1 ± impact * excess / 2)``.

    ``side='buy'`` camina los asks (el precio SUBE, slippage encarece la compra);
    ``side='sell'`` camina los bids (el precio BAJA, slippage abarata la venta).
    El slippage devuelto es siempre >= 0 (coste en USDT frente a ejecutar todo
    al mejor precio).
    """
    if qty <= 0:
        return best_price, 0.0

    l1 = min(qty, max(top_qty, 0.0))
    excess = max(0.0, qty - l1)

    if side == "buy":
        excess_avg = best_price * (1.0 + impact_pct_per_btc * excess / 2.0)
        total = l1 * best_price + excess * excess_avg
        avg = total / qty
        slippage = total - qty * best_price
    elif side == "sell":
        excess_avg = max(best_price * (1.0 - impact_pct_per_btc * excess / 2.0), 0.0)
        total = l1 * best_price + excess * excess_avg
        avg = total / qty
        slippage = qty * best_price - total
    else:  # pragma: no cover - error de programación
        raise ValueError(f"side inválido: {side!r}")

    return avg, max(slippage, 0.0)


# --------------------------------------------------------------------------- #
# Oportunidad                                                                  #
# --------------------------------------------------------------------------- #
@dataclass
class Opportunity:
    """Una oportunidad evaluada (ejecutable o rechazada) con desglose completo."""

    ts: float
    buy_exchange: str
    sell_exchange: str

    # Mejores precios observados (top-of-book).
    buy_ask: float
    sell_bid: float

    # Cantidades del nivel 1 (necesarias para re-caminar el libro en el simulador
    # cuando el saldo de la wallet obliga a un fill parcial de tamaño distinto).
    buy_ask_qty: float
    sell_bid_qty: float

    # Precios medios efectivos tras caminar el libro.
    avg_buy_price: float
    avg_sell_price: float

    # Volumen y desglose económico (todo en USDT salvo qty en BTC).
    executable_qty: float          # volumen objetivo (limitado por exposición)
    gross_spread: float            # bruto = qty * (sell_bid - buy_ask)
    gross_pct: float               # (sell_bid - buy_ask) / buy_ask
    fee_buy: float
    fee_sell: float
    fees_total: float
    slippage_cost: float
    rebalance_cost: float
    net_profit: float              # neto tras TODOS los costes
    net_pct: float                 # neto / notional de compra

    executable: bool
    reason: str
    priority: float                # = net_profit esperado (ranking)

    def to_dict(self) -> dict:
        return asdict(self)


def evaluate_pair(buy_ex: str, sell_ex: str, bb: BookTop, sb: BookTop,
                  cfg: Config, now: float) -> Opportunity:
    """Evalúa la rentabilidad neta de comprar en ``buy_ex`` y vender en ``sell_ex``."""
    buy_ask = bb.ask
    sell_bid = sb.bid
    mid = (buy_ask + sell_bid) / 2.0

    # Volumen objetivo = límite de exposición por operación (% del capital).
    # La regla vive en risk.max_exposure_qty. El simulador lo recortará además
    # según el saldo real de cada wallet (fill parcial).
    qty = max_exposure_qty(cfg, buy_ask)

    # Caminamos ambos lados del libro para obtener precios medios y slippage.
    avg_buy, buy_slip = walk_book(buy_ask, bb.ask_qty, qty, "buy",
                                  cfg.slippage_impact_pct_per_btc)
    avg_sell, sell_slip = walk_book(sell_bid, sb.bid_qty, qty, "sell",
                                    cfg.slippage_impact_pct_per_btc)

    fee_buy = qty * avg_buy * cfg.taker_fees[buy_ex]
    fee_sell = qty * avg_sell * cfg.taker_fees[sell_ex]
    fees_total = fee_buy + fee_sell
    slippage_cost = buy_slip + sell_slip

    # Rebalanceo PRORRATEADO: cada BTC negociado genera desbalance que
    # eventualmente exige una transferencia on-chain. Coste por BTC =
    # withdrawal_btc / lote, valorado al precio medio.
    rebalance_cost = qty * (cfg.withdrawal_btc / cfg.rebalance_batch_btc) * mid

    gross_spread = qty * (sell_bid - buy_ask)
    net_profit = gross_spread - fees_total - slippage_cost - rebalance_cost

    gross_pct = (sell_bid - buy_ask) / buy_ask if buy_ask > 0 else 0.0
    notional = qty * buy_ask
    net_pct = (net_profit / notional) if notional > 0 else 0.0

    executable = (qty > 0) and (net_profit > cfg.umbral_profit_neto_usdt)

    if qty <= 0:
        reason = "sin volumen ejecutable (exposición/capital = 0)"
    elif executable:
        reason = "ejecutable (neto > umbral)"
    else:
        reason = (
            f"rechazada: neto {net_profit:.2f} <= umbral {cfg.umbral_profit_neto_usdt:.2f} | "
            f"bruto {gross_spread:.2f} - fees {fees_total:.2f} "
            f"- slip {slippage_cost:.2f} - rebal {rebalance_cost:.2f}"
        )

    return Opportunity(
        ts=now,
        buy_exchange=buy_ex,
        sell_exchange=sell_ex,
        buy_ask=buy_ask,
        sell_bid=sell_bid,
        buy_ask_qty=bb.ask_qty,
        sell_bid_qty=sb.bid_qty,
        avg_buy_price=avg_buy,
        avg_sell_price=avg_sell,
        executable_qty=qty,
        gross_spread=gross_spread,
        gross_pct=gross_pct,
        fee_buy=fee_buy,
        fee_sell=fee_sell,
        fees_total=fees_total,
        slippage_cost=slippage_cost,
        rebalance_cost=rebalance_cost,
        net_profit=net_profit,
        net_pct=net_pct,
        executable=executable,
        reason=reason,
        priority=net_profit,
    )


def detect(state: MarketState, cfg: Config, now: Optional[float] = None) -> List[Opportunity]:
    """Detecta oportunidades sobre todos los pares ordenados de exchanges.

    Solo se consideran libros frescos y conectados (degradación elegante si un
    stream se cae o se atasca). Devuelve la lista ordenada por (ejecutable,
    prioridad) descendente, de modo que la mejor candidata real va primero.
    """
    now = now if now is not None else time.time()
    books = state.fresh_books(now, cfg.stale_after_sec)

    opps: List[Opportunity] = []
    exchanges = list(books.keys())
    for buy_ex in exchanges:
        for sell_ex in exchanges:
            if buy_ex == sell_ex:
                continue
            bb, sb = books[buy_ex], books[sell_ex]
            if bb.ask <= 0 or sb.bid <= 0:
                continue
            # Oportunidad = ASK de uno por debajo del BID de otro (libros cruzados).
            if bb.ask < sb.bid:
                opps.append(evaluate_pair(buy_ex, sell_ex, bb, sb, cfg, now))

    opps.sort(key=lambda o: (o.executable, o.priority), reverse=True)
    return opps


def best_cross_spread(state: MarketState, cfg: Config,
                      now: Optional[float] = None) -> Optional[dict]:
    """Mejor spread cruzado entre venues (para el panel de spreads del dashboard).

    Compra al ask mínimo y vende al bid máximo entre los exchanges frescos.
    Puede ser negativo (mercado eficiente), que es justo lo que queremos mostrar.
    """
    now = now if now is not None else time.time()
    books = state.fresh_books(now, cfg.stale_after_sec)
    if len(books) < 2:
        return None
    best_ask_ex = min(books, key=lambda ex: books[ex].ask)
    best_bid_ex = max(books, key=lambda ex: books[ex].bid)
    best_ask = books[best_ask_ex].ask
    best_bid = books[best_bid_ex].bid
    return {
        "buy_exchange": best_ask_ex,
        "sell_exchange": best_bid_ex,
        "best_ask": best_ask,
        "best_bid": best_bid,
        "spread": best_bid - best_ask,
        "spread_pct": (best_bid - best_ask) / best_ask if best_ask > 0 else 0.0,
    }


# --------------------------------------------------------------------------- #
# Auto-test: ejecuta `python engine.py` para validar el cálculo neto.         #
# --------------------------------------------------------------------------- #
if __name__ == "__main__":
    from config import CONFIG

    print("== Test 1: cruce diminuto (debe RECHAZARSE por fees) ==")
    s = MarketState(("binance", "okx"))
    s.set_connected("binance", True, "test")
    s.set_connected("okx", True, "test")
    # Binance ask un pelín por debajo del bid de OKX: ~0.013% bruto.
    s.update_quote("binance", bid=74059.99, ask=74060.00, bid_qty=3.0, ask_qty=3.0)
    s.update_quote("okx", bid=74069.40, ask=74069.50, bid_qty=3.0, ask_qty=3.0)
    for o in detect(s, CONFIG):
        print(f"  {o.buy_exchange}->{o.sell_exchange} bruto={o.gross_spread:.2f} "
              f"fees={o.fees_total:.2f} slip={o.slippage_cost:.2f} "
              f"rebal={o.rebalance_cost:.2f} neto={o.net_profit:.2f} "
              f"exec={o.executable}")

    print("\n== Test 2: dislocación grande (debe ser EJECUTABLE) ==")
    s.update_quote("binance", bid=73000.00, ask=73000.10, bid_qty=5.0, ask_qty=5.0)
    s.update_quote("okx", bid=74000.00, ask=74000.10, bid_qty=5.0, ask_qty=5.0)
    for o in detect(s, CONFIG):
        print(f"  {o.buy_exchange}->{o.sell_exchange} bruto={o.gross_spread:.2f} "
              f"fees={o.fees_total:.2f} slip={o.slippage_cost:.2f} "
              f"rebal={o.rebalance_cost:.2f} neto={o.net_profit:.2f} "
              f"exec={o.executable} prio={o.priority:.2f}")
