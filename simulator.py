"""Simulador de ejecución con modelo REALISTA.

Lo que distingue a este proyecto de un detector ingenuo:

1. **Wallets PRE-FONDEADAS en ambos lados.** No transferimos BTC entre exchanges
   por operación (un retiro on-chain tarda 10-60 min: arbitrar así es imposible).
   En su lugar, cada exchange arranca con USDT y BTC. La compra y la venta se
   ejecutan SIMULTÁNEAMENTE contra esas wallets.

2. **Fills parciales reales.** El volumen se recorta al saldo disponible de la
   wallet (no puedes comprar más USDT del que tienes, ni vender más BTC del que
   tienes). Además, si el volumen excede el nivel 1 del libro, se camina el libro
   a peor precio (ver ``engine.walk_book``). Los balances se actualizan tras cada
   fill.

3. **Rebalanceo con coste discreto.** Cuando una wallet se vacía y bloquea las
   operaciones, se realiza una transferencia que RE-CENTRA los balances y cobra
   el coste de retiro real (``withdrawal_btc`` por venue emisor). El motor estima
   este coste PRORRATEADO para decidir; aquí se REALIZA de forma discreta. Ambos
   convergen a largo plazo (ver README).

P&L, nº de operaciones, win rate y todo el historial se guardan en SQLite.
"""

from __future__ import annotations

import copy
import os
import sqlite3
import time
from dataclasses import dataclass, asdict, field
from pathlib import Path
from typing import Dict, List, Optional

from config import Config
from engine import walk_book, Opportunity


# Tamaño mínimo de operación: por debajo de esto consideramos la wallet agotada.
MIN_TRADE_BTC = 1e-5


@dataclass
class Trade:
    """Una operación de arbitraje ejecutada (posiblemente parcial)."""
    ts: float
    buy_exchange: str
    sell_exchange: str
    qty: float                 # BTC realmente ejecutados
    intended_qty: float        # BTC que se querían ejecutar (para ver el parcial)
    partial: bool
    avg_buy_price: float
    avg_sell_price: float
    buy_cost: float            # USDT gastados (incl. fee de compra)
    sell_proceeds: float       # USDT recibidos (tras fee de venta)
    fees: float                # USDT de comisiones (ambas piernas)
    slippage: float            # USDT de slippage (ambas piernas)
    pnl: float                 # sell_proceeds - buy_cost

    def to_dict(self) -> dict:
        return asdict(self)


@dataclass
class RebalanceEvent:
    ts: float
    btc_moved: float
    cost_btc: float
    cost_usdt: float
    num_senders: int

    def to_dict(self) -> dict:
        return asdict(self)


class Simulator:
    """Mantiene wallets, ejecuta arbitrajes simulados y contabiliza P&L."""

    def __init__(self, cfg: Config, db_path: Optional[str] = None,
                 history_cap: int = 200) -> None:
        self.cfg = cfg
        self.wallets: Dict[str, Dict[str, float]] = cfg.per_exchange_funding()
        self.initial_wallets = copy.deepcopy(self.wallets)
        self.history_cap = history_cap

        # Métricas acumuladas.
        self.trades: List[Trade] = []
        self.rebalances: List[RebalanceEvent] = []
        self.num_trades = 0
        self.wins = 0
        self.losses = 0
        self.realized_pnl = 0.0          # suma del P&L de las operaciones
        self.rebalance_cost_total = 0.0  # USDT gastados en rebalanceos
        self.num_rebalances = 0
        # Triangular (Task 3): ciclos USDT->...->USDT autocontenidos por venue.
        self.tri_trades: List[dict] = []
        self.num_tri_trades = 0
        self.tri_pnl = 0.0

        # SQLite (file-based; nada de RDS). Resolvemos las rutas relativas
        # contra el directorio del módulo para que la BD caiga siempre junto al
        # código, sea cual sea el cwd de arranque (uvicorn local o gunicorn EC2).
        path = db_path or cfg.db_path
        if path != ":memory:" and not os.path.isabs(path):
            path = str(Path(__file__).resolve().parent / path)
        self._db = sqlite3.connect(path, check_same_thread=False)
        self._init_db()

    def reset(self) -> None:
        """Reinicia wallets y métricas en memoria (para el toggle de modo).

        Vuelve a fondear desde cero con el capital de la config y limpia todo el
        estado acumulado, de modo que cada modo arranca como un experimento
        limpio (~100 USD). El histórico en SQLite se conserva intacto.
        """
        self.wallets = self.cfg.per_exchange_funding()
        self.initial_wallets = copy.deepcopy(self.wallets)
        self.trades.clear()
        self.rebalances.clear()
        self.num_trades = 0
        self.wins = 0
        self.losses = 0
        self.realized_pnl = 0.0
        self.rebalance_cost_total = 0.0
        self.num_rebalances = 0
        self.tri_trades.clear()
        self.num_tri_trades = 0
        self.tri_pnl = 0.0

    # ------------------------------------------------------------------ #
    # Métricas derivadas                                                 #
    # ------------------------------------------------------------------ #
    @property
    def cumulative_pnl(self) -> float:
        """P&L neto total = operaciones - costes de rebalanceo realizados."""
        return self.realized_pnl - self.rebalance_cost_total

    @property
    def win_rate(self) -> float:
        return self.wins / self.num_trades if self.num_trades else 0.0

    def portfolio_value(self, mark_price: float) -> float:
        """Valor total de todas las wallets, valorando el BTC al ``mark_price``."""
        total = 0.0
        for w in self.wallets.values():
            total += w["USDT"] + w["BTC"] * mark_price
        return total

    # ------------------------------------------------------------------ #
    # Ejecución                                                          #
    # ------------------------------------------------------------------ #
    def _affordable_qty(self, opp: Opportunity) -> float:
        """Volumen máximo ejecutable según el saldo de las wallets implicadas."""
        fee_buy = self.cfg.taker_fees[opp.buy_exchange]
        # Coste por BTC en la compra (incluye fee). Usamos avg_buy_price como
        # aproximación del coste marginal a este tamaño.
        unit_cost = opp.avg_buy_price * (1.0 + fee_buy)
        max_by_usdt = self.wallets[opp.buy_exchange]["USDT"] / unit_cost if unit_cost > 0 else 0.0
        max_by_btc = self.wallets[opp.sell_exchange]["BTC"]
        return max(0.0, min(opp.executable_qty, max_by_usdt, max_by_btc))

    def execute(self, opp: Opportunity) -> Optional[Trade]:
        """Ejecuta una oportunidad. Devuelve el ``Trade`` o ``None`` si no se pudo.

        Recorta el volumen al saldo de las wallets (fill parcial). Si el saldo es
        insuficiente, intenta un rebalanceo y reintenta una vez.
        """
        mark = (opp.buy_ask + opp.sell_bid) / 2.0

        qty = self._affordable_qty(opp)
        if qty < MIN_TRADE_BTC:
            # Wallet agotada en alguna pierna: rebalancear y reintentar.
            self.rebalance(mark)
            qty = self._affordable_qty(opp)
            if qty < MIN_TRADE_BTC:
                return None  # sigue sin haber liquidez; se omite

        partial = qty < opp.executable_qty - MIN_TRADE_BTC

        # Re-caminamos el libro al volumen REAL (puede diferir del estimado).
        impact = self.cfg.slippage_impact_pct_per_btc
        avg_buy, buy_slip = walk_book(opp.buy_ask, opp.buy_ask_qty, qty, "buy", impact)
        avg_sell, sell_slip = walk_book(opp.sell_bid, opp.sell_bid_qty, qty, "sell", impact)

        fee_buy = self.cfg.taker_fees[opp.buy_exchange]
        fee_sell = self.cfg.taker_fees[opp.sell_exchange]
        buy_cost = qty * avg_buy * (1.0 + fee_buy)
        sell_proceeds = qty * avg_sell * (1.0 - fee_sell)
        fees = qty * avg_buy * fee_buy + qty * avg_sell * fee_sell
        slippage = buy_slip + sell_slip
        pnl = sell_proceeds - buy_cost

        # Actualización SIMULTÁNEA de ambas wallets (sin transferir BTC entre venues).
        self.wallets[opp.buy_exchange]["USDT"] -= buy_cost
        self.wallets[opp.buy_exchange]["BTC"] += qty
        self.wallets[opp.sell_exchange]["BTC"] -= qty
        self.wallets[opp.sell_exchange]["USDT"] += sell_proceeds

        trade = Trade(
            ts=opp.ts,
            buy_exchange=opp.buy_exchange,
            sell_exchange=opp.sell_exchange,
            qty=qty,
            intended_qty=opp.executable_qty,
            partial=partial,
            avg_buy_price=avg_buy,
            avg_sell_price=avg_sell,
            buy_cost=buy_cost,
            sell_proceeds=sell_proceeds,
            fees=fees,
            slippage=slippage,
            pnl=pnl,
        )

        # Métricas.
        self.num_trades += 1
        self.realized_pnl += pnl
        if pnl > 0:
            self.wins += 1
        else:
            self.losses += 1

        self._append_capped(self.trades, trade)
        self._persist_trade(trade)
        return trade

    # ------------------------------------------------------------------ #
    # Rebalanceo (coste discreto y realista)                             #
    # ------------------------------------------------------------------ #
    def rebalance(self, mark_price: float) -> RebalanceEvent:
        """Re-centra los balances de BTC y USDT entre venues.

        Coste = ``withdrawal_btc`` por cada venue que ENVÍA BTC (un retiro
        on-chain por emisor). El USDT se mueve vía stablecoin con coste
        despreciable (suposición documentada). El coste en BTC se descuenta del
        sistema y su valor en USDT entra en el P&L acumulado.
        """
        exchanges = list(self.wallets.keys())
        n = len(exchanges)

        total_btc = sum(w["BTC"] for w in self.wallets.values())
        total_usdt = sum(w["USDT"] for w in self.wallets.values())
        target_btc = total_btc / n

        # Venues por encima del objetivo => emisores de BTC.
        senders = [ex for ex in exchanges if self.wallets[ex]["BTC"] > target_btc + MIN_TRADE_BTC]
        num_senders = max(1, len(senders))
        btc_moved = sum(self.wallets[ex]["BTC"] - target_btc for ex in senders)

        cost_btc = self.cfg.withdrawal_btc * num_senders
        cost_usdt = cost_btc * mark_price

        # Re-centrar tras descontar el coste del total de BTC del sistema.
        total_btc_after = total_btc - cost_btc
        new_btc = total_btc_after / n
        new_usdt = total_usdt / n
        for ex in exchanges:
            self.wallets[ex]["BTC"] = new_btc
            self.wallets[ex]["USDT"] = new_usdt

        event = RebalanceEvent(
            ts=time.time(),
            btc_moved=btc_moved,
            cost_btc=cost_btc,
            cost_usdt=cost_usdt,
            num_senders=num_senders,
        )
        self.rebalance_cost_total += cost_usdt
        self.num_rebalances += 1
        self._append_capped(self.rebalances, event)
        self._persist_rebalance(event)
        return event

    # ------------------------------------------------------------------ #
    # Ejecución TRIANGULAR (ciclo autocontenido por venue)               #
    # ------------------------------------------------------------------ #
    def execute_triangular(self, opp) -> Optional[dict]:
        """Ejecuta un ciclo triangular en un único venue.

        El ciclo empieza y termina en USDT en el MISMO exchange, recorriendo sus
        tres libros (BTC/USDT, ETH/USDT, ETH/BTC). Por construcción, los saldos
        intermedios de BTC y ETH se compran y se venden dentro del ciclo: su
        efecto NETO en la wallet es cero. Lo único que cambia es el USDT del
        venue, que varía en el P&L neto del ciclo. Sin transferencias on-chain,
        así que NO hay coste de rebalanceo (a diferencia del espacial).

        Fill parcial: el notional se recorta al USDT disponible en la wallet del
        venue; los costes y el neto escalan con la fracción ejecutada.
        """
        venue = opp.exchange
        avail = self.wallets[venue]["USDT"]
        N = opp.notional_usdt
        if N <= 0 or avail <= 0:
            return None
        fill_usdt = min(N, avail)
        frac = fill_usdt / N
        net = opp.net_profit * frac
        fees = opp.fees_total * frac
        slippage = opp.slippage_cost * frac
        partial = fill_usdt < N - 1e-9

        # BTC/ETH netos = 0; solo se actualiza el USDT del venue con el neto.
        self.wallets[venue]["USDT"] += net

        record = {
            "ts": opp.ts,
            "exchange": venue,
            "direction": opp.direction,
            "notional_usdt": fill_usdt,
            "intended_usdt": N,
            "partial": partial,
            "fees": fees,
            "slippage": slippage,
            "pnl": net,
        }
        self.num_tri_trades += 1
        self.tri_pnl += net
        self._append_capped(self.tri_trades, record)
        self._persist_tri_trade(record)
        return record

    # ------------------------------------------------------------------ #
    # Resumen para el dashboard                                          #
    # ------------------------------------------------------------------ #
    def summary(self, mark_price: float) -> dict:
        return {
            "num_trades": self.num_trades,
            "wins": self.wins,
            "losses": self.losses,
            "win_rate": self.win_rate,
            "realized_pnl": self.realized_pnl,
            "rebalance_cost_total": self.rebalance_cost_total,
            "num_rebalances": self.num_rebalances,
            "cumulative_pnl": self.cumulative_pnl,
            "portfolio_value": self.portfolio_value(mark_price) if mark_price else None,
            "initial_capital": self.cfg.capital_inicial_usdt,
            "wallets": copy.deepcopy(self.wallets),
            "num_tri_trades": self.num_tri_trades,
            "tri_pnl": self.tri_pnl,
        }

    # ------------------------------------------------------------------ #
    # Utilidades internas                                                #
    # ------------------------------------------------------------------ #
    def _append_capped(self, lst: list, item) -> None:
        lst.append(item)
        if len(lst) > self.history_cap:
            del lst[0:len(lst) - self.history_cap]

    # ------------------------------------------------------------------ #
    # Persistencia SQLite                                                #
    # ------------------------------------------------------------------ #
    def _init_db(self) -> None:
        cur = self._db.cursor()
        cur.executescript(
            """
            CREATE TABLE IF NOT EXISTS trades (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                ts REAL, buy_exchange TEXT, sell_exchange TEXT,
                qty REAL, intended_qty REAL, partial INTEGER,
                avg_buy_price REAL, avg_sell_price REAL,
                buy_cost REAL, sell_proceeds REAL,
                fees REAL, slippage REAL, pnl REAL
            );
            CREATE TABLE IF NOT EXISTS opportunities (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                ts REAL, buy_exchange TEXT, sell_exchange TEXT,
                buy_ask REAL, sell_bid REAL, executable_qty REAL,
                gross_spread REAL, gross_pct REAL,
                fees_total REAL, slippage_cost REAL, rebalance_cost REAL,
                net_profit REAL, net_pct REAL,
                executable INTEGER, reason TEXT
            );
            CREATE TABLE IF NOT EXISTS rebalances (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                ts REAL, btc_moved REAL, cost_btc REAL,
                cost_usdt REAL, num_senders INTEGER
            );
            CREATE TABLE IF NOT EXISTS tri_trades (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                ts REAL, exchange TEXT, direction TEXT,
                notional_usdt REAL, intended_usdt REAL, partial INTEGER,
                fees REAL, slippage REAL, pnl REAL
            );
            """
        )
        self._db.commit()

    def _persist_trade(self, t: Trade) -> None:
        self._db.execute(
            "INSERT INTO trades (ts,buy_exchange,sell_exchange,qty,intended_qty,"
            "partial,avg_buy_price,avg_sell_price,buy_cost,sell_proceeds,fees,"
            "slippage,pnl) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?)",
            (t.ts, t.buy_exchange, t.sell_exchange, t.qty, t.intended_qty,
             int(t.partial), t.avg_buy_price, t.avg_sell_price, t.buy_cost,
             t.sell_proceeds, t.fees, t.slippage, t.pnl),
        )
        self._db.commit()

    def record_opportunity(self, opp: Opportunity) -> None:
        """Persiste una oportunidad (ejecutada o rechazada) para el historial."""
        self._db.execute(
            "INSERT INTO opportunities (ts,buy_exchange,sell_exchange,buy_ask,"
            "sell_bid,executable_qty,gross_spread,gross_pct,fees_total,"
            "slippage_cost,rebalance_cost,net_profit,net_pct,executable,reason) "
            "VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
            (opp.ts, opp.buy_exchange, opp.sell_exchange, opp.buy_ask, opp.sell_bid,
             opp.executable_qty, opp.gross_spread, opp.gross_pct, opp.fees_total,
             opp.slippage_cost, opp.rebalance_cost, opp.net_profit, opp.net_pct,
             int(opp.executable), opp.reason),
        )
        self._db.commit()

    def _persist_tri_trade(self, r: dict) -> None:
        self._db.execute(
            "INSERT INTO tri_trades (ts,exchange,direction,notional_usdt,"
            "intended_usdt,partial,fees,slippage,pnl) VALUES (?,?,?,?,?,?,?,?,?)",
            (r["ts"], r["exchange"], r["direction"], r["notional_usdt"],
             r["intended_usdt"], int(r["partial"]), r["fees"], r["slippage"],
             r["pnl"]),
        )
        self._db.commit()

    def _persist_rebalance(self, e: RebalanceEvent) -> None:
        self._db.execute(
            "INSERT INTO rebalances (ts,btc_moved,cost_btc,cost_usdt,num_senders) "
            "VALUES (?,?,?,?,?)",
            (e.ts, e.btc_moved, e.cost_btc, e.cost_usdt, e.num_senders),
        )
        self._db.commit()

    def close(self) -> None:
        self._db.close()


# --------------------------------------------------------------------------- #
# Auto-test: ejecuta `python simulator.py` para validar wallets y rebalanceo. #
# --------------------------------------------------------------------------- #
if __name__ == "__main__":
    from config import Config
    from state import MarketState
    from engine import detect

    cfg = Config(db_path=":memory:")  # BD en memoria para el test
    sim = Simulator(cfg, db_path=":memory:")

    print("Wallets iniciales:")
    for ex, w in sim.wallets.items():
        print(f"  {ex:8s} USDT={w['USDT']:.2f} BTC={w['BTC']:.5f}")

    # Dislocación grande y persistente para forzar ejecuciones y rebalanceo.
    s = MarketState(cfg.exchanges)
    for ex in cfg.exchanges:
        s.set_connected(ex, True, "test")
    s.update_quote("binance", bid=73000.0, ask=73000.1, bid_qty=10.0, ask_qty=10.0)
    s.update_quote("okx", bid=74000.0, ask=74000.1, bid_qty=10.0, ask_qty=10.0)
    s.update_quote("bybit", bid=74000.0, ask=74000.1, bid_qty=10.0, ask_qty=10.0)

    print("\nEjecutando 8 operaciones sobre una dislocación de ~1000 USDT...")
    for i in range(8):
        opps = detect(s, cfg)
        top = opps[0]
        tr = sim.execute(top)
        if tr:
            tag = " (PARCIAL)" if tr.partial else ""
            print(f"  #{i+1} {tr.buy_exchange}->{tr.sell_exchange} qty={tr.qty:.5f}"
                  f" pnl={tr.pnl:.2f}{tag}")
        else:
            print(f"  #{i+1} sin liquidez (omitida)")

    print(f"\nResumen: trades={sim.num_trades} wins={sim.wins} "
          f"win_rate={sim.win_rate:.0%} rebalanceos={sim.num_rebalances}")
    print(f"  P&L operaciones={sim.realized_pnl:.2f}  "
          f"coste rebalanceo={sim.rebalance_cost_total:.2f}  "
          f"P&L NETO={sim.cumulative_pnl:.2f}")
    print("Wallets finales:")
    for ex, w in sim.wallets.items():
        print(f"  {ex:8s} USDT={w['USDT']:.2f} BTC={w['BTC']:.5f}")
    sim.close()
