"""Aplicación FastAPI: orquesta todo en UN SOLO proceso.

Responsabilidades:

* Lanzar, como background tasks de asyncio, un cliente WebSocket por exchange
  (estado de mercado compartido EN MEMORIA) y el bucle del motor.
* Exponer un WebSocket propio en ``/ws`` que empuja el estado en vivo al
  dashboard del navegador.
* Servir el dashboard estático.

Por qué un solo worker: el estado de mercado y las wallets simuladas viven en
memoria del proceso. Con varios workers cada uno tendría su propia copia y la
detección dejaría de ser consistente con la simulación. Por eso se despliega con
``--workers 1`` (ver README). asyncio nos da concurrencia de sobra dentro del
proceso para 3 sockets + N clientes de dashboard.
"""

from __future__ import annotations

import asyncio
import json
import logging
import time
from contextlib import asynccontextmanager
from pathlib import Path
from typing import List, Optional, Set

from fastapi import FastAPI, WebSocket, WebSocketDisconnect
from fastapi.responses import FileResponse, JSONResponse
from fastapi.staticfiles import StaticFiles

from config import CONFIG
from state import MarketState
from engine import detect, best_cross_spread, Opportunity
from simulator import Simulator
from risk import RiskManager
from exchanges import CLIENT_CLASSES

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s %(name)s: %(message)s",
)
log = logging.getLogger("arbiscope.main")

BASE_DIR = Path(__file__).resolve().parent

# --------------------------------------------------------------------------- #
# Singletons del proceso (estado compartido EN MEMORIA).                      #
# --------------------------------------------------------------------------- #
cfg = CONFIG
state = MarketState(cfg.exchanges)
simulator = Simulator(cfg)
risk = RiskManager(cfg)


class ConnectionManager:
    """Registro de clientes del dashboard conectados a ``/ws``."""

    def __init__(self) -> None:
        self._clients: Set[WebSocket] = set()

    async def connect(self, ws: WebSocket) -> None:
        await ws.accept()
        self._clients.add(ws)

    def disconnect(self, ws: WebSocket) -> None:
        self._clients.discard(ws)

    @property
    def count(self) -> int:
        return len(self._clients)

    async def broadcast(self, message: str) -> None:
        """Envía a todos; descarta los que fallen (desconectados)."""
        if not self._clients:
            return
        dead: List[WebSocket] = []
        results = await asyncio.gather(
            *(ws.send_text(message) for ws in self._clients),
            return_exceptions=True,
        )
        for ws, res in zip(list(self._clients), results):
            if isinstance(res, Exception):
                dead.append(ws)
        for ws in dead:
            self.disconnect(ws)


manager = ConnectionManager()


# --------------------------------------------------------------------------- #
# Construcción del payload del dashboard.                                     #
# --------------------------------------------------------------------------- #
def reference_mid(now: float) -> Optional[float]:
    """Precio medio de referencia (Binance si está fresco; si no, cualquiera)."""
    books = state.fresh_books(now, cfg.stale_after_sec)
    if not books:
        return None
    primary = books.get("binance")
    book = primary if primary is not None else next(iter(books.values()))
    return (book.bid + book.ask) / 2.0


def build_payload(opps: List[Opportunity], last_trade_dict: Optional[dict],
                  now: float) -> dict:
    mid = reference_mid(now)
    mark = mid if mid is not None else cfg.reference_price_usdt
    return {
        "type": "tick",
        "ts": now,
        "markets": state.snapshot(),
        "best_spread": best_cross_spread(state, cfg, now),
        "opportunities": [o.to_dict() for o in opps[:12]],
        "last_trade": last_trade_dict,
        "recent_trades": [t.to_dict() for t in reversed(simulator.trades[-25:])],
        "recent_rebalances": [r.to_dict() for r in reversed(simulator.rebalances[-10:])],
        "summary": simulator.summary(mark),
        "risk": risk.status(),
        "clients": manager.count,
        "config": {
            "symbol": cfg.symbol,
            "taker_fees": cfg.taker_fees,
            "withdrawal_btc": cfg.withdrawal_btc,
            "umbral_profit_neto_usdt": cfg.umbral_profit_neto_usdt,
            "max_exposicion_pct": cfg.max_exposicion_pct,
            "slippage_impact_pct_per_btc": cfg.slippage_impact_pct_per_btc,
        },
    }


def _dumps(payload: dict) -> str:
    return json.dumps(payload, default=float)


# --------------------------------------------------------------------------- #
# Bucle del motor: detecta, decide, simula y difunde (una vez por tick).      #
# --------------------------------------------------------------------------- #
async def engine_loop() -> None:
    log.info("bucle del motor iniciado (tick=%.2fs)", cfg.tick_interval_sec)
    while True:
        try:
            await asyncio.sleep(cfg.tick_interval_sec)
            now = time.time()

            # Señal de riesgo: movimiento del precio de referencia.
            mid = reference_mid(now)
            if mid is not None:
                risk.observe_price(mid, now)

            opps = detect(state, cfg, now)
            top = opps[0] if opps else None

            last_trade_dict = None
            allow = risk.allow_trade(now)
            if top is not None and top.executable and allow:
                trade = simulator.execute(top)
                if trade is not None:
                    risk.register_trade(trade.pnl, now)
                    last_trade_dict = trade.to_dict()
                    log.info("EJECUTADA %s->%s qty=%.5f pnl=%.2f",
                             trade.buy_exchange, trade.sell_exchange,
                             trade.qty, trade.pnl)

            # Persistencia del historial de oportunidades (ejecutadas y "casi").
            if top is not None and (top.executable or
                                    (cfg.persist_rejected and top.gross_spread > 0)):
                simulator.record_opportunity(top)

            await manager.broadcast(_dumps(build_payload(opps, last_trade_dict, now)))
        except asyncio.CancelledError:
            raise
        except Exception:  # nunca dejar morir el bucle por un fallo puntual
            log.exception("error en el bucle del motor")


# --------------------------------------------------------------------------- #
# Ciclo de vida: arranca y para las background tasks.                         #
# --------------------------------------------------------------------------- #
@asynccontextmanager
async def lifespan(app: FastAPI):
    tasks: List[asyncio.Task] = []
    clients = []
    for client_cls in CLIENT_CLASSES:
        client = client_cls(
            state,
            backoff_initial=cfg.ws_backoff_initial_sec,
            backoff_max=cfg.ws_backoff_max_sec,
        )
        clients.append(client)
        tasks.append(asyncio.ensure_future(client.run()))
    tasks.append(asyncio.ensure_future(engine_loop()))

    app.state.clients = clients
    app.state.tasks = tasks
    log.info("ArbiScope arrancado: %d streams + motor", len(clients))
    try:
        yield
    finally:
        log.info("apagando ArbiScope...")
        for client in clients:
            client.stop()
        for task in tasks:
            task.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)
        simulator.close()
        log.info("apagado completo")


app = FastAPI(title="ArbiScope", version="1.0", lifespan=lifespan)


# --------------------------------------------------------------------------- #
# Endpoints.                                                                  #
# --------------------------------------------------------------------------- #
@app.get("/health")
async def health() -> JSONResponse:
    now = time.time()
    return JSONResponse({
        "status": "ok",
        "connected": {ex: state.get(ex).connected for ex in cfg.exchanges},
        "dashboard_clients": manager.count,
        "trades": simulator.num_trades,
    })


@app.websocket("/ws")
async def ws_endpoint(ws: WebSocket) -> None:
    """Empuja el estado en vivo al dashboard. El cliente no necesita enviar nada."""
    await manager.connect(ws)
    try:
        # Snapshot inmediato para no esperar al primer tick.
        now = time.time()
        await ws.send_text(_dumps(build_payload(detect(state, cfg, now), None, now)))
        # Mantener viva la conexión; receive_text desbloquea al desconectar.
        while True:
            await ws.receive_text()
    except WebSocketDisconnect:
        pass
    except Exception:  # noqa: BLE001
        log.exception("error en conexión /ws")
    finally:
        manager.disconnect(ws)


@app.get("/")
async def index() -> FileResponse:
    return FileResponse(str(BASE_DIR / "static" / "index.html"))


# Servir cualquier otro estático (por si se añaden assets).
app.mount("/static", StaticFiles(directory=str(BASE_DIR / "static")), name="static")
