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
import math
import time
from collections import deque
from contextlib import asynccontextmanager
from pathlib import Path
from typing import Deque, List, Optional, Set

from fastapi import Body, FastAPI, WebSocket, WebSocketDisconnect
from fastapi.responses import FileResponse, JSONResponse
from fastapi.staticfiles import StaticFiles

from config import CONFIG
from state import MarketState
from engine import detect, best_cross_spread, Opportunity
from triangular import MultiBookState, detect_triangular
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
# Estado multi-símbolo para el arbitraje TRIANGULAR (Task 3). Lo alimentan los
# mismos clientes WS (ahora suscritos también a ETH/USDT y ETH/BTC).
tri_state = MultiBookState(cfg.exchanges)
simulator = Simulator(cfg)
risk = RiskManager(cfg)


# --------------------------------------------------------------------------- #
# Métrica REAL de latencia de detección (Task 1).                             #
# Mide el tiempo desde el ts de recepción de una cotización hasta que la       #
# detección la evaluó. Expone p50/p95 para /health y el dashboard.            #
# --------------------------------------------------------------------------- #
class LatencyTracker:
    """Ventana deslizante de latencias de detección (ms) con percentiles."""

    def __init__(self, cap: int = 500) -> None:
        self._samples: Deque[float] = deque(maxlen=cap)

    def add(self, ms: float) -> None:
        self._samples.append(ms)

    @staticmethod
    def _pct(ordered: List[float], p: float) -> float:
        n = len(ordered)
        idx = min(n - 1, max(0, math.ceil(p * n) - 1))
        return ordered[idx]

    def stats(self) -> dict:
        if not self._samples:
            return {"p50": None, "p95": None, "last": None, "samples": 0}
        ordered = sorted(self._samples)
        return {
            "p50": round(self._pct(ordered, 0.50), 1),
            "p95": round(self._pct(ordered, 0.95), 1),
            "last": round(self._samples[-1], 1),
            "samples": len(ordered),
        }


latency = LatencyTracker()

# Estado compartido entre el bucle reactivo (ejecuta) y el de difusión (muestra).
_last_trade: Optional[dict] = None


# --------------------------------------------------------------------------- #
# Task 2 — Carril DEMO "SIMULADO" (separado del carril REAL).                  #
#                                                                             #
# Problema honesto: con comisiones reales y mercados BTC/USDT eficientes, el   #
# carril REAL casi nunca ejecuta (es la tesis del proyecto). Eso deja la tabla #
# de trades vacía, lo cual es CORRECTO pero poco demostrativo. El carril DEMO  #
# inyecta una dislocación SINTÉTICA y CLARAMENTE ETIQUETADA para ejercitar el  #
# pipeline completo (detección -> prioridad -> ejecución -> fills parciales -> #
# rebalanceo -> P&L) usando EXACTAMENTE el mismo motor y simulador.            #
#                                                                             #
# Garantías anti-confusión (constraint del enunciado):                        #
#   * Vive en su PROPIO MarketState y su PROPIO Simulator (BD en memoria).     #
#   * NUNCA escribe en el `state` real ni dispara su evento de detección.      #
#   * La cotización sintética se ancla al mid REAL solo para que sea plausible #
#     visualmente, pero va siempre marcada last_status="SIMULADO" y en una     #
#     sección `demo` aparte del payload. Jamás se mezcla con el dato real.     #
# --------------------------------------------------------------------------- #
# El carril demo usa su PROPIA Config con un libro más grande: a $100 reales el
# coste de retiro on-chain (~$29-87/rebalanceo) supera el volumen arbitrado y el
# P&L sería negativo (honesto, pero mal demo). Con un libro mayor el rebalanceo
# es económico y se ve crecer el P&L. Mantiene fees REALES (0.10%): la
# dislocación sintética de 0.4% supera el 0.2% round-trip => beneficio HONESTO.
from config import Config as _Config  # noqa: E402

demo_cfg = _Config(capital_inicial_usdt=1_000_000.0)
demo_state = MarketState(demo_cfg.exchanges)
demo_tri_state = MultiBookState(demo_cfg.exchanges)
demo_sim = Simulator(demo_cfg, db_path=":memory:")
demo_enabled = False
_demo_last_trade: Optional[dict] = None

DEMO_DISLOCATION_PCT = 0.004   # 0.4%: net-positivo incluso con fees reales (0.2%)
DEMO_ROTATE_SEC = 3.0          # cada cuánto cambia el venue dislocado (variedad)
DEMO_STEP_SEC = 0.4            # cadencia de síntesis/ejecución del carril demo


def _synth_demo_quotes(now: float) -> None:
    """Inyecta una dislocación SINTÉTICA en ``demo_state`` (nunca en el real).

    Ancla todos los venues a un mid plausible (el mid REAL si hay dato fresco;
    si no, el precio de referencia) y abre una dislocación clara en un venue que
    rota con el tiempo, de modo que SIEMPRE exista un cruce ejecutable que el
    pipeline pueda procesar. Todo queda marcado ``SIMULADO``.
    """
    base = reference_mid(now)
    if base is None or base <= 0:
        base = cfg.reference_price_usdt
    spread = base * 0.0001                     # 1 bp de spread "normal"
    disloc = base * DEMO_DISLOCATION_PCT
    exchanges = list(cfg.exchanges)
    cheap = exchanges[int(now // DEMO_ROTATE_SEC) % len(exchanges)]
    for ex in exchanges:
        demo_state.set_connected(ex, True, "SIMULADO")
        if ex == cheap:
            ask = base - disloc                # venue barato: compramos aquí
            bid = ask - spread
        else:
            bid = base                         # resto: vendemos aquí (bid > ask barato)
            ask = base + spread
        demo_state.update_quote(ex, bid=bid, ask=ask, bid_qty=5.0, ask_qty=5.0, ts=now)


def _synth_demo_triangle(now: float) -> None:
    """Inyecta una dislocación TRIANGULAR SINTÉTICA en ``demo_tri_state``.

    Ancla BTC/USDT y ETH/USDT a valores plausibles y desajusta ETH/BTC un 0.4%
    respecto de su valor implícito (ETH-USDT / BTC-USDT), de modo que SIEMPRE
    exista un ciclo intra-venue ejecutable. Igual que el resto del demo, va
    marcado ``SIMULADO`` y vive en un estado aparte; jamás toca datos reales.
    """
    base_btc = reference_mid(now)
    if base_btc is None or base_btc <= 0:
        base_btc = demo_cfg.reference_price_usdt
    base_eth = base_btc * 0.05                 # ETH ~ 5% de BTC (plausible)
    fair_ethbtc = base_eth / base_btc          # = 0.05
    disloc = fair_ethbtc * 0.004               # ETH/BTC 0.4% barato => ciclo fwd +
    sp_btc = base_btc * 0.0001
    sp_eth = base_eth * 0.0001
    sp_eb = fair_ethbtc * 0.0001
    for ex in demo_cfg.exchanges:
        demo_tri_state.set_connected(ex, True, "SIMULADO")
        demo_tri_state.update_quote(ex, "BTC/USDT", bid=base_btc - sp_btc,
                                    ask=base_btc + sp_btc, bid_qty=50.0, ask_qty=50.0, ts=now)
        demo_tri_state.update_quote(ex, "ETH/USDT", bid=base_eth - sp_eth,
                                    ask=base_eth + sp_eth, bid_qty=500.0, ask_qty=500.0, ts=now)
        ethbtc = fair_ethbtc - disloc
        demo_tri_state.update_quote(ex, "ETH/BTC", bid=ethbtc - sp_eb,
                                    ask=ethbtc + sp_eb, bid_qty=5000.0, ask_qty=5000.0, ts=now)


async def demo_loop() -> None:
    """Sintetiza y ejecuta el carril DEMO mientras esté habilitado."""
    log.info("bucle DEMO iniciado (síntesis cada %.2fs, deshabilitado por defecto)",
             DEMO_STEP_SEC)
    global _demo_last_trade
    while True:
        try:
            await asyncio.sleep(DEMO_STEP_SEC)
            if not demo_enabled:
                continue
            now = time.time()
            # Carril espacial sintético.
            _synth_demo_quotes(now)
            opps = detect(demo_state, demo_cfg, now)
            top = opps[0] if opps else None
            if top is not None and top.executable:
                trade = demo_sim.execute(top)
                if trade is not None:
                    _demo_last_trade = trade.to_dict()
            # Carril triangular sintético (mismo simulador, wallets del venue).
            _synth_demo_triangle(now)
            tri_opps = detect_triangular(demo_tri_state, demo_cfg, now)
            tri_top = tri_opps[0] if tri_opps else None
            if tri_top is not None and tri_top.executable:
                demo_sim.execute_triangular(tri_top)
        except asyncio.CancelledError:
            raise
        except Exception:  # nunca dejar morir el bucle por un fallo puntual
            log.exception("error en el bucle DEMO")


def demo_payload(now: float) -> dict:
    """Sección `demo` del payload. Ligera cuando está deshabilitado."""
    if not demo_enabled:
        return {"enabled": False}
    mid = reference_mid(now)
    mark = mid if mid is not None else demo_cfg.reference_price_usdt
    opps = detect(demo_state, demo_cfg, now)
    tri_opps = detect_triangular(demo_tri_state, demo_cfg, now)
    return {
        "enabled": True,
        "markets": demo_state.snapshot(),
        "opportunities": [o.to_dict() for o in opps[:6]],
        "last_trade": _demo_last_trade,
        "recent_trades": [t.to_dict() for t in reversed(demo_sim.trades[-15:])],
        "recent_rebalances": [r.to_dict() for r in reversed(demo_sim.rebalances[-6:])],
        "summary": demo_sim.summary(mark),
        "triangular": {
            "opportunities": [o.to_dict() for o in tri_opps[:6]],
            "recent_trades": [dict(t) for t in reversed(demo_sim.tri_trades[-15:])],
            "num_trades": demo_sim.num_tri_trades,
            "tri_pnl": demo_sim.tri_pnl,
        },
    }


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


def triangular_payload(now: float) -> dict:
    """Sección `triangular` del payload (carril REAL).

    Detecta ciclos intra-venue sobre los libros reales multi-símbolo. Como el
    espacial, con fees reales casi siempre sale negativo (mercado eficiente):
    la tabla vacía es la tesis honesta, no un fallo.
    """
    opps = detect_triangular(tri_state, cfg, now)
    return {
        "opportunities": [o.to_dict() for o in opps[:6]],
        "recent_trades": [dict(t) for t in reversed(simulator.tri_trades[-15:])],
        "num_trades": simulator.num_tri_trades,
        "tri_pnl": simulator.tri_pnl,
    }


def connection_status(now: float) -> dict:
    """Clasifica cada stream como live / stale / disconnected (Task 2).

    Permite que el dashboard muestre un banner honesto: si la tabla de trades
    reales está vacía pero los 3 streams están 'live', es que el mercado es
    eficiente (rechazo correcto), no que algo esté roto.
    """
    out = {}
    n_live = 0
    for ex in cfg.exchanges:
        b = state.get(ex)
        if not b.connected:
            status = "disconnected"
        elif b.is_fresh(now, cfg.stale_after_sec):
            status = "live"
            n_live += 1
        else:
            status = "stale"
        out[ex] = {
            "status": status,
            "age_sec": round(now - b.ts, 2) if b.ts > 0 else None,
            "last_status": b.last_status,
        }
    return {
        "exchanges": out,
        "live_count": n_live,
        "total": len(cfg.exchanges),
        "all_live": n_live == len(cfg.exchanges),
        "any_live": n_live > 0,
    }


def build_payload(opps: List[Opportunity], last_trade_dict: Optional[dict],
                  now: float) -> dict:
    mid = reference_mid(now)
    mark = mid if mid is not None else cfg.reference_price_usdt
    return {
        "type": "tick",
        "ts": now,
        "markets": state.snapshot(),
        "connection": connection_status(now),
        "demo": demo_payload(now),
        "triangular": triangular_payload(now),
        "best_spread": best_cross_spread(state, cfg, now),
        "opportunities": [o.to_dict() for o in opps[:12]],
        "last_trade": last_trade_dict,
        "recent_trades": [t.to_dict() for t in reversed(simulator.trades[-25:])],
        "recent_rebalances": [r.to_dict() for r in reversed(simulator.rebalances[-10:])],
        "summary": simulator.summary(mark),
        "risk": risk.status(),
        "latency": latency.stats(),
        "clients": manager.count,
        "config": {
            "symbol": cfg.symbol,
            "mode": cfg.mode,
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
# Task 1 — Detección REACTIVA desacoplada de la difusión.                     #
#                                                                             #
# * detection_loop: se despierta cuando un libro cambia (no en un tick fijo), #
#   coalesce ráfagas con un debounce corto, mide la latencia real de detección #
#   y ejecuta. Así una divergencia se detecta en ~ms, no hasta 500ms después.  #
# * broadcast_loop: empuja el estado al dashboard a su propia cadencia (~0.5s) #
#   para que la UI sea fluida sin acoplar la velocidad de detección a ella.    #
# Ambos comparten el RiskManager y el Simulator (un solo proceso, sin locks).  #
# --------------------------------------------------------------------------- #
DEBOUNCE_SEC = 0.015  # coalesce una ráfaga de updates (~10-20ms) en una evaluación


async def detection_loop(dirty: asyncio.Event) -> None:
    """Evalúa la detección reactivamente y ejecuta. Mide latencia real."""
    log.info("bucle de detección reactivo iniciado (debounce=%.0fms)",
             DEBOUNCE_SEC * 1000)
    global _last_trade
    while True:
        try:
            await dirty.wait()
            await asyncio.sleep(DEBOUNCE_SEC)        # coalesce la ráfaga
            trigger_ts = state.consume_trigger()     # ts del dato más antiguo del lote
            now = time.time()

            opps = detect(state, cfg, now)
            if trigger_ts > 0.0:
                latency.add(max(0.0, (now - trigger_ts) * 1000.0))

            top = opps[0] if opps else None
            if top is not None and top.executable and risk.allow_trade(now):
                trade = simulator.execute(top)
                if trade is not None:
                    risk.register_trade(trade.pnl, now)
                    _last_trade = trade.to_dict()
                    log.info("EJECUTADA %s->%s qty=%.5f pnl=%.2f",
                             trade.buy_exchange, trade.sell_exchange,
                             trade.qty, trade.pnl)

            # Persistencia del historial de oportunidades (ejecutadas y "casi").
            if top is not None and (top.executable or
                                    (cfg.persist_rejected and top.gross_spread > 0)):
                simulator.record_opportunity(top)
        except asyncio.CancelledError:
            raise
        except Exception:  # nunca dejar morir el bucle por un fallo puntual
            log.exception("error en el bucle de detección")


async def broadcast_loop() -> None:
    """Construye y difunde el payload al dashboard a cadencia fija (~0.5s)."""
    log.info("bucle de difusión iniciado (cada %.2fs)", cfg.tick_interval_sec)
    while True:
        try:
            await asyncio.sleep(cfg.tick_interval_sec)
            now = time.time()

            # Señal de riesgo: movimiento del precio de referencia (muestreo 2Hz).
            mid = reference_mid(now)
            if mid is not None:
                risk.observe_price(mid, now)

            # Ejecución TRIANGULAR real (autocontenida por venue, sin rebalanceo).
            # Con fees reales casi nunca es ejecutable: honesto, igual que el
            # espacial. Se evalúa aquí a 2 Hz; el ranking lo da net EV.
            tri_opps = detect_triangular(tri_state, cfg, now)
            tri_top = tri_opps[0] if tri_opps else None
            if (tri_top is not None and tri_top.executable
                    and risk.allow_trade(now)):
                rec = simulator.execute_triangular(tri_top)
                if rec is not None:
                    risk.register_trade(rec["pnl"], now)
                    log.info("TRIANGULAR %s %s pnl=%.4f",
                             rec["exchange"], rec["direction"], rec["pnl"])

            # detect() para la VISTA: refleja la frescura actual (se vacía si los
            # libros quedan obsoletos). La ejecución la lleva el bucle reactivo.
            opps = detect(state, cfg, now)
            await manager.broadcast(_dumps(build_payload(opps, _last_trade, now)))
        except asyncio.CancelledError:
            raise
        except Exception:  # nunca dejar morir el bucle por un fallo puntual
            log.exception("error en el bucle de difusión")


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
            multistate=tri_state,
            backoff_initial=cfg.ws_backoff_initial_sec,
            backoff_max=cfg.ws_backoff_max_sec,
        )
        clients.append(client)
        tasks.append(asyncio.ensure_future(client.run()))

    # Task 1: evento de "libro sucio" que despierta la detección reactiva.
    dirty_event = asyncio.Event()
    state.bind_update_event(dirty_event)
    tasks.append(asyncio.ensure_future(detection_loop(dirty_event)))
    tasks.append(asyncio.ensure_future(broadcast_loop()))
    # Task 2: carril DEMO sintético (inactivo hasta que el dashboard lo active).
    tasks.append(asyncio.ensure_future(demo_loop()))

    app.state.clients = clients
    app.state.tasks = tasks
    log.info("ArbiScope arrancado: %d streams + detección reactiva + difusión",
             len(clients))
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
        demo_sim.close()
        log.info("apagado completo")


app = FastAPI(title="ArbiScope", version="1.0", lifespan=lifespan)


# --------------------------------------------------------------------------- #
# Endpoints.                                                                  #
# --------------------------------------------------------------------------- #
@app.get("/health")
async def health() -> JSONResponse:
    now = time.time()
    fresh = state.fresh_books(now, cfg.stale_after_sec)
    return JSONResponse({
        "status": "ok",
        "connected": {ex: state.get(ex).connected for ex in cfg.exchanges},
        "fresh": {ex: (ex in fresh) for ex in cfg.exchanges},
        "detection_latency_ms": latency.stats(),
        "dashboard_clients": manager.count,
        "trades": simulator.num_trades,
        "triangular_trades": simulator.num_tri_trades,
        "demo": {"enabled": demo_enabled, "trades": demo_sim.num_trades,
                 "tri_trades": demo_sim.num_tri_trades},
    })


@app.post("/mode")
async def set_mode(payload: dict = Body(...)) -> JSONResponse:
    """Cambia el modo de costes (toggle del dashboard) y reinicia la simulación.

    ``{"mode": "real"}``    -> comisiones reales; solo ejecuta beneficio NETO > 0.
    ``{"mode": "charity"}`` -> costes a cero; ejecuta todo cruce (modo demo).

    Resetea wallets, métricas y circuit breaker para que cada modo arranque
    como un experimento limpio en ~100 USD.
    """
    mode = (payload or {}).get("mode")
    if mode not in ("real", "charity"):
        return JSONResponse(
            {"error": "modo inválido; usa 'real' o 'charity'"}, status_code=400
        )
    cfg.apply_mode(mode)
    simulator.reset()
    risk.reset()
    log.info("modo -> %s (fees=%s, retiro=%s BTC)",
             mode, cfg.taker_fees, cfg.withdrawal_btc)
    return JSONResponse({"status": "ok", "mode": mode})


@app.post("/demo")
async def set_demo(payload: dict = Body(...)) -> JSONResponse:
    """Activa/desactiva el carril DEMO sintético (Task 2).

    ``{"enabled": true}``  -> empieza a inyectar dislocaciones SIMULADAS y a
                              ejecutar el pipeline completo en un sandbox aparte.
    ``{"enabled": false}`` -> detiene la síntesis y deja el sandbox limpio.

    El carril demo NO toca el estado real ni el simulador real: usa su propio
    MarketState y un Simulator con BD en memoria. Existe solo para DEMOSTRAR el
    pipeline cuando el mercado real (correctamente) no ofrece beneficio neto.
    """
    global demo_enabled, _demo_last_trade
    enabled = bool((payload or {}).get("enabled"))
    demo_enabled = enabled
    demo_sim.reset()          # cada activación arranca como experimento limpio
    _demo_last_trade = None
    log.info("carril DEMO -> %s", "ON" if enabled else "OFF")
    return JSONResponse({"status": "ok", "enabled": demo_enabled})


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
