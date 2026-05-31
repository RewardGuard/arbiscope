"""Cliente WebSocket base con reconexión y heartbeat.

Cada exchange hereda de :class:`ExchangeClient` y solo implementa:

* ``subscribe(ws)``  -> envía el mensaje de suscripción (si hace falta).
* ``handle_message(raw)`` -> parsea un mensaje y actualiza ``MarketState``.

La clase base se encarga de lo aburrido pero crítico: bucle de reconexión con
backoff exponencial, heartbeats a nivel de aplicación (OKX/Bybit cierran la
conexión si no hay actividad), logging del estado y apagado limpio. Si un
exchange no conecta, su tarea sigue reintentando sin tumbar al resto
(degradación elegante).
"""

from __future__ import annotations

import asyncio
import json
import logging
from typing import Optional, Union

import websockets

from state import MarketState


class ExchangeClient:
    """Cliente WS persistente para un único exchange."""

    name: str = "base"
    url: str = ""

    def __init__(
        self,
        state: MarketState,
        *,
        multistate=None,
        backoff_initial: float = 1.0,
        backoff_max: float = 30.0,
        heartbeat_interval: Optional[float] = None,
        heartbeat_message: Optional[Union[str, dict]] = None,
    ) -> None:
        self.state = state
        # Estado multi-símbolo opcional para el arbitraje triangular (Task 3).
        # Si es None, el cliente se comporta como antes (solo BTC/USDT espacial).
        self.multistate = multistate
        self.backoff_initial = backoff_initial
        self.backoff_max = backoff_max
        self.heartbeat_interval = heartbeat_interval
        self.heartbeat_message = heartbeat_message
        self.log = logging.getLogger(f"arbiscope.ws.{self.name}")
        self._stop = asyncio.Event()

    # ------------------------------------------------------------------ #
    # A implementar por cada subclase                                    #
    # ------------------------------------------------------------------ #
    async def subscribe(self, ws) -> None:
        """Envía el/los mensaje(s) de suscripción. Override si hace falta."""
        return None

    async def handle_message(self, raw: str) -> None:
        """Parsea un mensaje del socket y actualiza el estado compartido."""
        raise NotImplementedError

    # ------------------------------------------------------------------ #
    # Publicación de cotizaciones (un único punto de escritura)          #
    # ------------------------------------------------------------------ #
    def publish(self, symbol: str, bid: float, ask: float,
                bid_qty: float, ask_qty: float) -> None:
        """Escribe un top-of-book en el/los estado(s) compartido(s).

        BTC/USDT alimenta el ``MarketState`` espacial (comportamiento de siempre).
        Cualquier símbolo del triángulo alimenta el ``MultiBookState`` si existe.
        Así un mismo cliente sirve a la detección espacial y a la triangular sin
        duplicar conexiones de más de lo necesario.
        """
        if symbol == "BTC/USDT":
            self.state.update_quote(self.name, bid, ask, bid_qty, ask_qty)
        if self.multistate is not None:
            self.multistate.update_quote(self.name, symbol, bid, ask, bid_qty, ask_qty)

    def _mark_connected(self, connected: bool, status: str) -> None:
        self.state.set_connected(self.name, connected, status)
        if self.multistate is not None:
            self.multistate.set_connected(self.name, connected, status)

    # ------------------------------------------------------------------ #
    # Infraestructura común                                              #
    # ------------------------------------------------------------------ #
    def stop(self) -> None:
        """Pide el apagado del bucle de reconexión."""
        self._stop.set()

    async def _heartbeat(self, ws) -> None:
        """Envía pings a nivel de aplicación mientras el socket esté abierto."""
        msg = self.heartbeat_message
        payload = json.dumps(msg) if isinstance(msg, dict) else msg
        try:
            while True:
                await asyncio.sleep(self.heartbeat_interval)
                if payload is not None:
                    await ws.send(payload)
        except (asyncio.CancelledError, websockets.exceptions.ConnectionClosed):
            return

    async def run(self) -> None:
        """Bucle principal: conectar, suscribir, consumir, reconectar.

        Nunca lanza hacia arriba salvo ``CancelledError`` (apagado). Cualquier
        otro fallo se traduce en un backoff y un reintento, de modo que un
        exchange caído no afecta a los demás.
        """
        backoff = self.backoff_initial
        while not self._stop.is_set():
            hb_task: Optional[asyncio.Task] = None
            try:
                self.log.info("conectando a %s", self.url)
                self._mark_connected(False, "connecting")
                # ping_interval=None: gestionamos el keepalive nosotros (algunos
                # exchanges esperan un ping a nivel de aplicación, no de protocolo).
                async with websockets.connect(
                    self.url,
                    ping_interval=None,
                    open_timeout=10,
                    close_timeout=5,
                    max_queue=256,
                ) as ws:
                    await self.subscribe(ws)
                    self._mark_connected(True, "connected")
                    self.log.info("conectado a %s", self.name)
                    backoff = self.backoff_initial  # reset tras éxito

                    if self.heartbeat_interval:
                        hb_task = asyncio.ensure_future(self._heartbeat(ws))

                    async for raw in ws:
                        if self._stop.is_set():
                            break
                        try:
                            await self.handle_message(raw)
                        except Exception:  # nunca dejar caer el socket por un mensaje raro
                            self.log.exception("error parseando mensaje en %s", self.name)

            except asyncio.CancelledError:
                self._mark_connected(False, "stopped")
                raise
            except Exception as exc:  # noqa: BLE001 - queremos capturarlo todo
                self._mark_connected(False, f"error: {exc!s}"[:80])
                self.log.warning("%s desconectado: %s (reintento en %.1fs)",
                                 self.name, exc, backoff)
            finally:
                if hb_task is not None:
                    hb_task.cancel()

            if self._stop.is_set():
                break
            # Backoff exponencial con techo.
            try:
                await asyncio.wait_for(self._stop.wait(), timeout=backoff)
            except asyncio.TimeoutError:
                pass
            backoff = min(backoff * 2, self.backoff_max)

        self._mark_connected(False, "stopped")
        self.log.info("bucle de %s detenido", self.name)
