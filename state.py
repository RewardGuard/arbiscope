"""Estado de mercado compartido en memoria.

Este módulo define la ÚNICA fuente de verdad sobre el libro de órdenes en vivo.
Cada cliente WebSocket (uno por exchange) escribe aquí; el motor y el endpoint
``/ws`` leen de aquí. Vive en memoria del proceso a propósito (ver README:
"por qué un solo worker"): un segundo worker tendría su propia copia y rompería
la consistencia entre la detección y la simulación.

Como todo corre en un único hilo de asyncio, no hacen falta locks: las
operaciones sobre dict son atómicas respecto a otras corrutinas (no hay
preemption entre ``await``-s dentro de una misma sección síncrona).
"""

from __future__ import annotations

import time
from dataclasses import dataclass, asdict
from typing import Dict, Optional


@dataclass
class BookTop:
    """Top-of-book de un exchange para el símbolo configurado.

    Coincide con el esquema pedido en el enunciado:
    ``{bid, ask, bid_qty, ask_qty, ts}`` más banderas de salud de conexión.
    """

    bid: float = 0.0
    ask: float = 0.0
    bid_qty: float = 0.0
    ask_qty: float = 0.0
    ts: float = 0.0            # epoch seg. del último dato de mercado recibido
    connected: bool = False    # ¿hay socket abierto ahora mismo?
    last_status: str = "init"  # texto legible para el dashboard / logs

    def is_fresh(self, now: float, stale_after: float) -> bool:
        """¿El dato es lo bastante reciente para operar con él?"""
        return (
            self.connected
            and self.bid > 0.0
            and self.ask > 0.0
            and (now - self.ts) <= stale_after
        )


class MarketState:
    """Contenedor de los ``BookTop`` de todos los exchanges."""

    def __init__(self, exchanges) -> None:
        self._books: Dict[str, BookTop] = {ex: BookTop() for ex in exchanges}
        # --- Notificación reactiva (Task 1: detección por evento) ---------- #
        # Un cliente WS llama update_quote() y, si hay un Event enlazado, lo
        # dispara para despertar el bucle de detección. Es opcional: en los
        # auto-tests (sin event loop) queda a None y update_quote sigue siendo
        # un simple write síncrono.
        self._dirty_event = None          # type: Optional["object"]
        self._dirty_armed = True          # ¿el próximo update inicia un lote nuevo?
        self._first_dirty_ts = 0.0        # ts del update más antiguo sin procesar
        self.last_update_ts = 0.0         # ts del último update (cualquier exchange)

    # --- Escritura (la usan los clientes WS) ----------------------------- #
    def update_quote(
        self,
        exchange: str,
        bid: float,
        ask: float,
        bid_qty: float,
        ask_qty: float,
        ts: Optional[float] = None,
    ) -> None:
        """Actualiza la cotización top-of-book de un exchange."""
        book = self._books[exchange]
        book.bid = bid
        book.ask = ask
        book.bid_qty = bid_qty
        book.ask_qty = ask_qty
        book.ts = ts if ts is not None else time.time()
        self.last_update_ts = book.ts

        # Despertar al bucle de detección (si hay uno enlazado). El primer update
        # de un lote fija el ts de referencia para medir la latencia real: cuánto
        # esperó el dato más antiguo desde su recepción hasta ser evaluado.
        if self._dirty_event is not None:
            if self._dirty_armed:
                self._first_dirty_ts = book.ts
                self._dirty_armed = False
            self._dirty_event.set()

    def set_connected(self, exchange: str, connected: bool, status: str) -> None:
        """Marca el estado de conexión y un texto de estado para el dashboard."""
        book = self._books[exchange]
        book.connected = connected
        book.last_status = status

    # --- Notificación reactiva (Task 1) --------------------------------- #
    def bind_update_event(self, event) -> None:
        """Enlaza un ``asyncio.Event`` que se dispara en cada update de libro."""
        self._dirty_event = event

    def consume_trigger(self) -> float:
        """Cierra el lote actual y devuelve el ts del update más antiguo de él.

        Lo llama el bucle de detección justo antes de evaluar: limpia el evento,
        re-arma el seguimiento para el siguiente lote y devuelve el timestamp de
        recepción contra el que medir la latencia de detección.
        """
        ts = self._first_dirty_ts
        if self._dirty_event is not None:
            self._dirty_event.clear()
        self._dirty_armed = True
        return ts

    # --- Lectura (las usan el motor y el dashboard) ---------------------- #
    def get(self, exchange: str) -> BookTop:
        return self._books[exchange]

    def fresh_books(self, now: float, stale_after: float) -> Dict[str, BookTop]:
        """Solo los libros conectados, con dato y no obsoletos."""
        return {
            ex: b
            for ex, b in self._books.items()
            if b.is_fresh(now, stale_after)
        }

    def snapshot(self) -> Dict[str, dict]:
        """Copia serializable (para enviar por el WebSocket del dashboard)."""
        return {ex: asdict(b) for ex, b in self._books.items()}
