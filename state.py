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

    def set_connected(self, exchange: str, connected: bool, status: str) -> None:
        """Marca el estado de conexión y un texto de estado para el dashboard."""
        book = self._books[exchange]
        book.connected = connected
        book.last_status = status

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
