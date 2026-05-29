"""Cliente WebSocket de Bybit (spot, BTCUSDT).

Canal: ``orderbook.1.BTCUSDT`` -> mejor bid/ask (1 nivel). Bybit envía un
``snapshot`` inicial y luego ``delta``s; en un delta, un lado vacío significa
"sin cambios" y una cantidad 0 significa "nivel borrado". Mantenemos el último
valor conocido y solo actualizamos el lado que llega con cantidad > 0.

Bybit cierra a los 20 s sin actividad: enviamos ``{"op":"ping"}`` como heartbeat.

Formato de dato::

    {"topic":"orderbook.1.BTCUSDT","type":"snapshot"|"delta","ts":...,
     "data":{"s":"BTCUSDT","b":[[px,sz]],"a":[[px,sz]],...}}
"""

from __future__ import annotations

import json

from exchanges.base import ExchangeClient


class BybitClient(ExchangeClient):
    name = "bybit"
    url = "wss://stream.bybit.com/v5/public/spot"

    def __init__(self, state, **kwargs) -> None:
        kwargs.setdefault("heartbeat_interval", 20.0)
        kwargs.setdefault("heartbeat_message", {"op": "ping"})
        super().__init__(state, **kwargs)
        # Últimos valores conocidos: los deltas pueden traer un solo lado.
        self._bid = 0.0
        self._bid_qty = 0.0
        self._ask = 0.0
        self._ask_qty = 0.0

    async def subscribe(self, ws) -> None:
        await ws.send(json.dumps({
            "op": "subscribe",
            "args": ["orderbook.1.BTCUSDT"],
        }))

    async def handle_message(self, raw: str) -> None:
        msg = json.loads(raw)

        # Respuestas de control: suscripción y pong del heartbeat.
        if msg.get("op") in ("subscribe", "ping", "pong"):
            return
        if "topic" not in msg:
            return

        data = msg.get("data") or {}
        bids = data.get("b") or []
        asks = data.get("a") or []

        # Actualiza solo el lado presente con cantidad > 0 (gestión de deltas).
        if bids:
            px, sz = float(bids[0][0]), float(bids[0][1])
            if sz > 0:
                self._bid, self._bid_qty = px, sz
        if asks:
            px, sz = float(asks[0][0]), float(asks[0][1])
            if sz > 0:
                self._ask, self._ask_qty = px, sz

        if self._bid > 0 and self._ask > 0:
            self.state.update_quote(
                self.name,
                bid=self._bid,
                ask=self._ask,
                bid_qty=self._bid_qty,
                ask_qty=self._ask_qty,
            )
