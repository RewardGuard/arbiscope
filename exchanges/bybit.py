"""Cliente WebSocket de Bybit (spot).

Canal: ``orderbook.1.<SYMBOL>`` -> mejor bid/ask (1 nivel). Para el triangular
(Task 3) suscribimos los tres símbolos del ciclo:

    orderbook.1.BTCUSDT  (también alimenta la detección espacial)
    orderbook.1.ETHUSDT
    orderbook.1.ETHBTC

Bybit envía un ``snapshot`` inicial y luego ``delta``s; en un delta, un lado
vacío significa "sin cambios" y una cantidad 0 significa "nivel borrado".
Mantenemos el último valor conocido POR SÍMBOLO y solo actualizamos el lado que
llega con cantidad > 0.

Bybit cierra a los 20 s sin actividad: enviamos ``{"op":"ping"}`` como heartbeat.

Formato de dato::

    {"topic":"orderbook.1.BTCUSDT","type":"snapshot"|"delta","ts":...,
     "data":{"s":"BTCUSDT","b":[[px,sz]],"a":[[px,sz]],...}}
"""

from __future__ import annotations

import json

from exchanges.base import ExchangeClient

# Símbolo del exchange -> clave canónica del estado.
_SYMBOLS = {
    "BTCUSDT": "BTC/USDT",
    "ETHUSDT": "ETH/USDT",
    "ETHBTC": "ETH/BTC",
}


class BybitClient(ExchangeClient):
    name = "bybit"
    url = "wss://stream.bybit.com/v5/public/spot"

    def __init__(self, state, **kwargs) -> None:
        kwargs.setdefault("heartbeat_interval", 20.0)
        kwargs.setdefault("heartbeat_message", {"op": "ping"})
        super().__init__(state, **kwargs)
        # Últimos valores conocidos POR SÍMBOLO: los deltas pueden traer un lado.
        self._last = {sym: {"bid": 0.0, "bid_qty": 0.0, "ask": 0.0, "ask_qty": 0.0}
                      for sym in _SYMBOLS.values()}

    async def subscribe(self, ws) -> None:
        await ws.send(json.dumps({
            "op": "subscribe",
            "args": [f"orderbook.1.{sym}" for sym in _SYMBOLS],
        }))

    async def handle_message(self, raw: str) -> None:
        msg = json.loads(raw)

        # Respuestas de control: suscripción y pong del heartbeat.
        if msg.get("op") in ("subscribe", "ping", "pong"):
            return
        topic = msg.get("topic")
        if not topic:
            return
        data = msg.get("data") or {}
        symbol = _SYMBOLS.get(data.get("s"))
        if symbol is None:
            return

        last = self._last[symbol]
        bids = data.get("b") or []
        asks = data.get("a") or []

        # Actualiza solo el lado presente con cantidad > 0 (gestión de deltas).
        if bids:
            px, sz = float(bids[0][0]), float(bids[0][1])
            if sz > 0:
                last["bid"], last["bid_qty"] = px, sz
        if asks:
            px, sz = float(asks[0][0]), float(asks[0][1])
            if sz > 0:
                last["ask"], last["ask_qty"] = px, sz

        if last["bid"] > 0 and last["ask"] > 0:
            self.publish(
                symbol,
                bid=last["bid"],
                ask=last["ask"],
                bid_qty=last["bid_qty"],
                ask_qty=last["ask_qty"],
            )
