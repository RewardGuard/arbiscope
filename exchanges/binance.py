"""Cliente WebSocket de Binance (spot, BTC/USDT).

Canal: ``btcusdt@bookTicker`` -> empuja el mejor bid/ask y sus cantidades en
cada cambio del top del libro. No requiere mensaje de suscripción (el stream va
embebido en la URL) ni API key.

Formato de mensaje::

    {"u":400900217,"s":"BTCUSDT","b":"...","B":"...","a":"...","A":"..."}

donde b/B = bid precio/cantidad y a/A = ask precio/cantidad.
"""

from __future__ import annotations

import json

from exchanges.base import ExchangeClient


class BinanceClient(ExchangeClient):
    name = "binance"
    url = "wss://stream.binance.com:9443/ws/btcusdt@bookTicker"

    async def handle_message(self, raw: str) -> None:
        msg = json.loads(raw)
        # bookTicker no trae timestamp; usamos hora de recepción (ts=None) para
        # que el cálculo de "frescura" use un único reloj local.
        self.state.update_quote(
            self.name,
            bid=float(msg["b"]),
            ask=float(msg["a"]),
            bid_qty=float(msg["B"]),
            ask_qty=float(msg["A"]),
        )
