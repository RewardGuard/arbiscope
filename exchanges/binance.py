"""Cliente WebSocket de Binance (spot).

Canal: ``<symbol>@bookTicker`` -> mejor bid/ask y cantidades en cada cambio del
top del libro. No requiere mensaje de suscripción (los streams van embebidos en
la URL) ni API key.

Para el arbitraje TRIANGULAR (Task 3) usamos el endpoint de STREAMS COMBINADOS
(``/stream?streams=...``), que multiplexa varios pares en una sola conexión y
envuelve cada dato como ``{"stream": "...", "data": {...}}``. Suscribimos:

    btcusdt@bookTicker  (también alimenta la detección espacial)
    ethusdt@bookTicker
    ethbtc@bookTicker

Formato del dato interno::

    {"u":..,"s":"BTCUSDT","b":"..","B":"..","a":"..","A":".."}

donde b/B = bid precio/cantidad y a/A = ask precio/cantidad.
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


class BinanceClient(ExchangeClient):
    name = "binance"
    url = ("wss://stream.binance.com:9443/stream?streams="
           "btcusdt@bookTicker/ethusdt@bookTicker/ethbtc@bookTicker")

    async def handle_message(self, raw: str) -> None:
        msg = json.loads(raw)
        # Streams combinados: el dato real viene bajo "data".
        data = msg.get("data", msg)
        symbol = _SYMBOLS.get(data.get("s"))
        if symbol is None:
            return
        # bookTicker no trae timestamp; usamos hora de recepción para que la
        # "frescura" use un único reloj local.
        self.publish(
            symbol,
            bid=float(data["b"]),
            ask=float(data["a"]),
            bid_qty=float(data["B"]),
            ask_qty=float(data["A"]),
        )
