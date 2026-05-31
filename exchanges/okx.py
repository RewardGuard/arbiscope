"""Cliente WebSocket de OKX (spot).

Canal: ``books5`` -> snapshot de los 5 mejores niveles cada 100 ms. Usamos el
primer nivel como top-of-book. Para el triangular (Task 3) suscribimos los tres
instrumentos del ciclo en un solo mensaje:

    BTC-USDT  (también alimenta la detección espacial)
    ETH-USDT
    ETH-BTC

OKX cierra la conexión si pasan ~30 s sin tráfico, así que enviamos un ping
("ping" en texto plano, responde "pong") como heartbeat de aplicación.

Formato de dato::

    {"arg":{"channel":"books5","instId":"BTC-USDT"},
     "data":[{"asks":[[px,sz,_,_], ...],"bids":[[px,sz,_,_], ...],"ts":"..."}]}
"""

from __future__ import annotations

import json

from exchanges.base import ExchangeClient

# instId del exchange -> clave canónica del estado.
_SYMBOLS = {
    "BTC-USDT": "BTC/USDT",
    "ETH-USDT": "ETH/USDT",
    "ETH-BTC": "ETH/BTC",
}


class OKXClient(ExchangeClient):
    name = "okx"
    url = "wss://ws.okx.com:8443/ws/v5/public"

    def __init__(self, state, **kwargs) -> None:
        # Heartbeat de aplicación: OKX espera el literal "ping" y responde "pong".
        kwargs.setdefault("heartbeat_interval", 20.0)
        kwargs.setdefault("heartbeat_message", "ping")
        super().__init__(state, **kwargs)

    async def subscribe(self, ws) -> None:
        await ws.send(json.dumps({
            "op": "subscribe",
            "args": [{"channel": "books5", "instId": inst} for inst in _SYMBOLS],
        }))

    async def handle_message(self, raw: str) -> None:
        # La respuesta al ping es el texto "pong" (no es JSON): se ignora.
        if raw == "pong":
            return
        msg = json.loads(raw)

        # Mensajes de control (confirmación de suscripción, errores).
        if "event" in msg:
            if msg.get("event") == "error":
                self.log.warning("OKX error: %s", msg)
            return

        symbol = _SYMBOLS.get((msg.get("arg") or {}).get("instId"))
        if symbol is None:
            return
        data = msg.get("data")
        if not data:
            return
        book = data[0]
        bids = book.get("bids") or []
        asks = book.get("asks") or []
        if not bids or not asks:
            return
        self.publish(
            symbol,
            bid=float(bids[0][0]),
            ask=float(asks[0][0]),
            bid_qty=float(bids[0][1]),
            ask_qty=float(asks[0][1]),
        )
