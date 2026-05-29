"""Clientes WebSocket, uno por exchange.

Cada cliente escribe el top-of-book en el ``MarketState`` compartido. Se
exponen aquí para que ``main.py`` los instancie sin conocer los módulos
internos.
"""

from __future__ import annotations

from exchanges.base import ExchangeClient
from exchanges.binance import BinanceClient
from exchanges.okx import OKXClient
from exchanges.bybit import BybitClient

# Orden = el del enunciado. main.py itera sobre esto para lanzar las tareas.
CLIENT_CLASSES = (BinanceClient, OKXClient, BybitClient)

__all__ = [
    "ExchangeClient",
    "BinanceClient",
    "OKXClient",
    "BybitClient",
    "CLIENT_CLASSES",
]
