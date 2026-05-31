"""Gestión de riesgo: circuit breaker y límites de exposición.

Dos controles independientes:

1. **Circuit breaker.** Pausa la EJECUCIÓN (no la detección) si:
   * se encadenan N operaciones perdedoras seguidas, o
   * el precio de referencia se mueve más de X% dentro de una ventana corta
     (señal de volatilidad/dislocación anómala donde es fácil perder).
   Tras un periodo de enfriamiento se reanuda solo. También puede reanudarse a
   mano. El estado se expone al dashboard.

2. **Límite de exposición por operación.** Tope al notional de cada operación
   como fracción del capital. Se expone como función pura
   (:func:`max_exposure_qty`) que usa el motor al dimensionar el volumen, de modo
   que la regla vive en un único sitio.
"""

from __future__ import annotations

import time
from collections import deque
from typing import Deque, Optional, Tuple

from config import Config


def max_exposure_qty(cfg: Config, price: float) -> float:
    """Volumen máximo (BTC) permitido en una operación según el límite de exposición."""
    if price <= 0:
        return 0.0
    return (cfg.max_exposicion_pct * cfg.capital_inicial_usdt) / price


class RiskManager:
    """Circuit breaker con auto-reanudación y registro de estado."""

    def __init__(self, cfg: Config) -> None:
        self.cfg = cfg
        self.consecutive_losses = 0
        self.paused = False
        self.pause_reason = ""
        self.paused_until = 0.0
        self.trip_count = 0
        # Ventana de precios (ts, precio) para detectar movimientos bruscos.
        self._prices: Deque[Tuple[float, float]] = deque()
        self._last_move_pct = 0.0

    # ------------------------------------------------------------------ #
    # Consultas                                                          #
    # ------------------------------------------------------------------ #
    def allow_trade(self, now: Optional[float] = None) -> bool:
        """¿Se permite ejecutar ahora? Reanuda automáticamente tras el cooldown."""
        now = now if now is not None else time.time()
        if self.paused and now >= self.paused_until:
            self.resume()
        return not self.paused

    # ------------------------------------------------------------------ #
    # Eventos                                                            #
    # ------------------------------------------------------------------ #
    def register_trade(self, pnl: float, now: Optional[float] = None) -> None:
        """Actualiza la racha de pérdidas y dispara el breaker si procede."""
        now = now if now is not None else time.time()
        if pnl <= 0:
            self.consecutive_losses += 1
        else:
            self.consecutive_losses = 0
        if self.consecutive_losses >= self.cfg.max_consecutive_losses:
            self.trip(
                f"{self.consecutive_losses} operaciones perdedoras seguidas", now
            )

    def observe_price(self, price: float, now: Optional[float] = None) -> None:
        """Registra un precio de referencia y comprueba el movimiento en ventana."""
        now = now if now is not None else time.time()
        if price <= 0:
            return
        self._prices.append((now, price))
        # Descartar lo que cae fuera de la ventana.
        window = self.cfg.circuit_window_sec
        while self._prices and (now - self._prices[0][0]) > window:
            self._prices.popleft()
        if len(self._prices) >= 2:
            lo = min(p for _, p in self._prices)
            hi = max(p for _, p in self._prices)
            self._last_move_pct = (hi - lo) / lo if lo > 0 else 0.0
            if self._last_move_pct > self.cfg.circuit_price_move_pct:
                self.trip(
                    f"movimiento de precio {self._last_move_pct:.2%} "
                    f"en {int(window)}s", now,
                )

    # ------------------------------------------------------------------ #
    # Transiciones                                                       #
    # ------------------------------------------------------------------ #
    def trip(self, reason: str, now: Optional[float] = None) -> None:
        """Activa el circuit breaker (idempotente mientras siga pausado)."""
        now = now if now is not None else time.time()
        if not self.paused:
            self.paused = True
            self.pause_reason = reason
            self.paused_until = now + self.cfg.circuit_cooldown_sec
            self.trip_count += 1

    def resume(self) -> None:
        """Reanuda la ejecución y resetea la racha de pérdidas."""
        self.paused = False
        self.pause_reason = ""
        self.consecutive_losses = 0

    def reset(self) -> None:
        """Reinicia el estado del breaker (para el toggle de modo del dashboard)."""
        self.consecutive_losses = 0
        self.paused = False
        self.pause_reason = ""
        self.paused_until = 0.0
        self.trip_count = 0
        self._prices.clear()
        self._last_move_pct = 0.0

    def status(self) -> dict:
        return {
            "paused": self.paused,
            "reason": self.pause_reason,
            "paused_until": self.paused_until,
            "cooldown_remaining": max(0.0, self.paused_until - time.time()) if self.paused else 0.0,
            "consecutive_losses": self.consecutive_losses,
            "trip_count": self.trip_count,
            "last_price_move_pct": self._last_move_pct,
            "max_consecutive_losses": self.cfg.max_consecutive_losses,
            "circuit_price_move_pct": self.cfg.circuit_price_move_pct,
        }


# --------------------------------------------------------------------------- #
# Auto-test: `python risk.py`                                                 #
# --------------------------------------------------------------------------- #
if __name__ == "__main__":
    from config import Config

    cfg = Config(max_consecutive_losses=3, circuit_price_move_pct=0.02,
                 circuit_window_sec=60, circuit_cooldown_sec=2)
    rm = RiskManager(cfg)
    t = 1000.0

    print("== Racha de pérdidas ==")
    for i in range(3):
        rm.register_trade(-5.0, now=t)
        print(f"  pérdida #{i+1}: paused={rm.paused} reason={rm.pause_reason!r}")
    print(f"  allow_trade en t={t}: {rm.allow_trade(now=t)}")
    print(f"  allow_trade tras cooldown (t={t+3}): {rm.allow_trade(now=t + 3)}")

    print("\n== Movimiento de precio ==")
    rm2 = RiskManager(cfg)
    rm2.observe_price(74000, now=t)
    rm2.observe_price(72000, now=t + 5)  # -2.7% > 2%
    print(f"  paused={rm2.paused} reason={rm2.pause_reason!r} "
          f"move={rm2._last_move_pct:.2%}")
