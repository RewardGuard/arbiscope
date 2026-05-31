"""Configuración central de ArbiScope.

Todos los parámetros económicos del sistema viven aquí: comisiones, umbrales,
capital y parámetros de riesgo. Están deliberadamente centralizados y
documentados para que el jurado pueda auditar (y editar) las suposiciones que
hay detrás del cálculo de rentabilidad neta.

Las comisiones son *tier base* spot (2026) y son CONSERVADORAS a propósito: si
algo, sobreestimamos los costes. Eso es coherente con el criterio del hackathon
(honestidad del cálculo neto): preferimos rechazar una oportunidad dudosa que
declarar un beneficio que no existe.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Dict


# --------------------------------------------------------------------------- #
# Comisiones taker por exchange (fracción, no porcentaje).                     #
# EDITABLE: ajusta a tu tier real. Usamos taker porque un arbitraje cruza el   #
# spread en AMBAS piernas (compra a ask, vende a bid) => siempre taker.        #
# --------------------------------------------------------------------------- #
# Comisiones taker por defecto = tier base spot conservador (0.10%). Esta es la
# tesis HONESTA del proyecto: con costes reales casi todo cruce bruto se rechaza.
# El toggle del dashboard puede ponerlas a cero ("charity") como vista "y si no
# hubiera comisiones", pero el DEFAULT es siempre el modo riguroso.
TAKER_FEES: Dict[str, float] = {
    "binance": 0.0010,  # 0.075% con descuento BNB; 0.10% sin BNB (conservador)
    "okx":     0.0010,  # 0.08% maker / 0.10% taker
    "bybit":   0.0010,  # 0.10% maker/taker
}

# Coste de retiro de BTC on-chain usado como referencia para el rebalanceo.
# EDITABLE: depende de la red y del exchange. 0.0004 BTC es un valor habitual.
WITHDRAWAL_BTC: float = 0.0004


# --------------------------------------------------------------------------- #
# Presets para el toggle del dashboard (con/sin comisiones).                  #
#   * "real":    tier taker conservador (0.10%) + retiro habitual. SOLO se     #
#                ejecutan los cruces con beneficio NETO real (>0 tras costes).  #
#   * "charity": costes a cero. Todo cruce bruto se ejecuta y el capital solo  #
#                puede crecer (modo demostración visual).                       #
# Se aplican en caliente con Config.apply_mode(); el motor y el simulador los   #
# recogen en el siguiente tick.                                                 #
# --------------------------------------------------------------------------- #
MODE_PRESETS: Dict[str, Dict[str, float]] = {
    "real":    {"taker_fee": 0.0010, "withdrawal_btc": 0.0004},
    "charity": {"taker_fee": 0.0,    "withdrawal_btc": 0.0},
}


@dataclass
class Config:
    """Parámetros de simulación y de riesgo.

    Se instancia una sola vez (ver ``config.CONFIG``) y se inyecta en el motor,
    el simulador y el gestor de riesgo. Mantener todo en un dataclass facilita
    pruebas (puedes crear una Config alternativa) y deja explícitas las unidades.
    """

    # --- Símbolo y exchanges --------------------------------------------- #
    symbol: str = "BTC/USDT"
    exchanges: tuple = ("binance", "okx", "bybit")

    # --- Comisiones (referencias a las constantes de arriba) -------------- #
    taker_fees: Dict[str, float] = field(default_factory=lambda: dict(TAKER_FEES))
    withdrawal_btc: float = WITHDRAWAL_BTC
    # Modo activo del toggle del dashboard ("real" o "charity"). Por defecto
    # "real": comisiones reales -> solo se ejecuta beneficio NETO genuino.
    mode: str = "real"

    # --- Capital y fondeo de wallets ------------------------------------- #
    # Capital total simulado (USDT). Se reparte en partes iguales entre los N
    # exchanges y, dentro de cada uno, mitad en USDT y mitad en BTC, porque un
    # arbitraje necesita liquidez en AMBOS activos a cada lado (wallets
    # pre-fondeadas; ver simulator.py y el README para el porqué).
    capital_inicial_usdt: float = 100.0  # MODO DEMO "CHARITY": 100 USD para verlos crecer
    # Precio de referencia para fondear la pierna BTC al arrancar (antes de
    # tener cotización en vivo). Cercano al precio BTC en vivo para que el valor
    # inicial de la cartera arranque en ~100 USD. EDITABLE; solo afecta al fondeo.
    reference_price_usdt: float = 73_500.0

    # --- Umbral de ejecución --------------------------------------------- #
    # Beneficio NETO mínimo (USDT) para marcar una oportunidad como ejecutable.
    # La regla del proyecto es "neto > 0 tras TODOS los costes". Subir este
    # umbral añade margen de seguridad (exige beneficio por encima del ruido).
    umbral_profit_neto_usdt: float = 0.0

    # --- Modelo de slippage / profundidad -------------------------------- #
    # Los canales públicos pedidos (bookTicker / books5 / orderbook.1) dan sobre
    # todo el TOP del libro. Para volumen que excede la cantidad del primer
    # nivel modelamos un impacto de precio lineal. Es una suposición explícita
    # y editable; ver simulator.walk_book y el README ("Limitaciones honestas").
    # Unidad: fracción de impacto de precio por BTC ejecutado más allá del L1.
    slippage_impact_pct_per_btc: float = 0.0005  # 5 bps por BTC

    # --- Rebalanceo ------------------------------------------------------- #
    # Tamaño de lote (BTC) que asumimos por transferencia al rebalancear. El
    # coste por retiro (withdrawal_btc) es fijo, así que el coste por BTC movido
    # = withdrawal_btc / rebalance_batch_btc. El motor usa este coste PRORRATEADO
    # para decidir; el simulador realiza el coste DISCRETO al transferir de
    # verdad (ver README).
    rebalance_batch_btc: float = 1.0

    # --- Límites de exposición ------------------------------------------- #
    # Exposición máxima por operación como fracción del capital total.
    max_exposicion_pct: float = 0.20

    # --- Circuit breaker (risk.py) --------------------------------------- #
    max_consecutive_losses: int = 3          # N pérdidas seguidas => pausa
    circuit_price_move_pct: float = 0.02     # 2% de movimiento => pausa
    circuit_window_sec: float = 60.0         # ventana para medir el movimiento
    circuit_cooldown_sec: float = 30.0       # auto-reanudar tras enfriarse

    # --- Frescura de datos / bucle --------------------------------------- #
    # Una cotización más vieja que esto se considera obsoleta y NO se usa para
    # detectar oportunidades (degradación elegante si un stream se atasca).
    stale_after_sec: float = 5.0
    # Periodo del bucle del motor (s). 0.5s = 2 escaneos/seg, suficiente para un
    # dashboard fluido sin saturar CPU ni SQLite.
    tick_interval_sec: float = 0.5

    # --- Persistencia ----------------------------------------------------- #
    db_path: str = "arbiscope.db"
    # Persistir también oportunidades RECHAZADas con spread bruto > 0 (los
    # "casi"). Útil para demostrar el filtrado; ponlo en False si la BD crece.
    persist_rejected: bool = True

    # --- Reconexión WebSocket -------------------------------------------- #
    ws_backoff_initial_sec: float = 1.0
    ws_backoff_max_sec: float = 30.0

    def apply_mode(self, mode: str) -> None:
        """Aplica un preset de costes (toggle del dashboard).

        Muta ``taker_fees`` y ``withdrawal_btc`` in situ para que el motor y el
        simulador, que comparten esta misma instancia, recojan los nuevos costes
        en el siguiente tick. Lanza ``KeyError`` si el modo no existe.
        """
        preset = MODE_PRESETS[mode]
        for ex in self.taker_fees:
            self.taker_fees[ex] = preset["taker_fee"]
        self.withdrawal_btc = preset["withdrawal_btc"]
        self.mode = mode

    def per_exchange_funding(self) -> Dict[str, Dict[str, float]]:
        """Reparte el capital inicial en wallets pre-fondeadas.

        Devuelve ``{exchange: {"USDT": x, "BTC": y}}`` con mitad del capital
        asignado a cada exchange colocado en USDT y la otra mitad en BTC
        (valorada al ``reference_price_usdt``).
        """
        n = len(self.exchanges)
        usdt_side = self.capital_inicial_usdt / (2 * n)
        btc_side = usdt_side / self.reference_price_usdt
        return {
            ex: {"USDT": usdt_side, "BTC": btc_side}
            for ex in self.exchanges
        }


# Instancia única usada por toda la aplicación.
CONFIG = Config()
