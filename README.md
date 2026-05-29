# ArbiScope

Sistema de **detección y simulación de arbitraje BTC/USDT** en tiempo real sobre
tres exchanges (Binance, OKX, Bybit). El objetivo del proyecto no es "ganar
dinero": es **calcular la rentabilidad NETA con honestidad**. La inmensa mayoría
de los cruces de libros que parecen una oportunidad ("spread bruto positivo") son
en realidad **negativos** una vez restas comisiones, slippage y rebalanceo — y el
sistema lo demuestra rechazándolos correctamente y mostrando el porqué.

---

## Qué hace

- Mantiene en memoria el *top-of-book* de los 3 exchanges vía **WebSocket público**
  (sin API key), con auto-reconexión y degradación elegante.
- Detecta cruces de libros (ASK de un exchange < BID de otro) y calcula el
  **beneficio neto** restando: comisión taker de **ambas** piernas, **slippage**
  por profundidad del libro y **coste de rebalanceo** prorrateado.
- Solo marca como **EJECUTABLE** lo que tiene neto > umbral; el resto se muestra
  **RECHAZADO con su motivo y desglose de costes**.
- Simula la ejecución con un modelo **realista**: wallets pre-fondeadas en ambos
  lados, fills parciales caminando el libro, y coste de rebalanceo discreto.
- Lleva P&L acumulado, win rate y todo el historial en **SQLite**.
- Empuja todo en vivo a un **dashboard** por un WebSocket propio (`/ws`).

---

## Arquitectura

```
                       ┌──────────────────────────────────────────────┐
                       │        Navegador — dashboard en vivo           │
                       │     static/index.html  ──conecta──►  /ws       │
                       └───────────────────▲────────────────────────────┘
                                           │  push de estado (cada tick, ~0.5s)
   ┌───────────────────────────────────────┴───────────────────────────────┐
   │                 UN SOLO proceso  ·  asyncio  ·  1 worker                │
   │                                                                         │
   │   background tasks (1 por exchange)        ESTADO DE MERCADO            │
   │   ┌───────────────┐                        EN MEMORIA (compartido)      │
   │   │ BinanceClient ─┼──── escribe ─────►  {ex: {bid, ask, bid_qty,        │
   │   │ OKXClient     ─┼──── escribe ─────►        ask_qty, ts, conn}}       │
   │   │ BybitClient   ─┼──── escribe ─────►          │                      │
   │   └───────────────┘                              │ lee                  │
   │      (state.py)                                  ▼                      │
   │                                                                         │
   │   engine.detect ─► engine (NETO) ─► risk (breaker) ─► simulator (P&L)    │
   │   (engine.py)                       (risk.py)         (simulator.py)     │
   │                                                            │            │
   │   engine_loop() difunde el payload a /ws  ◄────────────────┘            │
   │   (main.py: FastAPI + lifespan + ConnectionManager)        ▼            │
   │                                                       SQLite local      │
   └───────────────▲───────────────▲───────────────▲─────────────────────────┘
                   │ WSS           │ WSS           │ WSS   (públicos, sin key)
              Binance            OKX            Bybit
```

### Estructura de módulos

```
arbiscope/
├── exchanges/          # un cliente WS por exchange
│   ├── base.py         #   reconexión con backoff + heartbeat (clase base)
│   ├── binance.py      #   btcusdt@bookTicker
│   ├── okx.py          #   books5 BTC-USDT
│   └── bybit.py        #   orderbook.1.BTCUSDT (spot)
├── state.py            # estado de mercado compartido EN MEMORIA
├── engine.py           # detección + cálculo de rentabilidad NETA + walk_book
├── simulator.py        # wallets pre-fondeadas, fills parciales, rebalanceo, P&L
├── risk.py             # circuit breaker + límite de exposición
├── config.py           # fees, umbrales, capital (todo editable y comentado)
├── main.py             # FastAPI: background tasks + /ws + sirve el dashboard
├── static/index.html   # dashboard en vivo (HTML/JS vanilla, sin frameworks)
├── requirements.txt
└── README.md
```

Cada módulo trae un **auto-test** ejecutable (`python engine.py`,
`python simulator.py`, `python risk.py`) que valida su lógica de forma aislada.

---

## Decisiones técnicas (y por qué)

### WebSockets, no polling
El arbitraje vive en la latencia. Hacer *polling* a una API REST añade cientos
de ms por petición, rate limits y datos ya viejos al llegar. Con **WebSockets
persistentes** recibimos cada cambio del top-of-book en cuanto ocurre (push),
que es justo la señal que necesitamos. Cada cliente se auto-reconecta con
**backoff exponencial** y, si un stream cae, el sistema sigue con los demás.

### Un solo worker / un solo proceso
El estado de mercado y las wallets simuladas viven **en memoria del proceso**.
Con varios workers (p. ej. `gunicorn -w 4`), cada uno tendría su propia copia del
libro y de las wallets: el worker que detecta una oportunidad podría no ser el
que tiene el estado de la wallet, y el P&L se corrompería. `asyncio` nos da
concurrencia de sobra dentro de **un** proceso para 3 sockets de exchange + N
clientes de dashboard. Por eso se despliega con **`--workers 1`**.

### Wallets pre-fondeadas, no transferir BTC por operación
Un retiro de BTC on-chain tarda **10–60 minutos**. Si cada arbitraje implicara
mover BTC de un exchange a otro, el "arbitraje" ya no existiría cuando la
transferencia confirmara. El modelo realista de la industria es **pre-fondear**
ambos lados: tener USDT y BTC en cada exchange y ejecutar compra y venta
**simultáneamente**. El BTC no viaja por operación; solo se **rebalancea**
periódicamente cuando los saldos se desequilibran, y ese coste se contabiliza
(ver abajo).

### Umbral NETO, no bruto
Una oportunidad solo es real si sobrevive a **todos** los costes:

```
neto = bruto
     − comisión taker compra   (≈ 0.10% del notional)
     − comisión taker venta    (≈ 0.10% del notional)
     − slippage por profundidad del libro
     − coste de rebalanceo prorrateado
```

Solo round-trip de comisiones son **~0.20%**, mientras que los spreads cruzados
de BTC/USDT entre venues suelen ser **< 0.05%**. Resultado: casi todo se rechaza,
y eso es lo correcto. El dashboard muestra los rechazos con su desglose para que
se vea que el filtro funciona. Priorizamos por **neto esperado** (= neto por
unidad × volumen ejecutable), no por spread bruto.

### Modelo de slippage y rebalanceo
- **Slippage** (`engine.walk_book`): hasta la cantidad del **nivel 1 real**
  observado, todo se ejecuta al mejor precio (slippage 0). Para el volumen que
  excede el L1, aplicamos un **impacto de precio lineal** configurable
  (`slippage_impact_pct_per_btc`). Ver "Limitaciones honestas".
- **Rebalanceo**: el motor usa un coste **prorrateado** para decidir
  (`withdrawal_btc / lote` por BTC negociado); el simulador realiza el coste
  **discreto** (un retiro de `withdrawal_btc` por venue emisor) cuando una wallet
  se vacía y hay que transferir de verdad. A largo plazo ambos convergen. La
  estimación prorrateada es lo que hace que la decisión sea conservadora.

### Circuit breaker
`risk.py` pausa la **ejecución** (no la detección) si se encadenan N pérdidas
seguidas o si el precio de referencia se mueve más de X% en una ventana corta
(volatilidad anómala). Se reanuda solo tras un *cooldown*. El estado se ve en el
dashboard.

---

## Cómo correrlo en local

Requiere **Python 3.11+** (probado también en 3.9).

```bash
cd arbiscope
python -m venv .venv && source .venv/bin/activate
pip install -r requirements.txt
uvicorn main:app --reload
```

Abre **http://127.0.0.1:8000/**. Verás las cotizaciones en vivo, las
oportunidades (ejecutadas vs. rechazadas con motivo), el P&L y el estado de
riesgo. `GET /health` devuelve un resumen JSON del estado de conexión.

> Los módulos son auto-contenidos: `python engine.py` / `python simulator.py` /
> `python risk.py` ejecutan sus pruebas y demuestran, entre otras cosas, el
> camino de **ejecución** completo sobre una dislocación sintética (algo que en
> datos reales ocurre rara vez, justamente por lo eficiente que es el mercado).

---

## Despliegue en AWS EC2 detrás de Nginx

Arranca la app con **un solo worker** (Uvicorn gestionado por Gunicorn):

```bash
gunicorn main:app -k uvicorn.workers.UvicornWorker --bind 127.0.0.1:8000 --workers 1
```

> ⚠️ **`--workers 1` es obligatorio** (ver "Un solo worker"). El estado en
> memoria no se puede compartir entre procesos.

Nginx como *reverse proxy*. El endpoint WebSocket vive en `/ws`, así que hay que
reenviar las cabeceras `Upgrade`/`Connection` para que el handshake funcione:

```nginx
server {
    listen 80;
    server_name tu-dominio.com;

    # Dashboard + API HTTP normal
    location / {
        proxy_pass http://127.0.0.1:8000;
        proxy_set_header Host              $host;
        proxy_set_header X-Real-IP         $remote_addr;
        proxy_set_header X-Forwarded-For   $proxy_add_x_forwarded_for;
        proxy_set_header X-Forwarded-Proto $scheme;
    }

    # WebSocket del dashboard — necesita el upgrade de protocolo
    location /ws {
        proxy_pass http://127.0.0.1:8000/ws;
        proxy_http_version 1.1;
        proxy_set_header Upgrade    $http_upgrade;
        proxy_set_header Connection "upgrade";
        proxy_set_header Host       $host;
        proxy_read_timeout 3600s;          # no cortar conexiones largas
        proxy_send_timeout 3600s;
    }
}
```

El dashboard detecta el esquema automáticamente (`ws://` o `wss://`) y usa
`location.host`, así que funciona igual tras Nginx con TLS.

> **Nota de geo-restricción (importante y honesta):** Binance, OKX y Bybit
> **bloquean IPs de EE. UU.** (responden 451). En una EC2 en una región de EE. UU.
> esos streams no conectarán; el sistema **degrada con elegancia** (sigue con los
> que conecten) y lo marca en el dashboard. Para una demo completa, despliega en
> una región no restringida o usa los dominios regionales correspondientes.

---

## Limitaciones honestas (lo que NO fingimos)

El criterio del proyecto es la honestidad, así que aquí está lo que es modelo y
lo que es dato real:

1. **Profundidad más allá del nivel 1 es *modelada*, no observada.** Los canales
   públicos elegidos (`bookTicker`, `books5`, `orderbook.1`) exponen sobre todo
   el top del libro. El nivel 1 (precio y cantidad) es **real**; para el volumen
   que lo excede usamos un **impacto lineal** (`slippage_impact_pct_per_btc`,
   editable). Como el tamaño por operación (límite de exposición) suele ser menor
   que la liquidez del L1, en la práctica casi nunca caminamos el libro — pero el
   modelo está ahí y es conservador.
2. **No hay latencia ni riesgo de ejecución entre piernas.** Asumimos fill
   simultáneo a los precios snapshot. En real, una pierna puede moverse antes que
   la otra. El umbral neto y el slippage dan un margen, pero no es un backtest de
   latencia.
3. **Estimación vs. realización del rebalanceo.** El motor decide con un coste
   prorrateado; el simulador cobra el retiro discreto. Convergen, pero en una
   ventana corta el P&L acumulado y la suma de "neto esperado" pueden diferir
   ligeramente. Es intencionado y está documentado.
4. **"Valor cartera (MtM)" incluye exposición a BTC.** Las wallets arrancan con
   BTC, así que el valor a precio de mercado se mueve con el precio del BTC. La
   métrica de la *estrategia* es el **P&L neto** (cada operación es neutral en BTC),
   no el MtM.
5. **Comisiones conservadoras.** Usamos 0.10% taker para los tres (tier base sin
   descuentos). Con BNB/volumen serían menores; preferimos sobreestimar costes.

Todos los parámetros viven en **`config.py`**, comentados y editables.

---

## Endpoints

| Método | Ruta        | Descripción                                  |
|--------|-------------|----------------------------------------------|
| GET    | `/`         | Dashboard en vivo                            |
| WS     | `/ws`       | Stream de estado (mercado, oportunidades, P&L)|
| GET    | `/health`   | Estado de conexión y nº de operaciones (JSON)|
| GET    | `/static/*` | Activos estáticos                            |
```
