# portadaspy · Respaldo de portadas de Paraguay

Captura automática del tablero **«PORTADAS PY»** de Meltwater para el respaldo de Paraguay del tablero **Portadas del día** (Eyewatch Intelligence Unit).

## Flujo

1. **cron-job.org** dispara `meltwater.yml` (`workflow_dispatch`) cada 30 minutos, entre las 22:00 y las 06:45 de Uruguay.
2. **`capture_meltwater.py`** (el mismo de los demás monitores: Farmacias UY, Temas PY, Aramark) abre el tablero con Playwright, espera el snapshot `.json.gz`, valida que traiga datos y manda el JSON crudo a `POST /ingest` del worker `portadaspyscrap`, con el header `x-sync-token`.
3. El **worker `portadaspyscrap`** (`worker/`) identifica cada diario por su cuenta de X y guarda el link de la tapa en KV, por edición. Cuenta lo publicado desde las 17:00 del día anterior.
4. El **worker de portadas** (`portadasdiarias`), a las 06:55, le pide por service binding los diarios que vivapy no trajo. Este worker recorre la guía de planes de cada medio (PressReader, webs propias, Meltwater) y devuelve los links.

## Secrets del repo

| Secret | Valor |
|---|---|
| `MELTWATER_URL_PORTADAS_PY` | Link público (snapshot) del tablero «PORTADAS PY» |
| `MELTWATER_PASSWORD_PORTADAS_PY` | Contraseña del tablero |
| `PORTADAS_PY_INGEST_URL` | `https://portadaspyscrap.reports-dca.workers.dev/ingest` (si falta, el script usa este valor por defecto) |
| `SYNC_TOKEN` | El mismo valor que el secret `SYNC_TOKEN` del worker |

## Disparo desde cron-job.org

- URL: `POST https://api.github.com/repos/Eyewatch4U/portadaspy/actions/workflows/meltwater.yml/dispatches`
- Headers: `Authorization: Bearer <PAT con Actions: read/write>`, `Accept: application/vnd.github+json`
- Body: `{"ref":"main"}`

## Worker

En `worker/` están `worker_portadas_py_mw.js` y su `wrangler.toml`. Los pasos completos de despliegue están en el proyecto: `PASOS-DESPLIEGUE-PORTADAS-PY-MW.md`.

Rutas de control (con `?token=INGEST_TOKEN`):

- `/debug`: lo que levantó Meltwater y las cuentas sin identificar.
- `/guia`: prueba todos los planes de cada medio.
- `/py.json`: lo que recibe el worker de portadas.
