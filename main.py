"""
Servidor Puente SSE — ESP32 SIM7670G <-> AWS EC2
================================================
Flujo:
  ESP32-Emisor  →  POST /publish       →  Encola el mensaje
  ESP32-Receptor →  GET  /subscribe    →  Recibe el mensaje via SSE
"""

import asyncio
import json
import logging
import time
from contextlib import asynccontextmanager
from typing import Optional

from fastapi import FastAPI, Request, HTTPException, Header
from fastapi.responses import StreamingResponse
from pydantic import BaseModel

# ─── Logging ──────────────────────────────────────────────────────────────────
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
    datefmt="%Y-%m-%d %H:%M:%S",
)
log = logging.getLogger("bridge")

# ─── Estado en memoria ────────────────────────────────────────────────────────
# Cola compartida: el publicador deposita, el suscriptor consume.
# maxsize=50 evita que un emisor muy rápido llene la RAM si el receptor se cae.
message_queue: asyncio.Queue = asyncio.Queue(maxsize=50)

# Timestamp del último contacto de cada rol (para monitoreo)
last_seen: dict[str, float] = {"publisher": 0.0, "subscriber": 0.0}


# ─── Modelos ──────────────────────────────────────────────────────────────────
class Message(BaseModel):
    device_id: str          # Identificador de la ESP32 emisora
    payload: str            # Contenido del mensaje (texto libre o JSON serializado)
    timestamp: Optional[float] = None  # Epoch seconds; se rellena en servidor si omitido


# ─── Lifespan (inicio/cierre limpio) ─────────────────────────────────────────
@asynccontextmanager
async def lifespan(app: FastAPI):
    log.info("🚀 Servidor puente iniciado — esperando conexiones ESP32")
    yield
    log.info("🛑 Servidor puente detenido")


# ─── App ──────────────────────────────────────────────────────────────────────
app = FastAPI(title="ESP32 SSE Bridge", lifespan=lifespan)


# ─── Endpoint 1: Publicar mensaje (ESP32 Emisora) ─────────────────────────────
@app.post("/publish", status_code=202)
async def publish(msg: Message, request: Request):
    """
    La ESP32 emisora hace POST aquí con su payload.
    El servidor lo encola para que el suscriptor lo consuma.
    """
    last_seen["publisher"] = time.time()
    client_ip = request.client.host if request.client else "desconocido"

    if msg.timestamp is None:
        msg.timestamp = time.time()

    try:
        # put_nowait: no bloquea. Si la cola está llena, descarta el mensaje
        # más antiguo antes de insertar (estrategia LIFO-drop para LTE)
        if message_queue.full():
            try:
                dropped = message_queue.get_nowait()
                log.warning(f"⚠️  Cola llena — descartando mensaje antiguo: {dropped}")
            except asyncio.QueueEmpty:
                pass
        message_queue.put_nowait(msg.dict())
    except Exception as e:
        log.error(f"Error al encolar: {e}")
        raise HTTPException(status_code=500, detail="Error interno al encolar mensaje")

    log.info(f"📨 Mensaje recibido de {msg.device_id} ({client_ip}) → '{msg.payload[:60]}'")
    return {"status": "queued", "queue_size": message_queue.qsize()}


# ─── Endpoint 2: Suscribirse al stream SSE (ESP32 Receptora) ─────────────────
@app.get("/subscribe")
async def subscribe(request: Request):
    """
    La ESP32 receptora mantiene este GET abierto.
    El servidor envía:
      - Un evento SSE cada vez que hay un mensaje en la cola.
      - Un comentario ': keep-alive\\n\\n' cada 20 s para evitar que la
        operadora celular cierre la conexión TCP inactiva.
    """
    last_seen["subscriber"] = time.time()
    client_ip = request.client.host if request.client else "desconocido"
    log.info(f"📡 Suscriptor conectado desde {client_ip}")

    async def event_generator():
        """
        Generador asíncrono que combina dos fuentes:
          1. Mensajes reales de la cola.
          2. Keep-alive periódico (~20 s) para redes celulares.

        El truco es usar asyncio.wait_for con timeout corto para no
        bloquear el keep-alive mientras esperamos un mensaje nuevo.
        """
        KEEPALIVE_INTERVAL = 20   # segundos entre pings (< 30 s para LTE)
        POLL_TIMEOUT = 5           # timeout por ciclo de espera en la cola

        try:
            while True:
                # Verificar si el cliente desconectó (importante en redes móviles)
                if await request.is_disconnected():
                    log.info(f"🔌 Suscriptor {client_ip} desconectado (detectado en servidor)")
                    break

                try:
                    # Intentar obtener un mensaje con timeout corto
                    msg_data = await asyncio.wait_for(
                        message_queue.get(),
                        timeout=POLL_TIMEOUT
                    )
                    last_seen["subscriber"] = time.time()

                    # Formato SSE estándar: "data: {...}\n\n"
                    event = f"data: {json.dumps(msg_data)}\n\n"
                    log.info(f"📤 Enviando a suscriptor: {msg_data.get('payload', '')[:60]}")
                    yield event

                except asyncio.TimeoutError:
                    # No hay mensajes nuevos → enviar keep-alive
                    # Los comentarios SSE (líneas con ':') no disparan onmessage
                    # en el cliente pero sí mantienen el TCP vivo.
                    elapsed = time.time() - last_seen["subscriber"]
                    if elapsed >= KEEPALIVE_INTERVAL:
                        yield ": keep-alive\n\n"
                        last_seen["subscriber"] = time.time()
                        log.debug(f"💓 Keep-alive enviado a {client_ip}")

        except asyncio.CancelledError:
            log.info(f"🔌 Stream cancelado para {client_ip}")
        except Exception as e:
            log.error(f"❌ Error en stream para {client_ip}: {e}")

    # Headers críticos para SSE sobre redes celulares
    headers = {
        "Content-Type": "text/event-stream",
        "Cache-Control": "no-cache",
        "Connection": "keep-alive",
        "X-Accel-Buffering": "no",       # Deshabilita buffer en proxies Nginx
        "Transfer-Encoding": "chunked",
    }

    return StreamingResponse(
        event_generator(),
        media_type="text/event-stream",
        headers=headers,
    )


# ─── Endpoint 3: Estado del sistema (diagnóstico) ────────────────────────────
@app.get("/status")
async def status():
    """Endpoint de monitoreo — útil para hacer ping desde SSH y verificar estado."""
    now = time.time()
    return {
        "status": "ok",
        "queue_size": message_queue.qsize(),
        "last_publisher_seen_ago_s": round(now - last_seen["publisher"], 1) if last_seen["publisher"] else None,
        "last_subscriber_seen_ago_s": round(now - last_seen["subscriber"], 1) if last_seen["subscriber"] else None,
    }


# ─── Punto de entrada ─────────────────────────────────────────────────────────
if __name__ == "__main__":
    import uvicorn
    uvicorn.run(
        "main:app",
        host="0.0.0.0",
        port=8080,
        # Timeouts generosos para conexiones SSE de larga duración sobre LTE
        timeout_keep_alive=120,   # segundos antes de cerrar conexión idle
        h11_max_incomplete_event_size=16384,
        log_level="info",
    )
