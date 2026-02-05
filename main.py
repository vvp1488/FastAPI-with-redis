import asyncio
import logging
from contextlib import asynccontextmanager
from datetime import datetime

from fastapi import FastAPI, WebSocket, WebSocketDisconnect, Request
from fastapi.responses import HTMLResponse
from fastapi.templating import Jinja2Templates

from config import config
from connection_manager import manager
from shutdown_handler import ShutdownHandler

logging.basicConfig(
    level=getattr(logging, config.LOG_LEVEL),
    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s'
)
logger = logging.getLogger(__name__)

shutdown_handler = ShutdownHandler(manager)
templates = Jinja2Templates(directory="templates")
notification_task = None

async def send_periodic_notifications():
    logger.info(f"Starting periodic task (every {config.NOTIFICATION_INTERVAL}s)")
    counter = 0
    
    while not shutdown_handler.is_shutdown_requested():
        counter += 1
        should_send = True
        
        if manager.redis_client:
            lock_key = "periodic_notification_lock"
            lock_ttl = max(1, int(config.NOTIFICATION_INTERVAL * 0.8))
            try:
                if not await manager.redis_client.set(lock_key, "locked", nx=True, ex=lock_ttl):
                    should_send = False
            except Exception as e:
                logger.error(f"Redis lock error: {e}")
        
        if should_send and await manager.get_connection_count() > 0:
            msg = {
                "type": "notification",
                "message": f"Periodic notification #{counter}",
                "timestamp": datetime.now().isoformat(),
                "counter": counter
            }
            await manager.broadcast(msg)
        
        try:
            await asyncio.sleep(config.NOTIFICATION_INTERVAL)
        except asyncio.CancelledError:
            break
            
    logger.info("Periodic task stopped")

@asynccontextmanager
async def lifespan(app: FastAPI):
    logger.info("Server starting")
    await manager.initialize_redis()
    shutdown_handler.register_signals()
    
    global notification_task
    notification_task = asyncio.create_task(send_periodic_notifications())
    
    logger.info(f"Running on {config.HOST}:{config.PORT}")
    
    yield
    
    logger.info("Shutting down")
    if notification_task:
        notification_task.cancel()
        try:
            await notification_task
        except asyncio.CancelledError:
            pass
    
    if not shutdown_handler.is_shutting_down:
        shutdown_handler.initiate_shutdown()
        await shutdown_handler.wait_for_shutdown()
    
    await manager.close_redis()
    logger.info("Shutdown complete")

app = FastAPI(lifespan=lifespan)

@app.get("/")
async def root():
    return {
        "service": "WebSocket Server",
        "endpoints": ["/ws", "/health", "/metrics", "/test", "/docs"]
    }

@app.get("/health")
async def health_check():
    return {
        "status": "healthy",
        "timestamp": datetime.now().isoformat(),
        "shutting_down": shutdown_handler.is_shutting_down
    }

@app.get("/metrics")
async def metrics():
    return {
        "connections": {
            "total": await manager.get_connection_count(),
            "workers": await manager.get_all_worker_stats()
        },
        "config": {
            "interval": config.NOTIFICATION_INTERVAL,
            "redis": config.USE_REDIS
        }
    }

@app.websocket("/ws")
async def websocket_endpoint(websocket: WebSocket, nickname: str = "Anonymous"):
    if shutdown_handler.is_shutting_down:
        await websocket.close(code=1001)
        return
        
    await manager.connect(websocket)
    try:
        await manager.broadcast({
            "type": "event",
            "message": f"{nickname} joined",
            "timestamp": datetime.now().isoformat()
        })
        
        await websocket.send_json({
            "type": "welcome",
            "message": f"Welcome {nickname}!",
            "timestamp": datetime.now().isoformat()
        })
        
        while True:
            data = await websocket.receive_text()
            await manager.broadcast({
                "type": "chat",
                "sender": nickname,
                "message": data,
                "timestamp": datetime.now().isoformat()
            })
            
    except WebSocketDisconnect:
        pass
    except Exception as e:
        logger.error(f"WS error: {e}")
    finally:
        await manager.disconnect(websocket)
        await manager.broadcast({
            "type": "event",
            "message": f"{nickname} left",
            "timestamp": datetime.now().isoformat()
        })

@app.get("/test", response_class=HTMLResponse)
async def test_client(request: Request):
    if shutdown_handler.is_shutting_down:
        return HTMLResponse("Server closing...", status_code=503)
    return templates.TemplateResponse("test_client.html", {"request": request, "initial_online": await manager.get_connection_count()})
