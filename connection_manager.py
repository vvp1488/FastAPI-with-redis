import asyncio
import logging
import json
from fastapi import WebSocket
from config import config

try:
    import redis.asyncio as aioredis
    REDIS_AVAILABLE = True
except ImportError:
    REDIS_AVAILABLE = False

logger = logging.getLogger(__name__)

class ConnectionManager:
    def __init__(self):
        self.active_connections = set()
        self.redis_client = None
        self.worker_id = id(self)
        
        if config.USE_REDIS and REDIS_AVAILABLE:
            logger.info("Initializing Redis connection manager")
        else:
            logger.info("Using in-memory connection manager")
    
    async def initialize_redis(self):
        if config.USE_REDIS and REDIS_AVAILABLE:
            try:
                self.redis_client = aioredis.Redis(
                    host=config.REDIS_HOST,
                    port=config.REDIS_PORT,
                    db=config.REDIS_DB,
                    password=config.REDIS_PASSWORD,
                    decode_responses=True
                )
                await self.redis_client.ping()
                logger.info("Redis connected")
                
                if await self.redis_client.set("ws:startup_lock", "locked", nx=True, ex=5):
                    keys = await self.redis_client.keys("ws:*")
                    keys_to_delete = [k for k in keys if k != "ws:startup_lock"]
                    if keys_to_delete:
                        await self.redis_client.delete(*keys_to_delete)
                        logger.info(f"Cleaned up {len(keys_to_delete)} old keys")

                self.pubsub = self.redis_client.pubsub()
                await self.pubsub.subscribe("chat:broadcast")
                self.redis_task = asyncio.create_task(self._redis_listener())
                
            except Exception as e:
                logger.error(f"Redis connection failed: {e}")
                self.redis_client = None

    async def _redis_listener(self):
        try:
            async for message in self.pubsub.listen():
                if message["type"] == "message":
                    await self._broadcast_local(json.loads(message["data"]))
        except Exception as e:
            logger.error(f"Redis listener error: {e}")

    async def close_redis(self):
        if self.redis_client:
            if hasattr(self, 'redis_task'):
                self.redis_task.cancel()
            await self.redis_client.close()
            logger.info("Redis closed")

    async def connect(self, websocket: WebSocket):
        await websocket.accept()
        self.active_connections.add(websocket)
        
        if self.redis_client:
            try:
                await self.redis_client.incr("ws:total_connections")
                await self.redis_client.sadd(f"ws:worker:{self.worker_id}", str(id(websocket)))
            except Exception as e:
                logger.error(f"Redis error on connect: {e}")
        
        count = await self.get_connection_count()
        logger.info(f"Client connected. Total: {count}")
        await self.broadcast({"type": "stats", "online": count})
    
    async def disconnect(self, websocket: WebSocket):
        if websocket in self.active_connections:
            self.active_connections.remove(websocket)
            
            if self.redis_client:
                try:
                    await self.redis_client.decr("ws:total_connections")
                    await self.redis_client.srem(f"ws:worker:{self.worker_id}", str(id(websocket)))
                except Exception as e:
                    logger.error(f"Redis error on disconnect: {e}")
            
            count = await self.get_connection_count()
            logger.info(f"Client disconnected. Total: {count}")
            await self.broadcast({"type": "stats", "online": count})
            
    async def broadcast(self, message: dict):
        if self.redis_client:
            await self.redis_client.publish("chat:broadcast", json.dumps(message))
        else:
            await self._broadcast_local(message)

    async def _broadcast_local(self, message: dict):
        if not self.active_connections:
            return
            
        message_str = json.dumps(message)
        disconnected = set()
        
        for connection in self.active_connections:
            try:
                await connection.send_text(message_str)
            except Exception:
                disconnected.add(connection)
        
        for connection in disconnected:
            await self.disconnect(connection)
    
    async def get_connection_count(self):
        if self.redis_client:
            try:
                total = await self.redis_client.get("ws:total_connections")
                return int(total) if total else 0
            except Exception:
                pass
        return len(self.active_connections)
    
    async def get_local_connection_count(self):
        return len(self.active_connections)

    async def get_all_worker_stats(self):
        if self.redis_client:
            try:
                stats = {}
                async for key in self.redis_client.scan_iter("ws:worker:*"):
                    count = await self.redis_client.scard(key)
                    worker_id = key.split(":")[-1]
                    stats[worker_id] = count
                return stats
            except Exception:
                pass
        return {str(self.worker_id): len(self.active_connections)}
    
    async def close_all_connections(self):
        if not self.active_connections:
            return
        
        logger.info(f"Closing {len(self.active_connections)} connections")
        
        for connection in list(self.active_connections):
            try:
                await connection.close(code=1001, reason="Server shutdown")
            except Exception:
                pass
            finally:
                await self.disconnect(connection)

manager = ConnectionManager()
