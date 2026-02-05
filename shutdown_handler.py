import asyncio
import logging
import signal
from datetime import datetime, timedelta
from config import config

logger = logging.getLogger(__name__)

class ShutdownHandler:
    def __init__(self, connection_manager):
        self.connection_manager = connection_manager
        self.shutdown_event = asyncio.Event()
        self.shutdown_start_time = None
        self.is_shutting_down = False
    
    def register_signals(self):
        loop = asyncio.get_running_loop()
        for sig in (signal.SIGTERM, signal.SIGINT):
            loop.add_signal_handler(sig, lambda s=sig: asyncio.create_task(self._signal_handler(s)))
        logger.info("Signal handlers registered")

    async def _signal_handler(self, signum):
        if self.is_shutting_down:
            return
            
        logger.info(f"Received signal {signum}, initiating shutdown...")
        self.shutdown_event.set()
        await self.wait_for_shutdown()
        
        import os
        os.kill(os.getpid(), signal.SIGKILL)
    
    async def wait_for_shutdown(self):
        await self.shutdown_event.wait()
        
        self.is_shutting_down = True
        self.shutdown_start_time = datetime.now()
        timeout_time = self.shutdown_start_time + timedelta(seconds=config.SHUTDOWN_TIMEOUT)
        
        minutes_left = config.SHUTDOWN_TIMEOUT // 60
        logger.info(f"Graceful shutdown initiated. Waiting up to {minutes_left} minutes.")
        
        await self.connection_manager.broadcast({
            "type": "system",
            "message": f"Server shutdown initiated. Stops in {minutes_left} minutes.",
            "timestamp": datetime.now().isoformat()
        })
        
        last_log_time = datetime.now()
        last_broadcast_time = datetime.now()
        
        while True:
            connection_count = await self.connection_manager.get_local_connection_count()
            current_time = datetime.now()
            
            if connection_count == 0:
                logger.info("All connections closed gracefully")
                break
            
            if current_time >= timeout_time:
                logger.warning("Shutdown timeout reached. Forcing shutdown.")
                await self.connection_manager.close_all_connections()
                break
            
            if (current_time - last_log_time).total_seconds() >= config.SHUTDOWN_LOG_INTERVAL:
                remaining = (timeout_time - current_time).total_seconds()
                logger.info(f"Shutdown active: {connection_count} connections, {remaining:.1f}s remaining")
                last_log_time = current_time

            if (current_time - last_broadcast_time).total_seconds() >= 60:
                remaining_minutes = int((timeout_time - current_time).total_seconds() / 60)
                if remaining_minutes > 0:
                    await self.connection_manager.broadcast({
                        "type": "system",
                        "message": f"Server stopping in {remaining_minutes} minutes...",
                        "timestamp": datetime.now().isoformat()
                    })
                last_broadcast_time = current_time
            
            await asyncio.sleep(1)
        
        logger.info("Shutdown complete")
    
    def initiate_shutdown(self):
        self.shutdown_event.set()
    
    def is_shutdown_requested(self):
        return self.shutdown_event.is_set()

shutdown_handler = None
