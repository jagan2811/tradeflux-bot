from abc import ABC, abstractmethod
from typing import Callable, Awaitable, Any

class WebSocketAdapter(ABC):
    """Abstract base class for all exchange WebSocket streaming adapters."""
    
    @abstractmethod
    async def connect(self, on_message_callback: Callable[[Any], Awaitable[None]]):
        """Establish connection and stream data to the provided async callback."""
        pass

    @abstractmethod
    def stop(self):
        """Terminate the WebSocket connection gracefully."""
        pass