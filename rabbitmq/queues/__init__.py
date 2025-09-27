"""
Пакет для работы с RabbitMQ queues
"""

from .queue_manager import QueueManager
from .rabbitmq_global_consuming_messages import start_consuming, stop_consuming

__all__ = [
    'QueueManager',
    'start_consuming',
    'stop_consuming'
]
