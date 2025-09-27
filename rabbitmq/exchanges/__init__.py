"""
Пакет для работы с RabbitMQ exchanges
"""

from .exchange_manager import ExchangeManager
from .main_exchange import MainExchange
from .rabbitmq_global_sending_messages import send_main_message

__all__ = [
    'ExchangeManager',
    'MainExchange',
    'send_main_message'
]
