"""
Конфигурация для RabbitMQ
"""

from dataclasses import dataclass


@dataclass
class RabbitMQConfig:
    """Основная конфигурация RabbitMQ"""
    host: str = "localhost"
    port: int = 5672
    username: str = "admin"
    password: str = "admin123"
    virtual_host: str = "/"


@dataclass
class ExchangeConfig:
    """Конфигурация exchange'а"""
    name: str = "main_exchange"
    type: str = "direct"
    durable: bool = True
    auto_delete: bool = False
    

@dataclass
class QueueConfig:
    """Конфигурация очереди"""
    name: str = "main_queue"
    exchange_name: str = "main_exchange"
    routing_key: str = "main"
    durable: bool = True
    exclusive: bool = False
    auto_delete: bool = False
    ack: bool = True



RABBITMQ_CONFIG = RabbitMQConfig()
EXCHANGE_CONFIGS = ExchangeConfig()
QUEUE_CONFIGS = QueueConfig()