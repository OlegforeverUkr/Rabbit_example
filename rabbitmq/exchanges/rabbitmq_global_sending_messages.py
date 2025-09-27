"""
Глобальный модуль для работы с RabbitMQ
Только main exchange
"""

import logging
from typing import Optional
from rabbitmq.exchanges import ExchangeManager, MainExchange
from rabbitmq.config import RABBITMQ_CONFIG

logger = logging.getLogger(__name__)

# Глобальные переменные
_exchange_manager: Optional[ExchangeManager] = None
_main_exchange: Optional[MainExchange] = None
_initialized = False


async def _initialize_rabbitmq():
    """Инициализация RabbitMQ соединений"""
    global _exchange_manager, _main_exchange, _initialized
    
    if _initialized:
        return
    
    try:        
        # Создание менеджера
        _exchange_manager = ExchangeManager(
            host=RABBITMQ_CONFIG.host,
            port=RABBITMQ_CONFIG.port,
            username=RABBITMQ_CONFIG.username,
            password=RABBITMQ_CONFIG.password,
            virtual_host=RABBITMQ_CONFIG.virtual_host
        )
        
        # Подключение
        success = await _exchange_manager.connect()
        if not success:
            raise RuntimeError("Не удалось подключиться к RabbitMQ")
        
        # Создание только main exchange
        from rabbitmq.exchanges.exchange_manager import ExchangeConfig
        main_config = ExchangeConfig(
            name="main_exchange",
            type="direct",
            durable=True
        )
        
        success = await _exchange_manager.create_exchange(main_config)
        if not success:
            raise RuntimeError("Не удалось создать main exchange")
        
        # Создание экземпляра
        _main_exchange = MainExchange(_exchange_manager)
        await _main_exchange.setup()
        
        _initialized = True
        logger.info("✅ RabbitMQ инициализирован")
        
    except Exception as e:
        logger.error(f"❌ Ошибка инициализации RabbitMQ: {e}")
        raise


# Декоратор для автоматической инициализации
def with_rabbitmq(func):
    """Декоратор для автоматической инициализации RabbitMQ"""
    async def wrapper(*args, **kwargs):
        if not _initialized:
            await _initialize_rabbitmq()
        return await func(*args, **kwargs)
    return wrapper


# Функция для отправки сообщений
@with_rabbitmq
async def send_main_message(message: dict, routing_key: str = "main", service: str = "unknown") -> bool:
    """
    Отправить сообщение в main exchange
    
    Args:
        message: Сообщение
        routing_key: Ключ маршрутизации
        service: Имя сервиса
        
    Returns:
        bool: True если сообщение отправлено успешно
    """
    return await _main_exchange.send_message(message, routing_key, service)