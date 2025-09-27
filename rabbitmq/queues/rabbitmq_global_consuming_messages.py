"""
Глобальный модуль для работы с RabbitMQ очередями
Только main_queue
"""

import logging
from typing import Optional, Callable, Awaitable
from rabbitmq.queues import QueueManager
from rabbitmq.config import RABBITMQ_CONFIG, QUEUE_CONFIGS

logger = logging.getLogger(__name__)

# Глобальные переменные
_queue_manager: Optional[QueueManager] = None
_initialized = False


async def _initialize_rabbitmq():
    """Инициализация RabbitMQ соединений"""
    global _queue_manager, _initialized
    
    if _initialized:
        return
    
    try:
        # Создание менеджера
        _queue_manager = QueueManager(
            host=RABBITMQ_CONFIG.host,
            port=RABBITMQ_CONFIG.port,
            username=RABBITMQ_CONFIG.username,
            password=RABBITMQ_CONFIG.password,
            virtual_host=RABBITMQ_CONFIG.virtual_host
        )
        
        # Подключение
        success = await _queue_manager.connect()
        if not success:
            raise RuntimeError("Не удалось подключиться к RabbitMQ")
        
        success = await _queue_manager.create_queue(QUEUE_CONFIGS)
        if not success:
            raise RuntimeError("Не удалось создать main_queue")
        
        _initialized = True
        logger.info("✅ RabbitMQ для очередей инициализирован")
        
    except Exception as e:
        logger.error(f"❌ Ошибка инициализации RabbitMQ: {e}")
        raise


# Декоратор для автоматической инициализации
def with_rabbitmq_queue(func):
    """Декоратор для автоматической инициализации RabbitMQ очередей"""
    async def wrapper(*args, **kwargs):
        if not _initialized:
            await _initialize_rabbitmq()
        return await func(*args, **kwargs)
    return wrapper


# Функция для начала потребления сообщений
@with_rabbitmq_queue
async def start_consuming(callback: Callable[[dict], Awaitable[None]]) -> bool:
    """
    Начать потребление сообщений из main_queue
    
    Args:
        callback: Функция для обработки сообщений
        
    Returns:
        bool: True если потребление начато успешно
    """
    return await _queue_manager.start_consuming(QUEUE_CONFIGS.name, callback, auto_ack=QUEUE_CONFIGS.ack)


# Функция для остановки потребления
@with_rabbitmq_queue
async def stop_consuming() -> bool:
    """
    Остановить потребление сообщений из main_queue
    
    Returns:
        bool: True если потребление остановлено успешно
    """
    return await _queue_manager.stop_consuming(QUEUE_CONFIGS.name)
