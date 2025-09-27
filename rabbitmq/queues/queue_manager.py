"""
Основной менеджер для работы с RabbitMQ queues
Асинхронная реализация для потребления сообщений
"""
import aio_pika
import json
import logging
from typing import Dict, Any, Optional, List, Callable, Awaitable
from contextlib import asynccontextmanager
from rabbitmq.config import QueueConfig, RABBITMQ_CONFIG

logger = logging.getLogger(__name__)


class QueueManager:
    """Менеджер для работы с RabbitMQ queues"""
    
    def __init__(self, 
                 host: str = RABBITMQ_CONFIG.host,
                 port: int = RABBITMQ_CONFIG.port,
                 username: str = RABBITMQ_CONFIG.username,
                 password: str = RABBITMQ_CONFIG.password,
                 virtual_host: str = RABBITMQ_CONFIG.virtual_host):
        """
        Инициализация менеджера queues
        
        Args:
            host: Хост RabbitMQ
            port: Порт RabbitMQ
            username: Имя пользователя
            password: Пароль
            virtual_host: Виртуальный хост
        """
        self.host = host
        self.port = port
        self.username = username
        self.password = password
        self.virtual_host = virtual_host
        
        self.connection: Optional[aio_pika.Connection] = None
        self.channel: Optional[aio_pika.Channel] = None
        self.queues: Dict[str, aio_pika.Queue] = {}
        self.consumers: Dict[str, aio_pika.Consumer] = {}
    
    async def connect(self) -> bool:
        """
        Установка соединения с RabbitMQ
        
        Returns:
            bool: True если соединение установлено успешно
        """
        try:
            # Создание URL подключения
            url = f"amqp://{self.username}:{self.password}@{self.host}:{self.port}{self.virtual_host}"
            
            # Установка соединения
            self.connection = await aio_pika.connect_robust(url)
            self.channel = await self.connection.channel()
            
            # Установка QoS для обработки сообщений по одному
            await self.channel.set_qos(prefetch_count=1)
            
            logger.info(f"✅ Подключение к RabbitMQ установлено: {self.host}:{self.port}")
            return True
            
        except Exception as e:
            logger.error(f"❌ Ошибка подключения к RabbitMQ: {e}")
            return False
    
    async def disconnect(self):
        """Закрытие соединения с RabbitMQ"""
        try:
            # Остановка всех потребителей
            for consumer in self.consumers.values():
                await consumer.cancel()
            
            if self.connection and not self.connection.is_closed:
                await self.connection.close()
                logger.info("🔌 Соединение с RabbitMQ закрыто")
        except Exception as e:
            logger.error(f"❌ Ошибка при закрытии соединения: {e}")
    
    async def create_queue(self, config: QueueConfig) -> bool:
        """
        Создание очереди и привязка к exchange
        
        Args:
            config: Конфигурация очереди
            
        Returns:
            bool: True если очередь создана успешно
        """
        try:
            if not self.channel:
                raise RuntimeError("Канал не инициализирован")
            
            # Создание очереди
            queue = await self.channel.declare_queue(
                name=config.name,
                durable=config.durable,
                exclusive=config.exclusive,
                auto_delete=config.auto_delete
            )
            
            # Получение exchange
            exchange = await self.channel.declare_exchange(
                name=config.exchange_name,
                type=aio_pika.ExchangeType.DIRECT,
                durable=True
            )
            
            # Привязка очереди к exchange
            await queue.bind(exchange, routing_key=config.routing_key)
            
            self.queues[config.name] = queue
            logger.info(f"✅ Очередь '{config.name}' создана и привязана к exchange '{config.exchange_name}'")
            return True
            
        except Exception as e:
            logger.error(f"❌ Ошибка создания очереди '{config.name}': {e}")
            return False
    
    async def setup_queues(self, queue_configs: List[QueueConfig]) -> bool:
        """
        Настройка всех очередей
        
        Args:
            queue_configs: Список конфигураций очередей
            
        Returns:
            bool: True если все очереди созданы успешно
        """
        try:
            for config in queue_configs:
                if not await self.create_queue(config):
                    return False
            
            logger.info(f"✅ Все очереди настроены: {[config.name for config in queue_configs]}")
            return True
            
        except Exception as e:
            logger.error(f"❌ Ошибка настройки очередей: {e}")
            return False
    
    async def start_consuming(self, 
                             queue_name: str, 
                             callback: Callable[[Dict[str, Any]], Awaitable[None]],
                             auto_ack: bool = True) -> bool:
        """
        Начало потребления сообщений из очереди
        
        Args:
            queue_name: Имя очереди
            callback: Асинхронная функция для обработки сообщений
            auto_ack: Автоматическое подтверждение сообщений
            
        Returns:
            bool: True если потребление начато успешно
        """
        try:
            if queue_name not in self.queues:
                logger.error(f"❌ Очередь '{queue_name}' не найдена")
                return False
            
            queue = self.queues[queue_name]
            
            # Создание обработчика сообщений
            async def message_handler(message: aio_pika.IncomingMessage):
                async with message.process(ignore_processed=True):
                    try:
                        # Декодирование сообщения
                        body = message.body.decode('utf-8')
                        data = json.loads(body)
                        
                        # Вызов callback
                        await callback(data)
                        
                        if not auto_ack:
                            message.ack()
                            
                    except Exception as e:
                        logger.error(f"❌ Ошибка обработки сообщения: {e}")
                        if not auto_ack:
                            message.nack(requeue=True)
            
            # Начало потребления
            consumer = await queue.consume(message_handler)
            self.consumers[queue_name] = consumer
            
            logger.info(f"✅ Начато потребление сообщений из очереди '{queue_name}'")
            return True
            
        except Exception as e:
            logger.error(f"❌ Ошибка начала потребления из очереди '{queue_name}': {e}")
            return False
    
    async def stop_consuming(self, queue_name: str) -> bool:
        """
        Остановка потребления сообщений из очереди
        
        Args:
            queue_name: Имя очереди
            
        Returns:
            bool: True если потребление остановлено успешно
        """
        try:
            if queue_name in self.consumers:
                await self.consumers[queue_name].cancel()
                del self.consumers[queue_name]
                logger.info(f"✅ Потребление из очереди '{queue_name}' остановлено")
                return True
            else:
                logger.warning(f"⚠️ Потребление из очереди '{queue_name}' не было запущено")
                return False
                
        except Exception as e:
            logger.error(f"❌ Ошибка остановки потребления из очереди '{queue_name}': {e}")
            return False
    
    @asynccontextmanager
    async def connection_context(self):
        """
        Контекстный менеджер для автоматического управления соединением
        
        Yields:
            QueueManager: Экземпляр менеджера с установленным соединением
        """
        try:
            if not await self.connect():
                raise ConnectionError("Не удалось подключиться к RabbitMQ")
            yield self
        finally:
            await self.disconnect()
    
    def get_queue(self, queue_name: str) -> Optional[aio_pika.Queue]:
        """
        Получить очередь по имени
        
        Args:
            queue_name: Имя очереди
            
        Returns:
            aio_pika.Queue или None
        """
        return self.queues.get(queue_name)
    
    @property
    def is_connected(self) -> bool:
        """Проверка состояния соединения"""
        return self.connection is not None and not self.connection.is_closed
