"""
Основной менеджер для работы с RabbitMQ exchanges
Асинхронная реализация с контекстным менеджером
"""
import aio_pika
import json
import logging
from typing import Dict, Any, Optional, List
from contextlib import asynccontextmanager
from rabbitmq.config import ExchangeConfig
from rabbitmq.config import RABBITMQ_CONFIG

logger = logging.getLogger(__name__)


class ExchangeManager:
    """Менеджер для работы с RabbitMQ exchanges"""
    
    def __init__(self, 
                 host: str = RABBITMQ_CONFIG.host,
                 port: int = RABBITMQ_CONFIG.port,
                 username: str = RABBITMQ_CONFIG.username,
                 password: str = RABBITMQ_CONFIG.password,
                 virtual_host: str = RABBITMQ_CONFIG.virtual_host):
        """
        Инициализация менеджера exchanges
        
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
        self.exchanges: Dict[str, aio_pika.Exchange] = {}
    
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
            
            logger.info(f"✅ Подключение к RabbitMQ установлено: {self.host}:{self.port}")
            return True
            
        except Exception as e:
            logger.error(f"❌ Ошибка подключения к RabbitMQ: {e}")
            return False
    
    async def disconnect(self):
        """Закрытие соединения с RabbitMQ"""
        try:
            if self.connection and not self.connection.is_closed:
                await self.connection.close()
                logger.info("🔌 Соединение с RabbitMQ закрыто")
        except Exception as e:
            logger.error(f"❌ Ошибка при закрытии соединения: {e}")
    
    async def create_exchange(self, config: ExchangeConfig) -> bool:
        """
        Создание exchange'а
        
        Args:
            config: Конфигурация exchange'а
            
        Returns:
            bool: True если exchange создан успешно
        """
        try:
            if not self.channel:
                raise RuntimeError("Канал не инициализирован")
            
            # Создание exchange'а
            exchange = await self.channel.declare_exchange(
                name=config.name,
                type=config.type,
                durable=config.durable,
                auto_delete=config.auto_delete
            )
            
            self.exchanges[config.name] = exchange
            logger.info(f"✅ Exchange '{config.name}' создан (тип: {config.type})")
            return True
            
        except Exception as e:
            logger.error(f"❌ Ошибка создания exchange '{config.name}': {e}")
            return False
    
    async def send_message(self, 
                          exchange_name: str, 
                          routing_key: str, 
                          message: Dict[Any, Any],
                          persistent: bool = True) -> bool:
        """
        Отправка сообщения в exchange
        
        Args:
            exchange_name: Имя exchange'а
            routing_key: Ключ маршрутизации
            message: Сообщение для отправки
            persistent: Должно ли сообщение быть устойчивым к перезапуску
            
        Returns:
            bool: True если сообщение отправлено успешно
        """
        try:
            if exchange_name not in self.exchanges:
                logger.error(f"❌ Exchange '{exchange_name}' не найден")
                return False
            
            exchange = self.exchanges[exchange_name]
            
            # Преобразование сообщения в JSON
            message_body = json.dumps(message, ensure_ascii=False).encode('utf-8')
            
            # Создание сообщения
            rabbit_message = aio_pika.Message(
                body=message_body,
                delivery_mode=aio_pika.DeliveryMode.PERSISTENT if persistent else aio_pika.DeliveryMode.NOT_PERSISTENT,
                content_type='application/json'
            )
            
            # Отправка сообщения
            await exchange.publish(rabbit_message, routing_key=routing_key)
            
            logger.info(f"✅ Сообщение отправлено в exchange '{exchange_name}' с ключом '{routing_key}'")
            return True
            
        except Exception as e:
            logger.error(f"❌ Ошибка отправки сообщения: {e}")
            return False
    
    async def setup_exchanges(self, exchange_configs: List[ExchangeConfig]) -> bool:
        """
        Настройка всех exchange'ов
        
        Args:
            exchange_configs: Список конфигураций exchange'ов
            
        Returns:
            bool: True если все exchange'ы созданы успешно
        """
        try:
            for config in exchange_configs:
                if not await self.create_exchange(config):
                    return False
            
            logger.info(f"✅ Все exchange'ы настроены: {[config.name for config in exchange_configs]}")
            return True
            
        except Exception as e:
            logger.error(f"❌ Ошибка настройки exchange'ов: {e}")
            return False
    
    @asynccontextmanager
    async def connection_context(self):
        """
        Контекстный менеджер для автоматического управления соединением
        
        Yields:
            ExchangeManager: Экземпляр менеджера с установленным соединением
        """
        try:
            if not await self.connect():
                raise ConnectionError("Не удалось подключиться к RabbitMQ")
            yield self
        finally:
            await self.disconnect()
    
    def get_exchange(self, exchange_name: str) -> Optional[aio_pika.Exchange]:
        """
        Получить exchange по имени
        
        Args:
            exchange_name: Имя exchange'а
            
        Returns:
            aio_pika.Exchange или None
        """
        return self.exchanges.get(exchange_name)
    
    @property
    def is_connected(self) -> bool:
        """Проверка состояния соединения"""
        return self.connection is not None and not self.connection.is_closed
