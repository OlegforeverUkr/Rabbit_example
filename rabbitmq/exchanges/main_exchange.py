"""
Main Exchange - для основных сообщений приложения
"""
from datetime import datetime
from zoneinfo import ZoneInfo
import logging
from typing import Dict, Any, Optional
from rabbitmq.exchanges.exchange_manager import ExchangeManager, ExchangeConfig

logger = logging.getLogger(__name__)


class MainExchange:
    """Класс для работы с main exchange"""
    
    def __init__(self, exchange_manager: ExchangeManager):
        """
        Инициализация Main Exchange
        
        Args:
            exchange_manager: Менеджер exchanges
        """
        self.exchange_manager = exchange_manager
        self.exchange_name = "main_exchange"
        self.exchange_type = "direct"
    
    async def setup(self) -> bool:
        """
        Настройка main exchange
        
        Returns:
            bool: True если exchange настроен успешно
        """
        config = ExchangeConfig(
            name=self.exchange_name,
            type=self.exchange_type,
            durable=True
        )
        
        return await self.exchange_manager.create_exchange(config)
    
    async def send_message(self, 
                          message: Dict[str, Any],
                          routing_key: str = "main",
                          service: str = "unknown") -> bool:
        """
        Отправка основного сообщения
        
        Args:
            message: Сообщение для отправки
            routing_key: Ключ маршрутизации
            service: Имя сервиса
            
        Returns:
            bool: True если сообщение отправлено успешно
        """
        # Добавляем метаданные к сообщению
        full_message = {
            "service": service,
            "data": message,
            "timestamp": str(datetime.now(tz=ZoneInfo("Europe/Kiev")).strftime("%Y-%m-%d %H:%M:%S")),
            "type": "main_message"
        }
        
        return await self.exchange_manager.send_message(
            exchange_name=self.exchange_name,
            routing_key=routing_key,
            message=full_message
        )
    
    async def send_processing_message(self, 
                                     message: Dict[str, Any],
                                     service: str = "unknown") -> bool:
        """
        Отправка сообщения для обработки
        
        Args:
            message: Сообщение для отправки
            service: Имя сервиса
            
        Returns:
            bool: True если сообщение отправлено успешно
        """
        return await self.send_message(
            message=message,
            routing_key="processing",
            service=service
        )
    
    async def send_business_message(self, 
                                   message: Dict[str, Any],
                                   service: str = "unknown") -> bool:
        """
        Отправка бизнес-сообщения
        
        Args:
            message: Сообщение для отправки
            service: Имя сервиса
            
        Returns:
            bool: True если сообщение отправлено успешно
        """
        return await self.send_message(
            message=message,
            routing_key="business",
            service=service
        )
    
    async def send_system_message(self, 
                                 message: Dict[str, Any],
                                 service: str = "unknown") -> bool:
        """
        Отправка системного сообщения
        
        Args:
            message: Сообщение для отправки
            service: Имя сервиса
            
        Returns:
            bool: True если сообщение отправлено успешно
        """
        return await self.send_message(
            message=message,
            routing_key="system",
            service=service
        )


# Глобальный экземпляр для удобного использования
_main_exchange_instance: Optional[MainExchange] = None


async def get_main_exchange(exchange_manager: ExchangeManager) -> MainExchange:
    """
    Получить экземпляр Main Exchange
    
    Args:
        exchange_manager: Менеджер exchanges
        
    Returns:
        MainExchange: Экземпляр main exchange
    """
    global _main_exchange_instance
    
    if _main_exchange_instance is None:
        _main_exchange_instance = MainExchange(exchange_manager)
        await _main_exchange_instance.setup()
    
    return _main_exchange_instance


# Функции для удобного использования
async def send_main_message(message: Dict[str, Any], 
                           exchange_manager: ExchangeManager,
                           routing_key: str = "main",
                           service: str = "unknown") -> bool:
    """
    Отправить основное сообщение
    
    Args:
        message: Сообщение для отправки
        exchange_manager: Менеджер exchanges
        routing_key: Ключ маршрутизации
        service: Имя сервиса
        
    Returns:
        bool: True если сообщение отправлено успешно
    """
    main_exchange = await get_main_exchange(exchange_manager)
    return await main_exchange.send_message(message, routing_key, service)


async def send_processing_message(message: Dict[str, Any], 
                                 exchange_manager: ExchangeManager,
                                 service: str = "unknown") -> bool:
    """
    Отправить сообщение для обработки
    
    Args:
        message: Сообщение для отправки
        exchange_manager: Менеджер exchanges
        service: Имя сервиса
        
    Returns:
        bool: True если сообщение отправлено успешно
    """
    main_exchange = await get_main_exchange(exchange_manager)
    return await main_exchange.send_processing_message(message, service)
