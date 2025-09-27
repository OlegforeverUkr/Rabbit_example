# Инструкция по использованию

## 🎯 Быстрый старт

### 1. Запуск RabbitMQ
```bash
docker-compose up -d
```

### 2. Установка зависимостей
```bash
pip install -e .
```

### 3. Демонстрация
```bash
python main.py
```

## 📦 Использование в проекте

### Для сервиса-отправителя

1. Скопируйте папку `exchanges/` в ваш проект
2. Скопируйте файл `config.py` в ваш проект
3. Используйте в коде:

```python
from exchanges import ExchangeManager, ErrorExchange, MainExchange
from config import get_rabbitmq_config, get_exchange_configs

async def main():
    # Получение конфигурации
    rabbitmq_config = get_rabbitmq_config()
    exchange_configs = get_exchange_configs()
    
    # Создание менеджера
    exchange_manager = ExchangeManager(
        host=rabbitmq_config.host,
        port=rabbitmq_config.port,
        username=rabbitmq_config.username,
        password=rabbitmq_config.password
    )
    
    # Использование контекстного менеджера
    async with exchange_manager.connection_context():
        # Настройка exchange'ов
        await exchange_manager.setup_exchanges(exchange_configs)
        
        # Создание экземпляров
        error_exchange = ErrorExchange(exchange_manager)
        main_exchange = MainExchange(exchange_manager)
        
        # Настройка
        await error_exchange.setup()
        await main_exchange.setup()
        
        # Отправка сообщений
        await main_exchange.send_message({"data": "value"}, "main", "my_service")
        await error_exchange.send_error("Something wrong", "my_service")
```

### Для сервиса-получателя

1. Скопируйте папку `queues/` в ваш проект
2. Скопируйте файл `config.py` в ваш проект
3. Используйте в коде:

```python
from queues import QueueManager, AuthQueue, NotificationQueue
from config import get_rabbitmq_config, get_service_queue_configs

async def main():
    # Получение конфигурации
    rabbitmq_config = get_rabbitmq_config()
    queue_configs = get_service_queue_configs("my_service")
    
    # Создание менеджера
    queue_manager = QueueManager(
        host=rabbitmq_config.host,
        port=rabbitmq_config.port,
        username=rabbitmq_config.username,
        password=rabbitmq_config.password
    )
    
    # Использование контекстного менеджера
    async with queue_manager.connection_context():
        # Настройка очередей
        await queue_manager.setup_queues(queue_configs)
        
        # Создание экземпляров
        auth_queue = AuthQueue(queue_manager)
        notification_queue = NotificationQueue(queue_manager)
        
        # Настройка
        await auth_queue.setup()
        await notification_queue.setup()
        
        # Обработчики сообщений
        async def handle_auth(message):
            print(f"Auth message: {message}")
        
        async def handle_notification(message):
            print(f"Notification: {message}")
        
        # Начало потребления
        await auth_queue.start_consuming(handle_auth)
        await notification_queue.start_consuming(handle_notification)
        
        # Бесконечный цикл
        while True:
            await asyncio.sleep(1)
```

### Для FastAPI приложения

1. Скопируйте папку `exchanges/` в ваш проект
2. Скопируйте файл `config.py` в ваш проект
3. Используйте в lifespan:

```python
from fastapi import FastAPI
from contextlib import asynccontextmanager
from exchanges import ExchangeManager, ErrorExchange, MainExchange
from config import get_rabbitmq_config, get_exchange_configs

# Глобальные переменные
exchange_manager = None
error_exchange = None
main_exchange = None

@asynccontextmanager
async def lifespan(app: FastAPI):
    global exchange_manager, error_exchange, main_exchange
    
    # Инициализация
    rabbitmq_config = get_rabbitmq_config()
    exchange_configs = get_exchange_configs()
    
    exchange_manager = ExchangeManager(
        host=rabbitmq_config.host,
        port=rabbitmq_config.port,
        username=rabbitmq_config.username,
        password=rabbitmq_config.password
    )
    
    await exchange_manager.connect()
    await exchange_manager.setup_exchanges(exchange_configs)
    
    error_exchange = ErrorExchange(exchange_manager)
    main_exchange = MainExchange(exchange_manager)
    
    await error_exchange.setup()
    await main_exchange.setup()
    
    yield
    
    # Закрытие
    await exchange_manager.disconnect()

app = FastAPI(lifespan=lifespan)

@app.post("/send-message")
async def send_message(message_data: dict):
    success = await main_exchange.send_message(message_data, "main", "fastapi_service")
    return {"success": success}
```

## ⚙️ Конфигурация

### Настройка RabbitMQ
В файле `config.py` измените параметры подключения:

```python
RABBITMQ_CONFIG = RabbitMQConfig(
    host="your-rabbitmq-host",
    port=5672,
    username="your-username",
    password="your-password",
    virtual_host="/"
)
```

### Добавление новых exchange'ов
В файле `config.py` добавьте в `EXCHANGE_CONFIGS`:

```python
ExchangeConfig(
    name="your_exchange",
    type="direct",  # или "fanout", "topic", "headers"
    durable=True
)
```

### Добавление новых очередей
В файле `config.py` добавьте в `SERVICE_QUEUE_CONFIGS`:

```python
"your_service": [
    QueueConfig(
        name="your_queue",
        exchange_name="your_exchange",
        routing_key="your_key",
        durable=True
    )
]
```

## 🔧 Создание собственных exchange'ов и очередей

### Создание нового exchange'а

1. Создайте файл `exchanges/your_exchange.py`:

```python
import asyncio
import logging
from typing import Dict, Any, Optional
from .exchange_manager import ExchangeManager, ExchangeConfig

logger = logging.getLogger(__name__)

class YourExchange:
    def __init__(self, exchange_manager: ExchangeManager):
        self.exchange_manager = exchange_manager
        self.exchange_name = "your_exchange"
        self.exchange_type = "direct"
    
    async def setup(self) -> bool:
        config = ExchangeConfig(
            name=self.exchange_name,
            type=self.exchange_type,
            durable=True
        )
        return await self.exchange_manager.create_exchange(config)
    
    async def send_message(self, message: Dict[str, Any], routing_key: str = "default") -> bool:
        return await self.exchange_manager.send_message(
            exchange_name=self.exchange_name,
            routing_key=routing_key,
            message=message
        )
```

2. Добавьте в `exchanges/__init__.py`:

```python
from .your_exchange import YourExchange

__all__ = [
    'ExchangeManager',
    'ErrorExchange', 
    'MainExchange',
    'YourExchange'  # Добавить сюда
]
```

### Создание новой очереди

1. Создайте файл `queues/your_queue.py`:

```python
import asyncio
import logging
from typing import Dict, Any, Callable, Awaitable, Optional
from .queue_manager import QueueManager, QueueConfig

logger = logging.getLogger(__name__)

class YourQueue:
    def __init__(self, queue_manager: QueueManager):
        self.queue_manager = queue_manager
        self.queue_name = "your_queue"
        self.exchange_name = "your_exchange"
        self.routing_key = "your_key"
    
    async def setup(self) -> bool:
        config = QueueConfig(
            name=self.queue_name,
            exchange_name=self.exchange_name,
            routing_key=self.routing_key,
            durable=True
        )
        return await self.queue_manager.create_queue(config)
    
    async def start_consuming(self, callback: Callable[[Dict[str, Any]], Awaitable[None]], auto_ack: bool = True) -> bool:
        return await self.queue_manager.start_consuming(
            queue_name=self.queue_name,
            callback=callback,
            auto_ack=auto_ack
        )
    
    async def stop_consuming(self) -> bool:
        return await self.queue_manager.stop_consuming(self.queue_name)
```

2. Добавьте в `queues/__init__.py`:

```python
from .your_queue import YourQueue

__all__ = [
    'QueueManager',
    'AuthQueue',
    'NotificationQueue',
    'YourQueue'  # Добавить сюда
]
```

## 🚨 Устранение неполадок

### Ошибка подключения к RabbitMQ
- Убедитесь, что RabbitMQ запущен: `docker-compose ps`
- Проверьте порты: 5672 (AMQP), 15672 (Management)
- Проверьте логи: `docker-compose logs rabbitmq`

### Ошибки импорта
- Убедитесь, что установлены зависимости: `pip install -e .`
- Проверьте, что папки `exchanges/` и `queues/` скопированы в проект

### Ошибки в коде
- Проверьте, что все async функции вызываются с `await`
- Убедитесь, что используется контекстный менеджер `connection_context()`

## 📚 Дополнительные ресурсы

- [RabbitMQ Documentation](https://www.rabbitmq.com/documentation.html)
- [aio-pika Documentation](https://aio-pika.readthedocs.io/)
- [FastAPI Lifespan](https://fastapi.tiangolo.com/advanced/events/)
