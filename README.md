# RabbitMQ Demo Project

Асинхронный скелет для работы с RabbitMQ, включающий отдельные папки для exchanges и queues с готовыми заготовками для вставки в проекты.

## 🚀 Возможности

- **Асинхронная реализация** - полная поддержка async/await
- **Модульная архитектура** - отдельные папки для exchanges и queues
- **Контекстные менеджеры** - автоматическое управление соединениями
- **Готовые заготовки** - можно вставлять в любой проект
- **Конфигурационная система** - централизованные настройки

## 📁 Структура проекта

```
├── docker-compose.yml          # Конфигурация RabbitMQ
├── config.py                   # Централизованная конфигурация
├── main.py                     # Демонстрация системы
├── exchanges/                  # Папка для работы с exchange'ами
│   ├── __init__.py
│   ├── exchange_manager.py     # Основной менеджер exchanges
│   ├── error_exchange.py       # Exchange для ошибок
│   └── main_exchange.py        # Основной exchange
├── queues/                     # Папка для работы с очередями
│   ├── __init__.py
│   ├── queue_manager.py        # Основной менеджер queues
│   ├── auth_queue.py           # Очередь аутентификации
│   └── notification_queue.py   # Очередь уведомлений
├── examples/                   # Примеры использования
│   ├── sender_service.py       # Сервис-отправитель
│   ├── receiver_service.py     # Сервис-получатель
│   └── fastapi_example.py      # FastAPI приложение
└── pyproject.toml              # Зависимости проекта
```

## 🛠 Установка и запуск

### 1. Запуск RabbitMQ

```bash
# Запуск RabbitMQ в Docker
docker-compose up -d

# Проверка статуса
docker-compose ps
```

### 2. Установка зависимостей

```bash
# Установка зависимостей
pip install -e .

# Или с помощью uv
uv sync
```

### 3. Запуск демонстрации

```bash
# Запуск основной демонстрации
python main.py

# Запуск сервиса уведомлений (в отдельном терминале)
python examples/notification_service.py

# Запуск FastAPI приложения
python examples/fastapi_example.py
```

## 🔧 Конфигурация

### Exchange'ы и очереди

В файле `rabbitmq_config.py` определены следующие exchange'ы:

- **error_exchange** - для сообщений об ошибках
- **main_exchange** - для основных сообщений
- **auth_exchange** - для событий аутентификации
- **notification_exchange** - для уведомлений (fanout)
- **analytics_exchange** - для аналитических данных (topic)

### Сервисы

Каждый сервис может использовать только нужные ему exchange'ы:

```python
SERVICE_CONFIGS = {
    "auth_service": ["auth", "error", "notification"],
    "user_service": ["main", "auth", "error", "notification", "analytics"],
    "notification_service": ["notification", "error"],
    "analytics_service": ["analytics", "error"],
    "main_service": ["main", "error", "analytics"]
}
```

## 📖 Использование

### Отправка сообщений из любых модулей

```python
from rabbitmq_global import send_main_message, send_error, send_warning, send_critical_error

async def my_function():
    # Отправка основного сообщения
    await send_main_message(
        message={"action": "user_registration", "user_id": "123"},
        routing_key="main",
        service="my_service"
    )
    
    # Отправка ошибки
    await send_error(
        error_message="Ошибка подключения к БД",
        service="my_service",
        level="error",
        context={"database": "postgresql"}
    )
    
    # Отправка предупреждения
    await send_warning(
        warning_message="Высокая нагрузка",
        service="my_service",
        context={"cpu_usage": 85}
    )
    
    # Отправка критической ошибки
    await send_critical_error(
        error_message="Сервис недоступен",
        service="my_service",
        context={"service": "database", "status": "down"}
    )
```

### В сервисах

```python
class UserService:
    async def register_user(self, user_data):
        try:
            # Логика регистрации
            user_id = "user_123"
            
            # Отправка сообщения
            await send_main_message(
                message={"action": "user_registered", "user_id": user_id},
                routing_key="main",
                service="user_service"
            )
            
        except Exception as e:
            # Отправка ошибки
            await send_error(f"Ошибка регистрации: {str(e)}", "user_service")
```

### В FastAPI приложении

```python
from fastapi import FastAPI
from rabbitmq_global import send_main_message, send_error

app = FastAPI()

@app.post("/send-message")
async def send_message(message_data: dict):
    success = await send_main_message(message_data, "main", "fastapi_service")
    return {"success": success}

@app.post("/send-error")
async def send_error_endpoint(error_data: dict):
    success = await send_error(
        error_data.get("error", "Unknown error"),
        "fastapi_service",
        error_data.get("level", "error")
    )
    return {"success": success}
```

## 🌐 RabbitMQ Management UI

После запуска RabbitMQ доступен веб-интерфейс:

- **URL**: http://localhost:15672
- **Логин**: admin
- **Пароль**: admin123

## 🔍 Мониторинг

В Management UI можно:

- Просматривать созданные exchange'ы и очереди
- Мониторить количество сообщений в очередях
- Отслеживать производительность
- Управлять соединениями

## 📝 Примеры

### Отправка сообщения об ошибке

```python
error_message = {
    "service": "my_service",
    "error": "Something went wrong",
    "level": "error",
    "timestamp": str(int(time.time()))
}

send_to_exchange("error_exchange", "error", error_message)
```

### Отправка уведомления

```python
notification = {
    "user_id": "user_123",
    "type": "welcome",
    "message": "Добро пожаловать!",
    "timestamp": str(int(time.time()))
}

send_to_exchange("notification_exchange", "", notification)
```

### Отправка аналитики

```python
analytics = {
    "event_type": "user_action",
    "user_id": "user_123",
    "data": {"action": "click", "page": "home"},
    "timestamp": str(int(time.time()))
}

send_to_exchange("analytics_exchange", "analytics.user.action", analytics)
```

## 🚨 Устранение неполадок

### RabbitMQ не запускается

```bash
# Проверка логов
docker-compose logs rabbitmq

# Перезапуск
docker-compose restart rabbitmq
```

### Ошибки подключения

1. Убедитесь, что RabbitMQ запущен: `docker-compose ps`
2. Проверьте порты: 5672 (AMQP), 15672 (Management)
3. Проверьте логи приложения

### Очистка данных

```bash
# Остановка и удаление контейнеров
docker-compose down

# Удаление volumes (очистка данных)
docker-compose down -v
```

## 📚 Дополнительные ресурсы

- [RabbitMQ Documentation](https://www.rabbitmq.com/documentation.html)
- [Pika Python Client](https://pika.readthedocs.io/)
- [FastAPI Lifespan](https://fastapi.tiangolo.com/advanced/events/)
