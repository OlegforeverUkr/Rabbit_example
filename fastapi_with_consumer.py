"""
FastAPI приложение с отправкой и получением сообщений
"""

import asyncio
import logging
from contextlib import asynccontextmanager
from fastapi import FastAPI
from rabbitmq.exchanges import send_main_message
from rabbitmq.queues import start_consuming, stop_consuming
from rabbitmq.config import QUEUE_CONFIGS

# Настройка логирования
logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

# Глобальная переменная для хранения задачи потребления
_consuming_task = None


async def handle_message(message: dict):
    """
    Обработчик сообщений из очереди
    
    Args:
        message: Сообщение из очереди
    """
    try:
        logger.info(f"📨 Получено сообщение: {message}")
        
        # Извлекаем данные из сообщения
        service = message.get("service", "unknown")
        data = message.get("data", {})
        action = data.get("action", "unknown")
        
        # Обработка в зависимости от типа сообщения
        if action == "user_registration":
            user_id = data.get("user_id")
            logger.info(f"✅ Обработка регистрации пользователя: {user_id}")
            
        elif action == "process_data":
            task = data.get("task")
            priority = data.get("priority", "normal")
            logger.info(f"✅ Обработка задачи: {task} (приоритет: {priority})")
            
        else:
            logger.info(f"✅ Обработка сообщения от сервиса {service}")
            
    except Exception as e:
        logger.error(f"❌ Ошибка обработки сообщения: {e}")


@asynccontextmanager
async def lifespan(app: FastAPI):
    """Lifespan для управления RabbitMQ соединениями"""
    try:
        await start_consuming(handle_message)
        yield
        
    except Exception as e:
        logger.error(f"❌ Ошибка инициализации: {e}")
        raise
    finally:
        logger.info("🛑 Остановка FastAPI...")
        await stop_consuming()


# Создание FastAPI приложения
app = FastAPI(
    title="RabbitMQ FastAPI with Consumer",
    description="FastAPI с отправкой и получением сообщений",
    version="1.0.0",
    lifespan=lifespan
)


@app.get("/")
async def root():
    """Корневой endpoint"""
    return {
        "message": "RabbitMQ FastAPI with Consumer",
        "status": "running",
        "queue": QUEUE_CONFIGS.name,
        "routing_key": QUEUE_CONFIGS.routing_key,
        "endpoints": [
            "/send-message",
            "/health"
        ]
    }


@app.post("/send-message")
async def send_message(message_data: dict):
    """
    Отправка сообщения в RabbitMQ
    
    Args:
        message_data: Данные сообщения
        
    Returns:
        Результат отправки
    """
    try:
        # Отправка сообщения
        success = await send_main_message(
            message=message_data,
            routing_key=QUEUE_CONFIGS.routing_key,
            service="fastapi_service"
        )
        
        if success:
            logger.info(f"✅ Сообщение отправлено: {message_data}")
            return {
                "success": True,
                "message": "Сообщение отправлено успешно",
                "data": message_data,
                "routing_key": QUEUE_CONFIGS.routing_key
            }
        else:
            logger.error("❌ Ошибка отправки сообщения")
            return {
                "success": False,
                "message": "Ошибка отправки сообщения"
            }
            
    except Exception as e:
        logger.error(f"❌ Ошибка в endpoint: {e}")
        return {
            "success": False,
            "message": str(e)
        }


@app.get("/health")
async def health_check():
    """Проверка здоровья приложения"""
    return {
        "status": "healthy",
        "service": "fastapi_with_consumer",
        "queue": QUEUE_CONFIGS.name,
        "routing_key": QUEUE_CONFIGS.routing_key,
        "consuming": "active"
    }


# Пример запуска
if __name__ == "__main__":
    import uvicorn
    
    logger.info("🚀 Запуск FastAPI с потребителем...")
    uvicorn.run(
        "fastapi_with_consumer:app",
        host="0.0.0.0",
        port=8001,
        reload=True,
        log_level="info"
    )
