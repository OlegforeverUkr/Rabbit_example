"""
Минимальный пример FastAPI с RabbitMQ
"""

import logging
from fastapi import FastAPI
from rabbitmq.exchanges import send_main_message

# Настройка логирования
logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

# Создание FastAPI приложения
app = FastAPI(title="RabbitMQ Demo API")


@app.get("/")
async def root():
    """Корневой endpoint"""
    return {
        "message": "RabbitMQ Demo API",
        "status": "running",
        "endpoints": ["/send-message"]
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
        # Отправка сообщения (exchange создастся автоматически если его нет)
        success = await send_main_message(
            message=message_data,
            routing_key="main2",
            service="fastapi_service"
        )
        
        if success:
            logger.info(f"✅ Сообщение отправлено: {message_data}")
            return {
                "success": True,
                "message": "Сообщение отправлено успешно",
                "data": message_data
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


# Пример запуска
if __name__ == "__main__":
    import uvicorn
    
    logger.info("🚀 Запуск FastAPI приложения...")
    uvicorn.run(
        "fastapi_example:app",
        host="0.0.0.0",
        port=8000,
        reload=True,
        log_level="info"
    )
