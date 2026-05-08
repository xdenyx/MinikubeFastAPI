import os
import aio_pika
from fastapi import FastAPI, Form
from fastapi.responses import FileResponse

RABBITMQ_HOST = os.getenv("RABBITMQ_HOST")
RABBITMQ_PORT = os.getenv("RABBITMQ_PORT")
RABBITMQ_USER = os.getenv("RABBITMQ_USER")
RABBITMQ_PASS = os.getenv("RABBITMQ_PASS")
QUEUE_NAME = os.getenv("QUEUE_NAME")
app = FastAPI()
@app.get("/")
async def get_page():
    return FileResponse("index.html")
@app.post("/send")
async def send_message(message: str = Form(...)):
    try:
        connection = await aio_pika.connect_robust(
            f"amqp://{RABBITMQ_USER}:{RABBITMQ_PASS}@{RABBITMQ_HOST}:{RABBITMQ_PORT}/"
        )
        async with connection:
            channel = await connection.channel()
            await channel.declare_queue(QUEUE_NAME, auto_delete=False)

            await channel.default_exchange.publish(
                aio_pika.Message(body=message.encode()),
                routing_key=QUEUE_NAME,
            )
            print(f"[x] Sent '{message}'")
            return {"status": "success", "message": message}
    except Exception as e:
        print(f"Помилка відправки: {e}")
        return {"status": "error"}