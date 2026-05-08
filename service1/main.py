import os
import asyncio
from contextlib import asynccontextmanager
from fastapi import FastAPI, WebSocket, WebSocketDisconnect
from fastapi.responses import FileResponse
import aio_pika
from aio_pika import IncomingMessage

RABBITMQ_HOST = os.getenv("RABBITMQ_HOST")
RABBITMQ_PORT = os.getenv("RABBITMQ_PORT")
RABBITMQ_USER = os.getenv("RABBITMQ_USER")
RABBITMQ_PASS = os.getenv("RABBITMQ_PASS")
QUEUE_NAME = os.getenv("QUEUE_NAME")

connected_clients = set()

async def consume_rabbitmq():
    while True:
        await asyncio.sleep(5)
        connection = await aio_pika.connect_robust(
            f"amqp://{RABBITMQ_USER}:{RABBITMQ_PASS}@{RABBITMQ_HOST}:{RABBITMQ_PORT}/"
        )
        async with connection:
            channel = await connection.channel()
            queue = await channel.declare_queue(QUEUE_NAME, auto_delete=False)
            print(f"Waiting for messages in queue: '{QUEUE_NAME}'")

            async with queue.iterator() as queue_iter:
                message: IncomingMessage
                async for message in queue_iter:
                    async with message.process():
                        msg_body = message.body.decode()
                        print(f"Received {msg_body}")

                        dead_clients = set()
                        for client in connected_clients:
                            try:
                                await client.send_text(msg_body)
                            except (WebSocketDisconnect, RuntimeError, ConnectionError):
                                dead_clients.add(client)

                        connected_clients.difference_update(dead_clients)

@asynccontextmanager
async def lifespan(app: FastAPI):
    task = asyncio.create_task(consume_rabbitmq())
    yield
    task.cancel()
app = FastAPI(lifespan=lifespan)
@app.get("/")
async def get_page():
    return FileResponse("index.html")

@app.websocket("/ws")
async def websocket_endpoint(websocket: WebSocket):
    await websocket.accept()
    connected_clients.add(websocket)
    try:
        while True:
            await websocket.receive_text()
    except WebSocketDisconnect:
        connected_clients.remove(websocket)