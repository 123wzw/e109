from fastapi import FastAPI, WebSocket, WebSocketDisconnect, Query
from fastapi.staticfiles import StaticFiles
from fastapi.responses import FileResponse
from typing import Dict, List, Optional
import asyncio
import json
import os

app = FastAPI()

app.mount("/static", StaticFiles(directory="."), name="static")


@app.get("/")
async def get():
    return FileResponse(os.path.join(os.path.dirname(__file__), "index.html"))


class RoomState:
    def __init__(self):
        self.connections: List[WebSocket] = []
        self.users: Dict[WebSocket, str] = {}
        self.lock = asyncio.Lock()
        self.server_seq: int = 0
        self.message_queue = asyncio.Queue()
        self.worker_task = None


class ConnectionManager:
    def __init__(self):
        self.rooms: Dict[str, RoomState] = {}

    async def connect(self, websocket: WebSocket, room_id: str, username: str) -> int:
        await websocket.accept()
        if room_id not in self.rooms:
            self.rooms[room_id] = RoomState()
            self.rooms[room_id].worker_task = asyncio.create_task(
                self._process_queue(room_id)
            )
        self.rooms[room_id].connections.append(websocket)
        self.rooms[room_id].users[websocket] = username
        await self.broadcast_user_list(room_id)
        return self.rooms[room_id].server_seq

    async def disconnect(self, websocket: WebSocket, room_id: str):
        if room_id in self.rooms:
            if websocket in self.rooms[room_id].connections:
                self.rooms[room_id].connections.remove(websocket)
            if websocket in self.rooms[room_id].users:
                del self.rooms[room_id].users[websocket]
            if not self.rooms[room_id].connections:
                if self.rooms[room_id].worker_task:
                    self.rooms[room_id].worker_task.cancel()
                del self.rooms[room_id]
            else:
                await self.broadcast_user_list(room_id)

    async def broadcast_user_list(self, room_id: str):
        if room_id not in self.rooms:
            return
        room = self.rooms[room_id]
        user_list = list(room.users.values())
        message = json.dumps({
            "type": "user_list",
            "users": user_list
        })
        for connection in room.connections:
            try:
                await connection.send_text(message)
            except Exception:
                pass

    async def _process_queue(self, room_id: str):
        while True:
            if room_id not in self.rooms:
                break
            room = self.rooms[room_id]
            message, sender = await room.message_queue.get()
            async with room.lock:
                room.server_seq += 1
                broadcast_msg = json.dumps({
                    "type": "update",
                    "seq": room.server_seq,
                    "data": message
                })
                for connection in room.connections:
                    if connection != sender:
                        try:
                            await connection.send_text(broadcast_msg)
                        except Exception:
                            pass
            room.message_queue.task_done()

    async def handle_message(self, message: str, websocket: WebSocket, room_id: str):
        if room_id not in self.rooms:
            return

        room = self.rooms[room_id]
        
        try:
            parsed = json.loads(message)
            client_seq = parsed.get("seq")
            data = parsed.get("data")

            if client_seq is None or data is None:
                await websocket.send_text(json.dumps({
                    "type": "error",
                    "message": "Invalid message format"
                }))
                return

            expected_seq = room.server_seq + 1
            if client_seq != expected_seq:
                await websocket.send_text(json.dumps({
                    "type": "resync",
                    "current_seq": room.server_seq
                }))
                return

            await room.message_queue.put((data, websocket))
            await websocket.send_text(json.dumps({
                "type": "ack",
                "seq": client_seq
            }))

        except json.JSONDecodeError:
            await websocket.send_text(json.dumps({
                "type": "error",
                "message": "Invalid JSON"
            }))

    async def send_init(self, websocket: WebSocket, room_id: str):
        if room_id in self.rooms:
            room = self.rooms[room_id]
            user_list = list(room.users.values())
            await websocket.send_text(json.dumps({
                "type": "init",
                "current_seq": room.server_seq,
                "users": user_list
            }))


manager = ConnectionManager()


@app.websocket("/ws/{room_id}")
async def websocket_endpoint(websocket: WebSocket, room_id: str, username: Optional[str] = Query(None)):
    if not username:
        username = f"User_{id(websocket) % 10000}"
    init_seq = await manager.connect(websocket, room_id, username)
    try:
        await manager.send_init(websocket, room_id)
        while True:
            data = await websocket.receive_text()
            await manager.handle_message(data, websocket, room_id)
    except WebSocketDisconnect:
        await manager.disconnect(websocket, room_id)
