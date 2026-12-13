import json
import os
import sqlite3
import uuid
from fastapi import FastAPI, WebSocket, WebSocketDisconnect, UploadFile, File, HTTPException
from fastapi.staticfiles import StaticFiles
from pydantic import BaseModel

app = FastAPI()
os.makedirs("uploads", exist_ok=True)
app.mount("/uploads", StaticFiles(directory="uploads"), name="uploads")

conn = sqlite3.connect("super_telegram.db", check_same_thread=False)
cursor = conn.cursor()

# جداول کاربران، اتاق‌ها (پی‌وی/گروه/کانال) و پیام‌ها
cursor.execute("CREATE TABLE IF NOT EXISTS users (username TEXT PRIMARY KEY, password TEXT)")
cursor.execute("CREATE TABLE IF NOT EXISTS rooms (id TEXT PRIMARY KEY, name TEXT, type TEXT, owner TEXT)")
cursor.execute("""
    CREATE TABLE IF NOT EXISTS messages (
        id INTEGER PRIMARY KEY AUTOINCREMENT,
        room_id TEXT,
        sender TEXT,
        msg_type TEXT,
        content TEXT,
        is_read INTEGER DEFAULT 0
    )
""")
# ایجاد یک کانال عمومی پیش‌فرض
cursor.execute("INSERT OR IGNORE INTO rooms VALUES ('general_channel', 'کانال اطلاع‌رسانی عمومی', 'channel', 'admin')")
conn.commit()

class AuthData(BaseModel):
    username: str
    password: str

class RoomData(BaseModel):
    name: str
    type: str  # 'group' یا 'channel'
    owner: str

class ConnectionManager:
    def __init__(self):
        self.active_users: dict[str, WebSocket] = {}

    async def connect(self, username: str, websocket: WebSocket):
        await websocket.accept()
        self.active_users[username] = websocket
        await self.broadcast({"action": "online_users", "users": list(self.active_users.keys())})

    def disconnect(self, username: str):
        if username in self.active_users:
            del self.active_users[username]

    async def broadcast(self, message: dict):
        for ws in self.active_users.values():
            await ws.send_text(json.dumps(message))

manager = ConnectionManager()

@app.post("/auth")
async def auth(data: AuthData):
    cursor.execute("SELECT password FROM users WHERE username = ?", (data.username,))
    row = cursor.fetchone()
    if row:
        if row[0] == data.password:
            return {"status": "ok"}
        raise HTTPException(status_code=400, detail="رمز اشتباه است")
    cursor.execute("INSERT INTO users VALUES (?, ?)", (data.username, data.password))
    conn.commit()
    return {"status": "registered"}

@app.post("/create_room")
async def create_room(data: RoomData):
    room_id = f"{data.type}_{uuid.uuid4().hex[:6]}"
    cursor.execute("INSERT INTO rooms VALUES (?, ?, ?, ?)", (room_id, data.name, data.type, data.owner))
    conn.commit()
    await manager.broadcast({"action": "refresh_chats"})
    return {"room_id": room_id}

@app.get("/chats/{username}")
async def get_chats(username: str):
    cursor.execute("SELECT username FROM users WHERE username != ?", (username,))
    users = [{"id": f"pv_{'_'.join(sorted([username, r[0]]))}", "name": r[0], "type": "pv", "owner": ""} for r in cursor.fetchall()]
    
    cursor.execute("SELECT id, name, type, owner FROM rooms")
    rooms = [{"id": r[0], "name": r[1], "type": r[2], "owner": r[3]} for r in cursor.fetchall()]
    return {"chats": rooms + users, "online": list(manager.active_users.keys())}

@app.get("/history/{room_id}")
async def get_history(room_id: str):
    cursor.execute("SELECT id, sender, msg_type, content, is_read FROM messages WHERE room_id = ? ORDER BY id ASC", (room_id,))
    return {"messages": [{"id": r[0], "sender": r[1], "type": r[2], "content": r[3], "is_read": r[4]} for r in cursor.fetchall()]}

@app.post("/upload")
async def upload_file(file: UploadFile = File(...)):
    ext = file.filename.split(".")[-1]
    filename = f"{uuid.uuid4()}.{ext}"
    with open(os.path.join("uploads", filename), "wb") as f:
        f.write(await file.read())
    return {"url": f"/uploads/{filename}"}

@app.websocket("/ws/{username}")
async def websocket_endpoint(websocket: WebSocket, username: str):
    await manager.connect(username, websocket)
    try:
        while True:
            data = json.loads(await websocket.receive_text())
            action = data.get("action")

            if action == "send_message":
                room_id = data["room_id"]
                cursor.execute(
                    "INSERT INTO messages (room_id, sender, msg_type, content, is_read) VALUES (?, ?, ?, ?, 0)",
                    (room_id, username, data["type"], data["content"])
                )
                conn.commit()
                await manager.broadcast({
                    "action": "new_message",
                    "room_id": room_id,
                    "data": {"id": cursor.lastrowid, "sender": username, "type": data["type"], "content": data["content"], "is_read": 0}
                })
            elif action == "typing":
                await manager.broadcast({"action": "typing", "room_id": data["room_id"], "user": username})
            elif action == "mark_read":
                cursor.execute("UPDATE messages SET is_read = 1 WHERE room_id = ? AND sender != ?", (data["room_id"], username))
                conn.commit()
                await manager.broadcast({"action": "messages_read", "room_id": data["room_id"], "by": username})
    except WebSocketDisconnect:
        manager.disconnect(username)
        await manager.broadcast({"action": "online_users", "users": list(manager.active_users.keys())})
