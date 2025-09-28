# main.py
import asyncio
import uuid
import datetime
from typing import Optional, List, Dict, Set

from fastapi import FastAPI, WebSocket, WebSocketDisconnect, HTTPException, Query
from fastapi.middleware.cors import CORSMiddleware
from pydantic import BaseModel
from sqlmodel import SQLModel, Field, create_engine, Session, select

# -------------------------
# DB models (SQLModel)
# -------------------------
class User(SQLModel, table=True):
    id: Optional[int] = Field(default=None, primary_key=True)
    user_id: str = Field(index=True, unique=True)
    username: str
    age: Optional[int] = None
    gender: str
    created_at: datetime.datetime = Field(default_factory=datetime.datetime.utcnow)

class ChatSession(SQLModel, table=True):
    id: Optional[int] = Field(default=None, primary_key=True)
    session_id: str = Field(index=True, unique=True)
    user1_id: str
    user2_id: Optional[str] = None
    start_time: datetime.datetime = Field(default_factory=datetime.datetime.utcnow)
    end_time: Optional[datetime.datetime] = None
    active: bool = True

class Message(SQLModel, table=True):
    id: Optional[int] = Field(default=None, primary_key=True)
    session_id: str = Field(index=True)
    sender_id: str
    text: str
    timestamp: datetime.datetime = Field(default_factory=datetime.datetime.utcnow)

# -------------------------
# Init DB
# -------------------------
DATABASE_URL = "sqlite:///./anonx.db"
engine = create_engine(DATABASE_URL, connect_args={"check_same_thread": False})
SQLModel.metadata.create_all(engine)

# -------------------------
# FastAPI app
# -------------------------
app = FastAPI(title="AnonX Backend (prototype)")

# allow CORS (in prod restrict origins)
app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],  # change to your frontend origin
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)

# -------------------------
# In-memory helpers / state
# -------------------------
waiting_queue: List[str] = []  # list of user_id waiting
waiting_lock = asyncio.Lock()
user_sessions: Dict[str, str] = {}  # user_id -> session_id
sessions_ws: Dict[str, Set[WebSocket]] = {}  # session_id -> set(websockets)
SESSION_TTL_SECONDS = 15 * 60  # 15 minutes

# -------------------------
# Pydantic request models
# -------------------------
class RegisterIn(BaseModel):
    username: str
    age: Optional[int] = None
    gender: str  # "male" or "female"

class RegisterOut(BaseModel):
    user_id: str

class MatchIn(BaseModel):
    user_id: str

class MsgIn(BaseModel):
    user_id: str
    session_id: str
    text: str

# -------------------------
# Utility DB functions
# -------------------------
def create_user_db(username: str, age: Optional[int], gender: str) -> str:
    uid = str(uuid.uuid4())
    with Session(engine) as s:
        user = User(user_id=uid, username=username, age=age, gender=gender)
        s.add(user)
        s.commit()
    return uid

def get_user_by_id(user_id: str) -> Optional[User]:
    with Session(engine) as s:
        statement = select(User).where(User.user_id == user_id)
        res = s.exec(statement).first()
        return res

def create_session_db(user1_id: str, user2_id: str) -> str:
    sid = str(uuid.uuid4())
    with Session(engine) as s:
        cs = ChatSession(session_id=sid, user1_id=user1_id, user2_id=user2_id)
        s.add(cs)
        s.commit()
    return sid

def set_session_inactive(session_id: str):
    with Session(engine) as s:
        statement = select(ChatSession).where(ChatSession.session_id == session_id)
        cs = s.exec(statement).first()
        if cs:
            cs.active = False
            cs.end_time = datetime.datetime.utcnow()
            s.add(cs)
            s.commit()

def save_message_db(session_id: str, sender_id: str, text: str):
    with Session(engine) as s:
        m = Message(session_id=session_id, sender_id=sender_id, text=text)
        s.add(m)
        s.commit()

def get_messages_db(session_id: str, limit: int = 100) -> List[Dict]:
    with Session(engine) as s:
        statement = select(Message).where(Message.session_id == session_id).order_by(Message.timestamp)
        rows = s.exec(statement).all()[-limit:]
        return [{"sender_id": r.sender_id, "text": r.text, "timestamp": r.timestamp.isoformat()} for r in rows]

# -------------------------
# Background expiry
# -------------------------
async def expire_session_after(session_id: str, seconds: int = SESSION_TTL_SECONDS):
    await asyncio.sleep(seconds)
    # mark inactive and notify participants
    set_session_inactive(session_id)
    # notify connected websockets
    conns = sessions_ws.get(session_id, set())
    payload = {"type": "system", "event": "session_expired", "session_id": session_id}
    for ws in list(conns):
        try:
            await ws.send_json(payload)
        except Exception:
            pass
    # cleanup in-memory maps
    sessions_ws.pop(session_id, None)
    # remove any user_sessions mapping that points to this session
    to_remove = [u for u, s in user_sessions.items() if s == session_id]
    for u in to_remove:
        user_sessions.pop(u, None)

# -------------------------
# MATCH endpoint (find partner)
# -------------------------
@app.post("/register", response_model=RegisterOut)
async def register(in_data: RegisterIn):
    if in_data.gender not in ("male", "female"):
        raise HTTPException(status_code=400, detail="gender must be 'male' or 'female'")
    uid = create_user_db(in_data.username, in_data.age, in_data.gender)
    return {"user_id": uid}

@app.post("/match")
async def match_endpoint(in_data: MatchIn):
    user = get_user_by_id(in_data.user_id)
    if not user:
        raise HTTPException(status_code=404, detail="user not found")

    # if already in active session, return it
    existing = user_sessions.get(in_data.user_id)
    if existing:
        return {"status": "matched", "session_id": existing}

    async with waiting_lock:
        # try to find partner in queue (first that isn't self)
        partner_id = None
        for idx, uid in enumerate(waiting_queue):
            if uid != in_data.user_id:
                partner_id = uid
                waiting_queue.pop(idx)
                break

        if partner_id:
            # create session
            session_id = create_session_db(in_data.user_id, partner_id)
            user_sessions[in_data.user_id] = session_id
            user_sessions[partner_id] = session_id
            sessions_ws.setdefault(session_id, set())
            # start expiry background task
            asyncio.create_task(expire_session_after(session_id))
            return {"status": "matched", "session_id": session_id, "partner_id": partner_id}
        else:
            # add to waiting queue if not already present
            if in_data.user_id not in waiting_queue:
                waiting_queue.append(in_data.user_id)
            return {"status": "waiting"}

@app.post("/skip")
async def skip_endpoint(in_data: MatchIn):
    # close current session if any and try to match again
    sid = user_sessions.pop(in_data.user_id, None)
    if sid:
        set_session_inactive(sid)
        sessions_ws.pop(sid, None)
        # remove the other user's mapping
        other = None
        with Session(engine) as s:
            stmt = select(ChatSession).where(ChatSession.session_id == sid)
            cs = s.exec(stmt).first()
            if cs:
                other = cs.user1_id if cs.user2_id == in_data.user_id else cs.user2_id
        if other:
            user_sessions.pop(other, None)

    # Now request match anew
    return await match_endpoint(in_data)

@app.post("/message")
async def post_message(in_data: MsgIn):
    if len(in_data.text) > 1000:
        raise HTTPException(status_code=400, detail="message too long")
    # save
    save_message_db(in_data.session_id, in_data.user_id, in_data.text)
    # broadcast to websockets if present
    conns = sessions_ws.get(in_data.session_id, set())
    payload = {"type": "message", "sender_id": in_data.user_id, "text": in_data.text, "session_id": in_data.session_id}
    for ws in list(conns):
        try:
            await ws.send_json(payload)
        except Exception:
            pass
    return {"status": "sent"}

@app.get("/messages")
async def get_messages(session_id: str = Query(...), limit: int = 100):
    msgs = get_messages_db(session_id, limit=limit)
    return {"messages": msgs}

# -------------------------
# WebSocket endpoint for real-time chat
# Client should connect to: ws://HOST:PORT/ws/{session_id}?user_id=XXX
# -------------------------
@app.websocket("/ws/{session_id}")
async def websocket_endpoint(websocket: WebSocket, session_id: str, user_id: str = Query(...)):
    # accept connection
    await websocket.accept()
    # simple auth: check session exists and user belongs to it
    with Session(engine) as s:
        stmt = select(ChatSession).where(ChatSession.session_id == session_id)
        cs = s.exec(stmt).first()
        if not cs or not cs.active:
            await websocket.send_json({"type": "error", "detail": "invalid or inactive session"})
            await websocket.close()
            return
        if user_id not in (cs.user1_id, cs.user2_id):
            await websocket.send_json({"type": "error", "detail": "user not in session"})
            await websocket.close()
            return

    # register websocket
    sessions_ws.setdefault(session_id, set()).add(websocket)
    try:
        await websocket.send_json({"type": "system", "event": "connected", "session_id": session_id})
        while True:
            data = await websocket.receive_json()
            # expect { action: "message", text: "..." }
            action = data.get("action")
            if action == "message":
                text = data.get("text", "")
                if not isinstance(text, str) or len(text) > 1000:
                    await websocket.send_json({"type":"error","detail":"invalid text"})
                    continue
                # persist and broadcast
                save_message_db(session_id, user_id, text)
                payload = {"type": "message", "sender_id": user_id, "text": text, "session_id": session_id}
                conns = sessions_ws.get(session_id, set())
                for ws in list(conns):
                    try:
                        await ws.send_json(payload)
                    except Exception:
                        pass
            else:
                await websocket.send_json({"type":"error","detail":"unknown action"})
    except WebSocketDisconnect:
        # remove ws
        conns = sessions_ws.get(session_id, set())
        conns.discard(websocket)
    except Exception:
        conns = sessions_ws.get(session_id, set())
        conns.discard(websocket)
