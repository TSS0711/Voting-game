import asyncio, hashlib, hmac, json, os, random, secrets
from fastapi import FastAPI, Header, HTTPException, WebSocket, WebSocketDisconnect
from fastapi.responses import HTMLResponse
from pydantic import BaseModel

app = FastAPI()
rooms = {}
sessions = {}
SAVES_FILE = "saved_questions.json"

def load_all_saves():
    if not os.path.exists(SAVES_FILE):
        return {}
    try:
        with open(SAVES_FILE, "r", encoding="utf-8") as f:
            return json.load(f)
    except Exception:
        return {}

def write_all_saves(data):
    with open(SAVES_FILE, "w", encoding="utf-8") as f:
        json.dump(data, f, ensure_ascii=False, indent=2)

def hash_password(password: str, salt_hex: str) -> str:
    return hashlib.pbkdf2_hmac("sha256", password.encode("utf-8"), bytes.fromhex(salt_hex), 100_000).hex()

class AuthRequest(BaseModel):
    name: str
    password: str

class SaveRequest(BaseModel):
    questions: list[str]

def generate_pin():
    while True:
        pin = str(random.randint(1000, 9999))
        if pin not in rooms:
            return pin

async def broadcast(room, message: dict):
    data = json.dumps(message)
    for ws in list(room["players"].keys()):
        try:
            await ws.send_text(data)
        except Exception:
            pass

async def show_results(pin: str):
    room = rooms.get(pin)
    if not room or room["phase"] != "voting":
        return
    room["phase"] = "results"
    if room.get("timer_task"):
        room["timer_task"].cancel()
        room["timer_task"] = None
    tallies = {name: 0 for name in room["players"].values()}
    for voted_name in room["votes"].values():
        if voted_name in tallies:
            tallies[voted_name] += 1
            room["total_scores"][voted_name] = room["total_scores"].get(voted_name, 0) + 1
    await broadcast(room, {"type": "results", "question": room["questions"][room["round"]], "tallies": tallies})

async def run_timer(pin: str, seconds: int):
    try:
        for remaining in range(seconds, 0, -1):
            room = rooms.get(pin)
            if not room or room["phase"] != "voting":
                return
            await broadcast(room, {"type": "timer_tick", "seconds": remaining})
            await asyncio.sleep(1)
        await show_results(pin)
    except asyncio.CancelledError:
        pass

async def start_round(pin: str):
    room = rooms.get(pin)
    if not room:
        return
    room["votes"] = {}
    room["phase"] = "voting"
    all_names = list(room["players"].values())
    q_text = room["questions"][room["round"]]
    allow_self = room["settings"]["allow_self_vote"]
    timer_sec = room["settings"]["timer_seconds"]
    for ws, player_name in list(room["players"].items()):
        options = all_names if allow_self else ([n for n in all_names if n != player_name] or all_names)
        try:
            await ws.send_text(json.dumps({
                "type": "question", "round": room["round"] + 1, "total": len(room["questions"]),
                "question": q_text, "players": options, "timer_seconds": timer_sec
            }))
        except Exception:
            pass
    if room.get("timer_task"):
        room["timer_task"].cancel()
    if timer_sec > 0:
        room["timer_task"] = asyncio.create_task(run_timer(pin, timer_sec))

@app.get("/")
async def get():
    with open("index.html", "r", encoding="utf-8") as f:
        return HTMLResponse(f.read())

@app.post("/api/host-auth")
async def host_auth(req: AuthRequest):
    user_key = req.name.strip().lower()
    if not user_key or len(req.password) < 6:
        raise HTTPException(status_code=400, detail="Enter a name and password (at least 6 characters).")
    saves = load_all_saves()
    record = saves.get(user_key)
    if record is None:
        salt_hex = secrets.token_hex(16)
        saves[user_key] = {"salt": salt_hex, "pw_hash": hash_password(req.password, salt_hex), "questions": []}
        write_all_saves(saves)
        questions = []
    else:
        if not hmac.compare_digest(record["pw_hash"], hash_password(req.password, record["salt"])):
            raise HTTPException(status_code=401, detail="Wrong password for this host name.")
        questions = record.get("questions", [])
    token = secrets.token_urlsafe(24)
    sessions[token] = user_key
    return {"token": token, "questions": questions}

@app.post("/api/questions")
async def save_user_questions(req: SaveRequest, x_host_token: str = Header(default="")):
    user_key = sessions.get(x_host_token)
    if not user_key:
        raise HTTPException(status_code=401, detail="Session expired. Please sign in again.")
    saves = load_all_saves()
    if user_key not in saves:
        raise HTTPException(status_code=404, detail="Host account not found.")
    cleaned = [q.strip() for q in req.questions if q.strip()]
    saves[user_key]["questions"] = cleaned
    write_all_saves(saves)
    return {"ok": True, "count": len(cleaned)}

@app.websocket("/ws")
async def websocket_endpoint(websocket: WebSocket):
    await websocket.accept()
    current_pin = None
    player_name = None
    try:
        while True:
            data = json.loads(await websocket.receive_text())
            action = data.get("action")
            if action == "create":
                current_pin = generate_pin()
                player_name = data["name"].strip() or "Host"
                questions = [q.strip() for q in data.get("questions", []) if q.strip()] or ["Who is most likely to survive a zombie apocalypse?"]
                settings = data.get("settings", {})
                rooms[current_pin] = {
                    "host": websocket, "players": {websocket: player_name}, "questions": questions,
                    "round": 0, "votes": {}, "phase": "lobby", "total_scores": {player_name: 0}, "timer_task": None,
                    "settings": {
                        "allow_self_vote": bool(settings.get("allow_self_vote", True)),
                        "timer_seconds": int(settings.get("timer_seconds", 0)),
                        "show_leaderboard": bool(settings.get("show_leaderboard", True)),
                    }
                }
                await websocket.send_text(json.dumps({"type": "lobby", "pin": current_pin, "players": list(rooms[current_pin]["players"].values())}))
            elif action == "join":
                pin = data.get("pin", "").strip()
                player_name = data.get("name", "").strip() or "Player"
                if pin not in rooms:
                    await websocket.send_text(json.dumps({"type": "error", "message": "Room PIN not found."}))
                    continue
                room = rooms[pin]
                if room["phase"] != "lobby":
                    await websocket.send_text(json.dumps({"type": "error", "message": "Game already in progress."}))
                    continue
                if player_name in room["players"].values():
                    await websocket.send_text(json.dumps({"type": "error", "message": "Name already taken."}))
                    continue
                current_pin = pin
                room["players"][websocket] = player_name
                room["total_scores"][player_name] = 0
                await broadcast(room, {"type": "lobby", "pin": current_pin, "players": list(room["players"].values())})
            elif action == "start" and current_pin in rooms:
                if websocket == rooms[current_pin]["host"]:
                    rooms[current_pin]["round"] = 0
                    await start_round(current_pin)
            elif action == "vote" and current_pin in rooms:
                room = rooms[current_pin]
                if room["phase"] != "voting":
                    continue
                target = data.get("target")
                if not room["settings"]["allow_self_vote"] and target == player_name and len(room["players"]) > 1:
                    continue
                room["votes"][player_name] = target
                if len(room["votes"]) >= len(room["players"]):
                    await show_results(current_pin)
                else:
                    await broadcast(room, {"type": "vote_progress", "voted_count": len(room["votes"]), "total_players": len(room["players"])})
            elif action == "next" and current_pin in rooms:
                room = rooms[current_pin]
                if websocket == room["host"]:
                    room["round"] += 1
                    if room["round"] < len(room["questions"]):
                        await start_round(current_pin)
                    else:
                        room["phase"] = "gameover"
                        ranked = sorted(room["total_scores"].items(), key=lambda x: x[1], reverse=True)
                        await broadcast(room, {"type": "game_over", "show_leaderboard": room["settings"]["show_leaderboard"], "leaderboard": [{"name": n, "score": s} for n, s in ranked]})
    except WebSocketDisconnect:
        if current_pin and current_pin in rooms:
            room = rooms[current_pin]
            room["players"].pop(websocket, None)
            if not room["players"]:
                if room.get("timer_task"):
                    room["timer_task"].cancel()
                rooms.pop(current_pin, None)
            elif room["phase"] == "lobby":
                await broadcast(room, {"type": "lobby", "pin": current_pin, "players": list(room["players"].values())})
