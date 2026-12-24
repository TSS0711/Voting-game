import random, string
from fastapi import FastAPI, WebSocket, WebSocketDisconnect
from fastapi.responses import HTMLResponse

app = FastAPI()

DEFAULT_QUESTIONS = [
    "Who talks the most?",
    "Who is most likely to be late?",
    "Who would survive longest in a zombie apocalypse?",
    "Who spends the most money on food?",
    "Who is most likely to become famous?"
]

rooms = {}

def make_pin():
    return "".join(random.choices(string.digits, k=4))

async def broadcast(pin: str):
    room = rooms.get(pin)
    if not room:
        return
    players = list(room["players"].keys())
    questions = room["questions"]
    state = {
        "type": "STATE",
        "pin": pin,
        "phase": room["phase"],
        "players": players,
        "host": room["host"],
        "question": questions[room["q_index"]] if room["q_index"] < len(questions) else "Game Over!",
        "q_num": room["q_index"] + 1,
        "q_total": len(questions),
        "votes": room["votes"],
        "voted_count": len(room["voters"]),
    }
    for ws in list(room["players"].values()):
        await ws.send_json(state)

@app.get("/")
async def get_home():
    with open("index.html", "r", encoding="utf-8") as f:
        return HTMLResponse(f.read())

@app.websocket("/ws/{action}/{pin}/{name}")
async def game_ws(ws: WebSocket, action: str, pin: str, name: str):
    await ws.accept()
    name = name.strip()

    if action == "create":
        pin = make_pin()
        while pin in rooms:
            pin = make_pin()
        rooms[pin] = {
            "host": name,
            "players": {name: ws},
            "questions": list(DEFAULT_QUESTIONS),
            "phase": "LOBBY",
            "q_index": 0,
            "votes": {},
            "voters": set(),
        }
    else:
        if pin not in rooms or name in rooms[pin]["players"] or not name:
            await ws.send_json({"type": "ERROR", "msg": "Invalid PIN or name already taken!"})
            await ws.close()
            return
        rooms[pin]["players"][name] = ws

    await broadcast(pin)

    try:
        while True:
            data = await ws.receive_json()
            room = rooms.get(pin)
            if not room:
                break

            if data["action"] == "SET_QUESTIONS" and name == room["host"]:
                custom = [q.strip() for q in data.get("questions", []) if q.strip()]
                if custom:
                    room["questions"] = custom
                await broadcast(pin)

            elif data["action"] == "START" and name == room["host"]:
                room["phase"] = "VOTING"
                room["votes"] = {p: 0 for p in room["players"]}
                room["voters"] = set()
                await broadcast(pin)

            elif data["action"] == "VOTE" and room["phase"] == "VOTING":
                target = data["target"]
                if name not in room["voters"] and target in room["votes"]:
                    room["voters"].add(name)
                    room["votes"][target] += 1
                    if len(room["voters"]) >= len(room["players"]):
                        room["phase"] = "RESULTS"
                    await broadcast(pin)

            elif data["action"] == "NEXT" and name == room["host"]:
                room["q_index"] += 1
                if room["q_index"] >= len(room["questions"]):
                    room["phase"] = "END"
                else:
                    room["phase"] = "VOTING"
                    room["votes"] = {p: 0 for p in room["players"]}
                    room["voters"] = set()
                await broadcast(pin)

    except WebSocketDisconnect:
        room = rooms.get(pin)
        if room and name in room["players"]:
            del room["players"][name]
            if not room["players"]:
                del rooms[pin]
            else:
                if room["host"] == name:
                    room["host"] = next(iter(room["players"]))
                await broadcast(pin)