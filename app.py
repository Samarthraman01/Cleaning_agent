"""
Weekend Cleaning WhatsApp Agent
================================

Stack
-----
- Python 3.10+
- FastAPI + Uvicorn (webhooks + simple dashboard)
- APScheduler (cron-like jobs)
- Twilio WhatsApp API (outbound + inbound)
- SQLite via SQLAlchemy (state + auth tokens)
- pytz / zoneinfo for Europe/Berlin timezone handling
- python-dotenv for local config

What it does
------------
1) Rotates 4 rooms (Bathroom, Toilet, Corridor, Kitchen) among 4 people weekly in a fixed order.
   - Example sequence per person: Bathroom → Toilet → Corridor → Kitchen → repeat.
   - The rotation is anchored so that on an anchor weekend, Person A = Bathroom, B = Toilet, C = Corridor, D = Kitchen.
   - The assignment is computed from ISO week numbers.

2) Sends an assignment message each Friday 09:00 (Europe/Berlin) for the upcoming weekend, including the due Sunday date.

3) Reminds on Saturday 10:00 and Sunday 18:00 if a person hasn’t marked their task complete.
   - Reminder loop stops once the person marks the task done.
   - People can mark complete by replying "DONE" on WhatsApp or clicking a unique link.

4) Exposes endpoints:
   - POST /twilio/inbound              (Twilio webhook for inbound WhatsApp messages)
   - GET  /complete/{token}            (one-tap complete)
   - GET  /preview_schedule            (preview future rota)

How to run
----------
1) Create and activate a virtual environment, then install deps:
   pip install fastapi uvicorn twilio SQLAlchemy apscheduler python-dotenv python-dateutil pytz passlib itsdangerous

2) Copy the .env template below to a .env file and fill in your values.

3) Run the server:
   uvicorn app:app --host 0.0.0.0 --port 8000 --reload

4) Expose to the internet (for Twilio webhooks) via ngrok or a reverse proxy:
   ngrok http 8000
   - Set Twilio WhatsApp sandbox/number webhook to: https://<your-ngrok>/twilio/inbound

5) Configure Twilio WhatsApp:
   - In Twilio Console > Messaging > Try it out > WhatsApp Sandbox or your WhatsApp-enabled number.
   - Set the inbound webhook to the URL above.
   - Ensure FROM_WHATSAPP (your Twilio WhatsApp sender) is in the format "whatsapp:+14155238886" or your enabled number.
   - All recipient numbers must be of the form "whatsapp:+<countrycode><number>" and (for sandbox) must have joined your sandbox.

.env template
-------------
TWILIO_ACCOUNT_SID=ACxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx
TWILIO_AUTH_TOKEN=xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx
FROM_WHATSAPP=whatsapp:+14155238886
# Europe/Berlin is default; change only if needed
TIMEZONE=Europe/Berlin
# Base (anchor) weekend: a Friday date where the mapping A=Bathroom, B=Toilet, C=Corridor, D=Kitchen holds
ANCHOR_FRIDAY=2025-08-29
# Public base URL for links in messages (ngrok or your domain, no trailing slash)
PUBLIC_BASE_URL=https://example.ngrok.app

# People (exactly 4; order matters: A,B,C,D)
P1_NAME=Person A
P1_WHATSAPP=whatsapp:+491234567890
P2_NAME=Person B
P2_WHATSAPP=whatsapp:+491234567891
P3_NAME=Person C
P3_WHATSAPP=whatsapp:+491234567892
P4_NAME=Person D
P4_WHATSAPP=whatsapp:+491234567893

# Optional: set to true to send messages immediately on startup for the current cycle
SEND_ON_STARTUP=false

"""

import os
import hmac
import base64
import hashlib
from dataclasses import dataclass
from datetime import datetime, date, time, timedelta
from typing import List, Optional

from fastapi import FastAPI, Request, HTTPException
from fastapi.responses import HTMLResponse, PlainTextResponse
from fastapi.middleware.cors import CORSMiddleware
from pydantic import BaseModel

from apscheduler.schedulers.background import BackgroundScheduler
from apscheduler.triggers.cron import CronTrigger

from sqlalchemy import create_engine, Column, Integer, String, Date, Boolean, DateTime, UniqueConstraint
from sqlalchemy.orm import sessionmaker, declarative_base

from itsdangerous import URLSafeSerializer
from dateutil.tz import gettz
from dateutil.relativedelta import relativedelta
from twilio.rest import Client

# ---------------------------- Config & Constants ----------------------------
TZ_NAME = os.getenv("TIMEZONE", "Europe/Berlin")
TZ = gettz(TZ_NAME)

TWILIO_SID = os.getenv("TWILIO_ACCOUNT_SID", "")
TWILIO_TOKEN = os.getenv("TWILIO_AUTH_TOKEN", "")
FROM_WHATSAPP = os.getenv("FROM_WHATSAPP", "")
PUBLIC_BASE_URL = os.getenv("PUBLIC_BASE_URL", "http://localhost:8000")

ANCHOR_FRIDAY_STR = os.getenv("ANCHOR_FRIDAY", "2025-08-29")
ANCHOR_FRIDAY = datetime.strptime(ANCHOR_FRIDAY_STR, "%Y-%m-%d").date()

SEND_ON_STARTUP = os.getenv("SEND_ON_STARTUP", "false").lower() == "true"

ROOMS = ["Bathroom", "Toilet", "Corridor", "Kitchen"]

PEOPLE = [
    {"name": os.getenv("P1_NAME", "Person A"), "whatsapp": os.getenv("P1_WHATSAPP", "")},
    {"name": os.getenv("P2_NAME", "Person B"), "whatsapp": os.getenv("P2_WHATSAPP", "")},
    {"name": os.getenv("P3_NAME", "Person C"), "whatsapp": os.getenv("P3_WHATSAPP", "")},
    {"name": os.getenv("P4_NAME", "Person D"), "whatsapp": os.getenv("P4_WHATSAPP", "")},
]

if len(PEOPLE) != 4:
    raise RuntimeError("Exactly 4 people required.")

# Token signer for /complete links
SECRET = os.getenv("TOKEN_SECRET", TWILIO_TOKEN or "dev-secret")
SIGNER = URLSafeSerializer(SECRET, salt="complete")

# Twilio client
_twilio_client: Optional[Client] = None
if TWILIO_SID and TWILIO_TOKEN:
    _twilio_client = Client(TWILIO_SID, TWILIO_TOKEN)

# ---------------------------- DB Setup ----------------------------
Base = declarative_base()
engine = create_engine("sqlite:///agent.db", echo=False, future=True)
SessionLocal = sessionmaker(bind=engine)

class Assignment(Base):
    __tablename__ = "assignments"
    id = Column(Integer, primary_key=True)
    week_friday = Column(Date, nullable=False)   # Friday date identifying the weekend
    person_index = Column(Integer, nullable=False)  # 0..3
    person_name = Column(String, nullable=False)
    person_whatsapp = Column(String, nullable=False)
    room = Column(String, nullable=False)
    due_sunday = Column(Date, nullable=False)
    is_done = Column(Boolean, default=False)
    done_at = Column(DateTime, nullable=True)
    created_at = Column(DateTime, default=datetime.utcnow)
    __table_args__ = (
        UniqueConstraint("week_friday", "person_index", name="uq_week_person"),
    )

Base.metadata.create_all(engine)

# ---------------------------- Helpers ----------------------------

def next_weekend_from(anchor_friday: date, n_weeks: int = 0) -> tuple[date, date]:
    """Return (friday, sunday) for the weekend offset by n_weeks from anchor."""
    fri = anchor_friday + relativedelta(weeks=n_weeks)
    sun = fri + relativedelta(days=2)
    return fri, sun


def week_index_from_anchor(d: date) -> int:
    """How many weeks (>=0 or negative) d's Friday is offset from ANCHOR_FRIDAY."""
    delta = d - ANCHOR_FRIDAY
    # Ensure we use exact Friday alignment: round to whole weeks
    weeks = delta.days // 7
    return weeks


def compute_room_for(person_idx: int, week_friday: date) -> str:
    """Rotation rule: on anchor Friday, person 0→Bathroom, 1→Toilet, 2→Corridor, 3→Kitchen.
    Each week shifts forward by 1 for everyone.
    """
    k = week_index_from_anchor(week_friday)
    room_idx = (person_idx + k) % 4
    return ROOMS[room_idx]


def format_assignment_message(name: str, room: str, fri: date, sun: date, complete_url: str) -> str:
    return (
        f"Hi {name}! 🧽 Weekend cleaning rota\n\n"
        f"• Room: *{room}*\n"
        f"• Weekend: Friday {fri.strftime('%d %b %Y')} → Sunday {sun.strftime('%d %b %Y')}\n"
        f"• Deadline: *by Sunday 23:59* ({sun.strftime('%d %b')})\n\n"
        f"Reply *DONE* when finished, or tap to complete: {complete_url}\n\n"
        f"Thanks!"
    )


def format_reminder_message(name: str, room: str, sun: date, complete_url: str) -> str:
    return (
        f"Reminder ⏰\n{name}, your *{room}* cleaning is still pending for this weekend.\n"
        f"Please finish by Sunday 23:59 ({sun.strftime('%d %b')}).\n\n"
        f"Reply *DONE* when finished, or tap: {complete_url}"
    )


def send_whatsapp(to: str, body: str):
    if not _twilio_client:
        print(f"[DRY-RUN] Would send to {to}:\n{body}\n")
        return
    _twilio_client.messages.create(from_=FROM_WHATSAPP, to=to, body=body)


def ensure_assignments(week_friday: date, due_sunday: date):
    """Create assignment rows for the given weekend if not present."""
    db = SessionLocal()
    try:
        for i, p in enumerate(PEOPLE):
            room = compute_room_for(i, week_friday)
            exists = db.query(Assignment).filter_by(week_friday=week_friday, person_index=i).first()
            if exists:
                continue
            a = Assignment(
                week_friday=week_friday,
                person_index=i,
                person_name=p["name"],
                person_whatsapp=p["whatsapp"],
                room=room,
                due_sunday=due_sunday,
                is_done=False,
            )
            db.add(a)
        db.commit()
    finally:
        db.close()


def complete_token_for(week_friday: date, person_index: int) -> str:
    payload = {"fri": week_friday.isoformat(), "idx": person_index}
    return SIGNER.dumps(payload)


def parse_complete_token(token: str) -> tuple[date, int]:
    data = SIGNER.loads(token)
    return date.fromisoformat(data["fri"]), int(data["idx"])


def assignment_url(token: str) -> str:
    return f"{PUBLIC_BASE_URL}/complete/{token}"


# ---------------------------- Scheduler Jobs ----------------------------

def job_send_assignments():
    now = datetime.now(TZ)
    # Upcoming weekend is the Friday of this week if today <= Fri, else next week
    weekday = now.date().weekday()  # Mon=0..Sun=6
    # Find this week's Friday
    this_friday = now.date() + relativedelta(weekday=4)  # 4 = Friday
    if now.date() > this_friday:
        # Past Friday → use next Friday
        target_friday = this_friday + relativedelta(weeks=1)
    else:
        target_friday = this_friday
    target_sunday = target_friday + relativedelta(days=2)

    ensure_assignments(target_friday, target_sunday)

    db = SessionLocal()
    try:
        rows = db.query(Assignment).filter_by(week_friday=target_friday).all()
        for a in rows:
            token = complete_token_for(a.week_friday, a.person_index)
            url = assignment_url(token)
            msg = format_assignment_message(a.person_name, a.room, a.week_friday, a.due_sunday, url)
            send_whatsapp(a.person_whatsapp, msg)
    finally:
        db.close()


def job_send_reminders(hourly_label: str):
    now = datetime.now(TZ)
    # Determine current weekend (the most recent Friday <= today < next Friday)
    last_friday = now.date() + relativedelta(weekday=4, days=-7 if now.date().weekday() < 4 else 0)
    # If today is Mon-Thu, last_friday grabs previous week's Friday; for Fri-Sun it picks this Friday
    # For weekend reminders, we care about the Friday that corresponds to the same Sunday deadline
    if now.date().weekday() in (5, 6):
        target_friday = now.date() + relativedelta(weekday=4)  # Friday of this week
    else:
        # If not weekend, do nothing
        return

    db = SessionLocal()
    try:
        rows = db.query(Assignment).filter_by(week_friday=target_friday, is_done=False).all()
        for a in rows:
            token = complete_token_for(a.week_friday, a.person_index)
            url = assignment_url(token)
            msg = format_reminder_message(a.person_name, a.room, a.due_sunday, url)
            send_whatsapp(a.person_whatsapp, msg)
    finally:
        db.close()


scheduler = BackgroundScheduler(timezone=TZ_NAME)
# Friday 09:00 assignment messages
scheduler.add_job(job_send_assignments, CronTrigger(day_of_week="fri", hour=9, minute=0))
# Saturday 10:00 reminder
scheduler.add_job(lambda: job_send_reminders("sat_am"), CronTrigger(day_of_week="sat", hour=10, minute=0))
# Sunday 18:00 reminder
scheduler.add_job(lambda: job_send_reminders("sun_pm"), CronTrigger(day_of_week="sun", hour=18, minute=0))
scheduler.start()

# ---------------------------- FastAPI App ----------------------------
app = FastAPI(title="Weekend Cleaning WhatsApp Agent")
app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)


class PreviewItem(BaseModel):
    friday: date
    sunday: date
    assignments: list[dict]


@app.on_event("startup")
def on_startup():
    # (Optional) send right away for current cycle
    if SEND_ON_STARTUP:
        job_send_assignments()


@app.get("/")
def root():
    return {"ok": True, "tz": TZ_NAME}


@app.get("/preview_schedule", response_model=list[PreviewItem])
def preview_schedule(start_friday: Optional[date] = None, weeks: int = 6):
    if start_friday is None:
        # Next Friday from today
        today = datetime.now(TZ).date()
        start_friday = today + relativedelta(weekday=4)
    out = []
    for k in range(weeks):
        fri, sun = next_weekend_from(start_friday, k)
        out.append({
            "friday": fri,
            "sunday": sun,
            "assignments": [
                {
                    "name": PEOPLE[i]["name"],
                    "room": compute_room_for(i, fri)
                } for i in range(4)
            ]
        })
    return out


@app.get("/complete/{token}", response_class=HTMLResponse)
def complete_via_link(token: str):
    try:
        week_friday, person_idx = parse_complete_token(token)
    except Exception:
        raise HTTPException(status_code=400, detail="Invalid token")

    db = SessionLocal()
    try:
        row = db.query(Assignment).filter_by(week_friday=week_friday, person_index=person_idx).first()
        if not row:
            raise HTTPException(status_code=404, detail="Assignment not found")
        if not row.is_done:
            row.is_done = True
            row.done_at = datetime.utcnow()
            db.commit()
        return HTMLResponse(
            f"""
            <html>
            <body style='font-family: system-ui; padding: 24px;'>
                <h2>✅ Marked Complete</h2>
                <p>Thanks, {row.person_name}! Your <b>{row.room}</b> task for the weekend of {row.week_friday} is marked done.</p>
            </body>
            </html>
            """
        )
    finally:
        db.close()


# ---------------------------- Twilio Inbound Webhook ----------------------------
# Configure this URL in Twilio console for your WhatsApp number/sandbox
# Twilio will POST form-encoded data including From, Body, etc.

from fastapi import Form

@app.post("/twilio/inbound")
async def twilio_inbound(From: str = Form(...), Body: str = Form("")):
    msg = (Body or "").strip().lower()
    db = SessionLocal()
    try:
        # Identify the current/most recent open assignment for this sender
        row = db.query(Assignment).filter_by(person_whatsapp=From, is_done=False).order_by(Assignment.week_friday.desc()).first()
        if not row:
            # Nothing pending; acknowledge politely
            send_whatsapp(From, "Hi! I couldn't find any pending task for you. If this seems wrong, reply HELP.")
            return PlainTextResponse("OK")
        if msg in ("done", "completed", "complete", "finish", "finished", "ok"):    
            row.is_done = True
            row.done_at = datetime.utcnow()
            db.commit()
            send_whatsapp(From, f"Great! ✅ Marked your {row.room} task (weekend of {row.week_friday}) as complete. Thank you!")
        elif msg in ("help", "status"):
            token = complete_token_for(row.week_friday, row.person_index)
            url = assignment_url(token)
            send_whatsapp(From, f"You still have *{row.room}* due by Sunday 23:59. You can reply DONE or tap: {url}")
        else:
            send_whatsapp(From, "Sorry, I didn't catch that. Reply *DONE* when finished, or *HELP* for status.")
        return PlainTextResponse("OK")
    finally:
        db.close()


# ---------------------------- Manual Utilities ----------------------------
@app.post("/admin/send_assignments_now")
def admin_send_now():
    job_send_assignments()
    return {"sent": True}

@app.post("/admin/send_reminders_now")
def admin_remind_now():
    job_send_reminders("manual")
    return {"sent": True}


# ---------------------------- Notes ----------------------------
# - Rotation math: room_idx = (person_idx + week_offset) % 4
#   week_offset = number of weeks since ANCHOR_FRIDAY. On ANCHOR_FRIDAY:
#     idx 0→Bathroom, 1→Toilet, 2→Corridor, 3→Kitchen.
# - Change ANCHOR_FRIDAY in .env to rebase the cycle at any chosen anchor weekend.
# - All scheduling uses Europe/Berlin by default. Adjust TIMEZONE if needed.
# - For production, store SECRET separately and use HTTPS for PUBLIC_BASE_URL.
# - For Twilio sandbox, participants must join via the Twilio-provided join code before they can receive WhatsApp messages.
