import os, re, hmac, hashlib, base64, logging, secrets
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime
from time import monotonic
from zoneinfo import ZoneInfo
from threading import Lock
import requests, psycopg
from flask import Flask, request, abort
from functools import lru_cache
from kiwipiepy import Kiwi
from rapidfuzz import fuzz

app = Flask(__name__)
logging.basicConfig(level=logging.INFO)
KST = ZoneInfo("Asia/Seoul")
SECRET = os.getenv("LINE_CHANNEL_SECRET", "")
TOKEN = os.getenv("LINE_CHANNEL_ACCESS_TOKEN", "")
DB = (os.getenv("DATABASE_URL") or os.getenv("WHITEBOT_DATABASE_URL") or "").strip()
app.logger.warning("Configuration check: DATABASE_URL_present=%s LINE_SECRET_present=%s LINE_TOKEN_present=%s", bool(DB), bool(os.getenv("LINE_CHANNEL_SECRET")), bool(os.getenv("LINE_CHANNEL_ACCESS_TOKEN")))
ADMINS = {s.strip() for s in os.getenv("ADMIN_USER_IDS", "").split(",") if s.strip()}
API = "https://api.line.me/v2/bot"
_ready = False
_lock = Lock()

def db():
    if not DB: raise RuntimeError("DATABASE_URL is required")
    return psycopg.connect(DB, connect_timeout=8)

def initialize():
    with db() as conn:
        conn.execute("CREATE TABLE IF NOT EXISTS message_events (event_id TEXT PRIMARY KEY, group_id TEXT NOT NULL, user_id TEXT NOT NULL, display_name TEXT NOT NULL, message_date TEXT NOT NULL)")
        conn.execute("CREATE INDEX IF NOT EXISTS idx_message_group_date ON message_events(group_id,message_date)")
        conn.execute("ALTER TABLE message_events ADD COLUMN IF NOT EXISTS message_hour SMALLINT")
        conn.execute("CREATE TABLE IF NOT EXISTS member_profiles (group_id TEXT NOT NULL,user_id TEXT NOT NULL,display_name TEXT NOT NULL,updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),PRIMARY KEY(group_id,user_id))")
        conn.execute("CREATE TABLE IF NOT EXISTS mention_members (group_id TEXT NOT NULL,category TEXT NOT NULL,user_id TEXT NOT NULL,PRIMARY KEY(group_id,category,user_id))")
        conn.execute("CREATE TABLE IF NOT EXISTS group_admins (group_id TEXT NOT NULL,user_id TEXT NOT NULL,PRIMARY KEY(group_id,user_id))")
        conn.execute("CREATE TABLE IF NOT EXISTS processed_events (event_id TEXT PRIMARY KEY,created_at TIMESTAMPTZ NOT NULL DEFAULT NOW())")
        conn.execute("CREATE TABLE IF NOT EXISTS region_members (group_id TEXT NOT NULL, region TEXT NOT NULL, member_name TEXT NOT NULL, PRIMARY KEY(group_id,region,member_name))")
        conn.execute("CREATE INDEX IF NOT EXISTS idx_region_members_group_region ON region_members(group_id,region)")
        conn.execute("""CREATE TABLE IF NOT EXISTS learning_rooms (
            group_id TEXT PRIMARY KEY, enabled BOOLEAN NOT NULL)""")
        conn.execute("""CREATE TABLE IF NOT EXISTS learning_messages (
            group_id TEXT NOT NULL, message_id TEXT NOT NULL, author_id TEXT NOT NULL,
            body TEXT NOT NULL, quoted_id TEXT, received_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
            PRIMARY KEY (group_id, message_id))""")
        conn.execute("CREATE INDEX IF NOT EXISTS idx_learning_received ON learning_messages(received_at)")
        conn.execute("""CREATE TABLE IF NOT EXISTS learned_pairs (
            group_id TEXT NOT NULL, question_id TEXT NOT NULL, answer_id TEXT NOT NULL,
            question TEXT NOT NULL, answer TEXT NOT NULL, author_id TEXT NOT NULL,
            learned_at TIMESTAMPTZ NOT NULL,
            PRIMARY KEY (group_id, answer_id))""")
        conn.execute("""CREATE TABLE IF NOT EXISTS question_context (
            group_id TEXT NOT NULL, user_id TEXT NOT NULL, subject TEXT NOT NULL,
            touched_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
            PRIMARY KEY (group_id,user_id))""")
        conn.execute("CREATE INDEX IF NOT EXISTS idx_question_context_age ON question_context(touched_at)")
        conn.execute("""CREATE TABLE IF NOT EXISTS learned_statements (
            group_id TEXT NOT NULL, message_id TEXT NOT NULL, subject TEXT NOT NULL,
            kind TEXT NOT NULL, body TEXT NOT NULL,
            learned_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
            PRIMARY KEY (group_id,message_id))""")
        conn.execute("""CREATE INDEX IF NOT EXISTS idx_learned_statements_lookup
            ON learned_statements(group_id,subject,kind,learned_at DESC)""")
        conn.execute("ALTER TABLE learned_pairs ADD COLUMN IF NOT EXISTS explicit_reply BOOLEAN NOT NULL DEFAULT TRUE")
        conn.execute("ALTER TABLE learning_rooms ADD COLUMN IF NOT EXISTS context_since TIMESTAMPTZ NOT NULL DEFAULT NOW()")
        conn.execute("CREATE INDEX IF NOT EXISTS idx_learning_context ON learning_messages(group_id,received_at DESC,message_id DESC)")
        conn.execute("CREATE INDEX IF NOT EXISTS idx_learned_pairs_question ON learned_pairs(group_id,question_id)")
        conn.execute("CREATE INDEX IF NOT EXISTS idx_learning_quoted ON learning_messages(group_id,quoted_id)")
        conn.execute("CREATE TABLE IF NOT EXISTS learning_migrations (name TEXT PRIMARY KEY)")
        migrated = conn.execute("""
            INSERT INTO learning_migrations (name) VALUES ('persist_reply_pairs')
            ON CONFLICT DO NOTHING RETURNING name
        """).fetchone()
        if migrated:
            save_learned_pairs(conn)


def save_learned_pairs(conn, group=None, message_id=None):
    scope = ""
    params = ()
    if group is not None:
        scope = "AND a.group_id=%s AND (a.message_id=%s OR a.quoted_id=%s)"
        params = (group, message_id, message_id)
    conn.execute(f"""
        INSERT INTO learned_pairs (group_id,question_id,answer_id,question,answer,author_id,learned_at)
        SELECT a.group_id,q.message_id,a.message_id,q.body,a.body,a.author_id,a.received_at
        FROM learning_messages AS a
        JOIN learning_messages AS q
          ON q.group_id=a.group_id AND q.message_id=a.quoted_id
        WHERE a.author_id<>q.author_id
          AND a.received_at > NOW() - INTERVAL '30 days'
          AND q.received_at > NOW() - INTERVAL '30 days'
          {scope}
        ON CONFLICT DO NOTHING
    """, params)


def headers():
    return {"Authorization": "Bearer " + TOKEN, "Content-Type": "application/json"}

def reply(token, text, mention=None):
    message = {"type": "text", "text": text[:5000]}
    if mention: message["mention"] = {"mentionees": mention}
    r = requests.post(API + "/message/reply", json={"replyToken": token, "messages": [message]}, headers=headers(), timeout=12)
    r.raise_for_status()

def profile(group, user):
    try:
        r = requests.get(f"{API}/group/{group}/member/{user}", headers=headers(), timeout=5)
        if r.ok: return r.json().get("displayName") or user[:12]
    except requests.RequestException: pass
    return user[:12]

def counts(group, day, end_day=None):
    end_day = end_day or day
    with db() as conn:
        rows = conn.execute("""WITH totals AS (
                SELECT user_id,COUNT(*) AS cnt FROM message_events
                WHERE group_id=%s AND message_date BETWEEN %s AND %s
                GROUP BY user_id HAVING COUNT(*) >= 2
            )
            SELECT t.user_id,COALESCE(
                NULLIF(NULLIF(NULLIF(p.display_name,LEFT(t.user_id,12)),t.user_id),''),
                h.display_name),t.cnt
            FROM totals t
            LEFT JOIN member_profiles p ON p.group_id=%s AND p.user_id=t.user_id
            LEFT JOIN LATERAL (
                SELECT e.display_name FROM message_events e
                WHERE e.group_id=%s AND e.user_id=t.user_id
                  AND e.display_name NOT IN (LEFT(t.user_id,12),t.user_id,'')
                ORDER BY e.message_date DESC,e.message_hour DESC NULLS LAST,e.event_id DESC LIMIT 1
            ) h ON NULLIF(NULLIF(NULLIF(p.display_name,LEFT(t.user_id,12)),t.user_id),'') IS NULL
            ORDER BY t.cnt DESC,t.user_id""", (group, day, end_day, group, group)).fetchall()
    label = f"{day[:4]}년 {int(day[5:7])}월 {int(day[8:])}일"
    if end_day != day:
        label += f" ~ {end_day[:4]}년 {int(end_day[5:7])}월 {int(end_day[8:])}일"
    heading = f"📊 {label} 마딧수 (2마디 이상) · 총 {len(rows)}명"
    if not rows: return [heading + "\n2마디 이상 기록된 멤버가 없습니다."]
    pages = []
    lines = [heading]
    for i, (uid, name, n) in enumerate(rows, 1):
        item = f"{i}. {name or '닉네임 확인 불가'}: {n}마디"
        if len(("\n".join(lines) + "\n" + item).encode("utf-16-le")) // 2 > 4500:
            pages.append("\n".join(lines))
            lines = [heading + " (계속)"]
        lines.append(item)
    pages.append("\n".join(lines))
    return pages

def reply_counts(token, group, pages):
    messages = [{"type":"text","text":page} for page in pages]
    r = requests.post(API + "/message/reply", json={"replyToken":token,"messages":messages[:5]}, headers=headers(), timeout=12)
    r.raise_for_status()
    for i in range(5, len(messages), 5):
        r = requests.post(API + "/message/push", json={"to":group,"messages":messages[i:i+5]}, headers=headers(), timeout=12)
        r.raise_for_status()

def utf16len(s):
    return len(s.encode("utf-16-le")) // 2

@lru_cache(maxsize=2048)
def mention_member_absent_for_window(group, user, window):
    response = requests.get(f"{API}/group/{group}/member/{user}", headers=headers(), timeout=2)
    if response.status_code == 404:
        return True
    response.raise_for_status()
    return False


def absent_mention_member(group, user, window):
    try:
        return mention_member_absent_for_window(group, user, window)
    except requests.RequestException:
        return False


def mention_text(group, category, ids):
    if not ids:
        return {"type": "text", "text": f"{category} 명단이 비어 있습니다."}
    window = int(monotonic() // 15)
    with ThreadPoolExecutor(max_workers=min(20, len(ids))) as pool:
        absent = list(pool.map(lambda user: absent_mention_member(group, user, window), ids[:20]))
    candidates = [user for user, missing in zip(ids[:20], absent) if not missing]
    if not candidates:
        return {"type": "text", "text": f"{category} 명단에서 현재 방에 호출할 수 있는 멤버가 없어요."}
    # Outgoing mentions require textV2 substitution, not webhook-style mention offsets.
    text = f"📢 {category} 호출!\n"
    substitution = {}
    for i, uid in enumerate(candidates):
        key = f"member{i}"
        text += "{" + key + "} "
        substitution[key] = {"type": "mention", "mentionee": {"type": "user", "userId": uid}}
    if len(ids) > 20:
        text += f"\n(첫 20명 확인, 나머지 {len(ids)-20}명 제외)"
    return {"type": "textV2", "text": text, "substitution": substitution}

def reply_message(token, group, message):
    destination = {"replyToken": token}
    while True:
        outgoing = message
        if message["type"] == "textV2" and not message["substitution"]:
            outgoing = {"type": "text", "text": "현재 방에서 호출할 수 있는 멤버가 없어요."}

        endpoint = "/message/push" if "to" in destination else "/message/reply"
        r = requests.post(API + endpoint,
            json={**destination, "messages": [outgoing]},
            headers=headers(), timeout=12)
        if r.ok:
            app.logger.info("Group mention accepted by LINE via %s", endpoint)
            return

        if r.status_code == 400:
            try:
                body = r.json()
            except ValueError:
                body = {}
            if endpoint == "/message/reply" and body.get("message") == "Invalid reply token":
                destination = {"to": group}
                continue
        else:
            body = {}

        if outgoing["type"] == "textV2":
            details = body.get("details", [])
            missing = set()
            for detail in details:
                if detail.get("message") != "The mentioned user is not found in the group.":
                    continue
                match = re.search(r'substitution\["([a-zA-Z0-9_]+)"\]\.mentionee$', detail.get("property", ""))
                if match and match[1] in message["substitution"]:
                    missing.add(match[1])
            if missing:
                for key in missing:
                    del message["substitution"][key]
                    message["text"] = message["text"].replace("{" + key + "} ", "")
                destination = {"to": group}
                continue

        app.logger.warning("LINE reply status %s: %s", r.status_code, r.text[:500])
        r.raise_for_status()




WEATHER_CITIES = {
    "서울": (37.5665, 126.9780), "부산": (35.1796, 129.0756),
    "대구": (35.8714, 128.6014), "인천": (37.4563, 126.7052),
    "광주": (35.1595, 126.8526), "대전": (36.3504, 127.3845),
    "울산": (35.5384, 129.3114), "세종": (36.4800, 127.2890),
    "제주": (33.4996, 126.5312), "서귀포": (33.2541, 126.5601),
    "수원": (37.2636, 127.0286), "성남": (37.4200, 127.1265),
    "고양": (37.6584, 126.8320), "용인": (37.2411, 127.1776),
    "부천": (37.5034, 126.7660), "안양": (37.3943, 126.9568),
    "안산": (37.3219, 126.8309), "화성": (37.1995, 126.8312),
    "평택": (36.9921, 127.1129), "파주": (37.7600, 126.7800),
    "김포": (37.6152, 126.7156), "의정부": (37.7381, 127.0337),
    "남양주": (37.6360, 127.2165), "하남": (37.5393, 127.2149),
    "광명": (37.4786, 126.8644), "시흥": (37.3800, 126.8030),
    "군포": (37.3617, 126.9352), "이천": (37.2720, 127.4350),
    "여주": (37.2982, 127.6372), "양평": (37.4918, 127.4876),
    "춘천": (37.8813, 127.7298), "원주": (37.3422, 127.9202),
    "강릉": (37.7519, 128.8761), "속초": (38.2070, 128.5918),
    "동해": (37.5247, 129.1143), "삼척": (37.4499, 129.1652),
    "태백": (37.1641, 128.9856), "청주": (36.6424, 127.4890),
    "충주": (36.9910, 127.9259), "제천": (37.1326, 128.1910),
    "천안": (36.8151, 127.1139), "아산": (36.7898, 127.0018),
    "공주": (36.4465, 127.1190), "보령": (36.3333, 126.6129),
    "서산": (36.7845, 126.4503), "당진": (36.8936, 126.6283),
    "논산": (36.1872, 127.0987), "전주": (35.8242, 127.1480),
    "군산": (35.9677, 126.7366), "익산": (35.9483, 126.9576),
    "정읍": (35.5699, 126.8560), "남원": (35.4164, 127.3904),
    "목포": (34.8118, 126.3922), "여수": (34.7604, 127.6622),
    "순천": (34.9506, 127.4872), "광양": (34.9407, 127.6959),
    "나주": (35.0158, 126.7108), "포항": (36.0190, 129.3435),
    "경주": (35.8562, 129.2247), "구미": (36.1195, 128.3446),
    "김천": (36.1398, 128.1136), "안동": (36.5684, 128.7294),
    "영주": (36.8057, 128.6240), "경산": (35.8251, 128.7415),
    "창원": (35.2281, 128.6811), "김해": (35.2285, 128.8894),
    "진주": (35.1800, 128.1076), "양산": (35.3350, 129.0373),
    "거제": (34.8806, 128.6211), "통영": (34.8544, 128.4332),
    "사천": (35.0038, 128.0642), "밀양": (35.5038, 128.7466),
}
WEATHER_ALIASES = {"제주도": "제주", "서울특별시": "서울", "부산광역시": "부산",
    "대구광역시": "대구", "인천광역시": "인천", "광주광역시": "광주",
    "대전광역시": "대전", "울산광역시": "울산", "세종시": "세종",
    "제주시": "제주", "서귀포시": "서귀포"}

def weather_forecast(question, now):
    """Live daily forecast for explicitly named locations in South Korea."""
    compact = re.sub(r"\s+", "", question)
    if not any(word in compact for word in ("날씨", "기온", "강수확률", "비올", "비와")):
        return None
    if "모레" in compact:
        offset, day_label = 2, "모레"
    elif "내일" in compact:
        offset, day_label = 1, "내일"
    elif any(word in compact for word in ("오늘", "지금", "현재")):
        offset, day_label = 0, "오늘"
    else:
        return None

    # Prefer the longest recognized city name to avoid partial matches.
    place = next((name for name in sorted(
        set(WEATHER_CITIES) | set(WEATHER_ALIASES), key=len, reverse=True)
        if name in compact), None)
    if place:
        place = WEATHER_ALIASES.get(place, place)
        lat, lon = WEATHER_CITIES[place]
    else:
        # Extract the locality immediately preceding the weather keyword.
        match = re.search(r"([가-힣]{2,12})(?:의|에|에서)?(?:날씨|기온|강수확률|비올|비와)", compact)
        if not match:
            return "지역명을 함께 알려줘. 예: !내일 부산 날씨"
        place = re.sub(r"^(오늘|내일|모레|지금|현재)", "", match.group(1))
        place = re.sub(r"(특별시|광역시|특별자치시|특별자치도|자치시|자치도|시|군|구)$", "", place)
        if len(place) < 2:
            return "지역명을 확인하지 못했어. 예: !내일 강릉 날씨"
        try:
            geo = requests.get("https://geocoding-api.open-meteo.com/v1/search",
                params={"name": place, "count": 10, "language": "ko", "countryCode": "KR"},
                timeout=7)
            geo.raise_for_status()
            results = [x for x in geo.json().get("results", [])
                       if x.get("country_code") == "KR"]
            exact = [x for x in results if x.get("name", "").replace(" ", "") == place]
            selected = (exact or results)
            if not selected:
                return f"'{place}' 지역을 찾지 못했어. 시·군·구 이름으로 다시 물어봐 줘."
            item = selected[0]
            lat, lon = item["latitude"], item["longitude"]
            place = item.get("name") or place
        except (requests.RequestException, ValueError, KeyError, TypeError):
            return "지역 검색 서비스에 연결하지 못했어. 잠시 후 다시 시도해 줘."

    try:
        response = requests.get("https://api.open-meteo.com/v1/forecast", params={
            "latitude": lat, "longitude": lon,
            "daily": "weather_code,temperature_2m_max,temperature_2m_min,precipitation_probability_max",
            "timezone": "Asia/Seoul", "forecast_days": 4
        }, timeout=8)
        response.raise_for_status()
        daily = response.json()["daily"]
        expected = (now.date() + __import__("datetime").timedelta(days=offset)).isoformat()
        index = daily["time"].index(expected)
        code = daily["weather_code"][index]
        if code == 0:
            condition = "맑음"
        elif code in (1, 2):
            condition = "대체로 맑음 또는 구름 조금"
        elif code == 3:
            condition = "흐림"
        elif code in (45, 48):
            condition = "안개"
        elif code in (51, 53, 55, 56, 57):
            condition = "이슬비"
        elif code in (61, 63, 65, 66, 67, 80, 81, 82):
            condition = "비"
        elif code in (71, 73, 75, 77, 85, 86):
            condition = "눈"
        elif code in (95, 96, 99):
            condition = "천둥번개"
        else:
            condition = "변동 가능"
        low = daily["temperature_2m_min"][index]
        high = daily["temperature_2m_max"][index]
        rain = daily["precipitation_probability_max"][index]
        return (f"🌤️ {day_label} {place} 날씨 ({expected})\n"
                f"날씨: {condition}\n"
                f"최저 {low:g}°C / 최고 {high:g}°C\n"
                f"강수확률: {rain}%\n"
                "출처: Open-Meteo 기상예보 (예보는 바뀔 수 있어요)")
    except (requests.RequestException, ValueError, KeyError, IndexError, TypeError) as exc:
        app.logger.warning("Weather forecast lookup failed: %s", type(exc).__name__)
        return f"{place} 날씨 예보를 지금 조회하지 못했어. 잠시 후 다시 시도해 줘."


def local_answer(question):
    now = datetime.now(KST)
    normalized = re.sub(r"\s+", "", question).rstrip("?!？!。.")
    forecast = weather_forecast(question, now)
    if forecast is not None:
        return forecast
    weekdays = "월화수목금토일"
    today_text = f"{now.year}년 {now.month}월 {now.day}일 {weekdays[now.weekday()]}요일"
    # Answer current-date questions from the server clock, not the model's training data.
    date_words = ("날짜", "몇월", "몇일", "며칠", "무슨요일", "몇요일")
    date_context = ("오늘", "지금", "현재", "금일", "오늘날짜")
    if (any(word in normalized for word in date_context)
            and any(word in normalized for word in date_words)
            and not any(word in normalized for word in ("어제", "내일", "모레", "지난", "다음", "미래", "과거", "기념일", "생일"))):
        return f"오늘은 {today_text}이에요. 🇰🇷"
    if (any(word in normalized for word in ("지금", "현재", "한국시간"))
            and any(word in normalized for word in ("몇시", "시간", "몇분"))):
        return f"현재 한국 시간은 {now.hour:02d}시 {now.minute:02d}분이에요. 🇰🇷"
    return None


CHAT_CALL = re.compile(r"(?:화이트봇(?:아|야)?)(?:[\s,，:]+(.*)|[?!！])?", re.DOTALL)
PRIVATE_TEXT = re.compile(
    r"\d[\d\s().+-]{5,}\d|@|https?://|www\.|[a-z0-9-]+\.(?:com|net|org|kr|io)\b"
    r"|전화번호|계좌|비밀번호|주민번호|주소",
    re.IGNORECASE,
)


def learnable(text):
    return (
        2 <= len(text) <= 160
        and not text.startswith(("/", "*", "!"))
        and CHAT_CALL.fullmatch(text) is None
        and PRIVATE_TEXT.search(text) is None
        and bool(re.search(r"[가-힣A-Za-z]", text))
    )


def learn_from_message(conn, group, user, message, text):
    if not message.get("id") or not learnable(text) or (message.get("mention") or {}).get("mentionees"):
        return
    room = conn.execute(
        "SELECT enabled,context_since FROM learning_rooms WHERE group_id=%s FOR UPDATE", (group,)
    ).fetchone()
    if not room or not room[0]:
        return
    conn.execute("""
        INSERT INTO learning_messages (group_id,message_id,author_id,body,quoted_id,received_at)
        VALUES (%s,%s,%s,%s,%s,clock_timestamp()) ON CONFLICT DO NOTHING
    """, (group, message["id"], user, text, message.get("quotedMessageId")))
    statement = parse_statement(text)
    if statement:
        conn.execute("""
            INSERT INTO learned_statements (group_id,message_id,subject,kind,body)
            VALUES (%s,%s,%s,%s,%s) ON CONFLICT DO NOTHING
        """, (group, message["id"], *statement, text))
    save_learned_pairs(conn, group, message["id"])
    if not message.get("quotedMessageId"):
        save_adjacent_pair(conn, group, message["id"], room[1])


def save_adjacent_pair(conn, group, message_id, context_since):
    rows = conn.execute("""
        SELECT q.message_id,q.body,a.body,q.author_id,a.author_id,
               EXTRACT(EPOCH FROM a.received_at-q.received_at)
        FROM learning_messages AS a
        JOIN LATERAL (
            SELECT message_id,body,author_id,received_at FROM learning_messages
            WHERE group_id=a.group_id AND received_at >= %s
              AND received_at >= a.received_at - INTERVAL '45 seconds'
              AND (received_at,message_id) < (a.received_at,a.message_id)
            ORDER BY received_at DESC,message_id DESC LIMIT 4
        ) AS q ON TRUE
        WHERE a.group_id=%s AND a.message_id=%s AND a.quoted_id IS NULL
        ORDER BY q.received_at DESC,q.message_id DESC
    """, (context_since, group, message_id)).fetchall()
    candidate = select_learning_question(rows)
    if candidate is None:
        return
    question_id, question = candidate
    conn.execute("""
        INSERT INTO learned_pairs
            (group_id,question_id,answer_id,question,answer,author_id,learned_at,explicit_reply)
        SELECT group_id,%s,message_id,%s,body,author_id,received_at,FALSE
        FROM learning_messages WHERE group_id=%s AND message_id=%s
        ON CONFLICT DO NOTHING
    """, (question_id, question, group, message_id))


PERSON_WITH_PARTICLE = r"([가-힣A-Za-z0-9_]{1,30}?)(?:은|는|이|가)\s+"
PERSON_WITH_SPACE = r"([가-힣A-Za-z0-9_]{1,30})\s+"
PERSON_STATEMENT = re.compile(PERSON_WITH_PARTICLE + r"(.+)")
PERSON_QUESTION = re.compile(PERSON_WITH_PARTICLE + r"(.+)")
PERSON_OVERVIEW = re.compile(
    r"([가-힣A-Za-z0-9_]{1,30}?)(?:에\s*대해(?:서)?|에\s*관해|(?:은|는|이|가)?\s+)"
    r"\s*(?:어떤 사람이야|무슨 사람이야|누구야|누구예요|(?:뭐\s*알아|.*알려\s*줘|.*말해\s*줘))"
)
NON_PERSON_SUBJECTS = {
    "나", "저", "너", "그", "걔", "쟤", "이거", "그거", "저거",
    "오늘", "내일", "어제", "여기", "거기", "이제", "뭐", "무엇",
}
PERSON_TOPICS = tuple(
    (kind, re.compile(statement), re.compile(question))
    for kind, statement, question in (
        ("dislikes", r"싫어|안\s*좋아|좋아하(?:지\s*않|진\s*않)", r"싫어|안\s*좋아"),
        ("likes", r"좋아|즐겨|최애|팬이", r"좋아|즐겨|최애|팬"),
        ("nick", r"별명|닉네임|애칭|라고\s*불", r"별명|닉네임|애칭|뭐라고\s*불"),
        ("hobby", r"취미|특기", r"취미|특기|뭐\s*하고\s*놀"),
        ("home", r"살아|살고\s*있|살아요|에\s*산다|거주|출신|고향|이사", r"어디\s*(?:에\s*)?(?:살|거주)|어디\s*(?:출신|사람)|고향|사는\s*곳|거주지"),
        ("work", r"직업|직장|회사|근무|출근|일해|일을\s*해|일하고|로\s*일|개발자|선생님|학생|프리랜서|간호사|디자이너|요리사", r"직업|직장|회사|근무|뭐\s*하는\s*사람|무슨\s*일|뭐\s*일|어디\s*서\s*일|어디\s*다녀"),
        ("pets", r"반려|강아지|고양이|고양일|키우|키워", r"반려|강아지|고양이|뭐\s*키우|키우는"),
        ("age", r"\d{1,3}\s*살|나이는", r"몇\s*살|나이"),
        ("skill", r"(?:잘|못)\s*(?:해|하|먹|타|쳐|치|그려|그리|불러|부르)|할\s*줄", r"잘|못|할\s*줄"),
        ("role", r"방장|부방장|관리자|운영진|팀장", r"방장|부방장|관리자|운영진|팀장|역할"),
    )
)
DECLARATIVE_END = re.compile(
    r"(?:이다|입니다|이에요|예요|이야|야|[가-힣]다|[가-힣]요|[가-힣]어|[가-힣]아|"
    r"해|돼|가|와|워|여|줘|려|켜|있어|없어|먹어|먹음|있음|없음|함|인\s*듯)$"
)
QUESTION_WORD = re.compile(r"(?:^|\s)(?:누가|누구|어디(?:서|에)?|언제|무슨|무엇|뭘|뭐|왜|어떻게|몇)(?:\s|$)")
PERSON_TERMS = re.compile(r"[가-힣a-z0-9]{2,}", re.IGNORECASE)
GENERIC_TERMS = {"알려줘", "말해줘", "기억해", "아는", "있어", "있나", "하는", "어때", "정보"}


def parse_statement(text):
    if "?" in text or "？" in text or not learnable(text):
        return None
    match = PERSON_STATEMENT.fullmatch(text.rstrip(".!。！"))
    if not match:
        return None
    subject, predicate = match.groups()
    if subject in NON_PERSON_SUBJECTS or QUESTION_WORD.search(predicate):
        return None
    if not DECLARATIVE_END.search(predicate):
        return None
    for kind, pattern, _ in PERSON_TOPICS:
        if pattern.search(predicate):
            return subject.casefold(), kind
    return subject.casefold(), "description"


FOLLOW_UP_PREFIX = re.compile(r"^(?:(?:그럼|그러면)(?:[,，]\s*|\s+))?(?:그\s*사람(?:은|는|이|가)?\s+)?")
FOLLOW_UP_QUESTION = re.compile(
    r"^(?:어디|무슨\s*일|뭐\s*(?:하는|일|좋아|싫어|키우)|별명|닉네임|애칭|취미|특기|"
    r"직업|직장|회사|고향|나이|몇\s*살|어떤\s*사람|누구|사는\s*곳|거주지|역할)"
)


def statement_rows(conn, group, subject):
    return conn.execute("""
        SELECT kind,body FROM learned_statements
        WHERE group_id=%s AND subject=%s
        GROUP BY kind,body
        ORDER BY MAX(learned_at) DESC,kind,body
    """, (group, subject.casefold())).fetchall()


def lookup_statement(conn, group, user, question):
    detail = FOLLOW_UP_PREFIX.sub("", question.rstrip("?!？！，。."))
    overview = PERSON_OVERVIEW.fullmatch(detail)
    rows = []
    explicit = None
    if overview:
        subject = overview[1]
        rows = statement_rows(conn, group, subject)
        if rows:
            detail = ""
    else:
        explicit = PERSON_QUESTION.fullmatch(detail)
        if not explicit:
            explicit = re.fullmatch(PERSON_WITH_SPACE + r"(.+)", detail)
        if explicit:
            subject = explicit[1]
            rows = statement_rows(conn, group, subject)
            if rows:
                detail = explicit[2]
    if not rows:
        if not FOLLOW_UP_QUESTION.match(detail):
            if overview or (explicit and any(pattern.search(explicit[2]) for _, _, pattern in PERSON_TOPICS)):
                conn.execute("DELETE FROM question_context WHERE group_id=%s AND user_id=%s", (group, user))
            return None
        context = conn.execute("""
            SELECT subject FROM question_context
            WHERE group_id=%s AND user_id=%s
              AND touched_at > NOW() - INTERVAL '5 minutes'
        """, (group, user)).fetchone()
        if not context:
            return None
        subject = context[0]
        rows = statement_rows(conn, group, subject)
        if not rows:
            return None
        overview = re.fullmatch(r"어떤 사람이야|누구야|누구예요", detail)

    conn.execute("""
        INSERT INTO question_context (group_id,user_id,subject) VALUES (%s,%s,%s)
        ON CONFLICT (group_id,user_id) DO UPDATE
        SET subject=EXCLUDED.subject,touched_at=clock_timestamp()
    """, (group, user, subject.casefold()))
    kind = next((kind for kind, _, pattern in PERSON_TOPICS if pattern.search(detail)), None)
    candidates = {}
    if overview:
        for category, body in rows:
            candidates.setdefault(category, []).append(body)
        chosen = [secrets.choice(answers) for answers in list(candidates.values())[:5]]
    elif kind:
        answers = [body for category, body in rows if category == kind]
        chosen = [secrets.choice(answers)] if answers else []
    else:
        terms = {term for term in PERSON_TERMS.findall(detail) if term not in GENERIC_TERMS}
        answers = set()
        for _, body in rows:
            statement = PERSON_STATEMENT.fullmatch(body.rstrip(".!。！"))
            if statement and any(term in statement[2] for term in terms):
                answers.add(body)
        chosen = [secrets.choice(sorted(answers))] if answers else []
    if len(chosen) == 1:
        return conversational_statement(chosen[0])
    if chosen:
        return "내가 들은 건 이 정도야.\n" + "\n".join(conversational_statement(body) for body in chosen)
    return None


REPORTED_ENDINGS = (
    ("안 좋아해", "안 좋아한다고"),
    ("좋아해", "좋아한다고"),
    ("싫어해", "싫어한다고"),
    ("살아", "산다고"),
    ("일해", "일한다고"),
    ("키워", "키운다고"),
    ("못 먹어", "못 먹는다고"),
    ("이야", "이라고"),
    ("이에요", "이라고"),
    ("예요", "라고"),
    ("입니다", "이라고"),
)


def conversational_statement(body):
    statement = PERSON_STATEMENT.fullmatch(body.rstrip(".!。！"))
    if not statement:
        return f"방에서 ‘{body}’라는 말이 나왔어."
    detail = statement[2]
    for ending, reported in REPORTED_ENDINGS:
        if detail.endswith(ending):
            return f"{detail[:-len(ending)]}{reported} 들었어."
    return f"‘{body}’라고 하더라."


SMALL_TALK = (
    (re.compile(r"안녕(?:하세요)?|안뇽|하이|반가워|hello|hi"), ("안녕 ㅋㅋ 잘 지냈어?", "오, 반가워! 오늘 어땠어?")),
    (re.compile(r"심심해(?:죽겠어)?|놀아줘"), ("그럼 우리 수다나 떨자 ㅋㅋ 요즘 뭐가 재밌어?", "나 여기 있어 ㅋㅋ 무슨 얘기 할까?")),
    (re.compile(r"뭐해|뭐하고있어|뭐하냐"), ("나? 방에서 수다 듣고 있지 ㅋㅋ 넌 뭐 해?", "네 말 기다리고 있었지 ㅋㅋ")),
    (re.compile(r"고마워(?:요)?|감사해(?:요)?|감사합니다"), ("뭘 이런 걸로 ㅋㅋ", "언제든지 😄")),
    (re.compile(r"잘자(?:요)?|굿나잇"), ("잘 자! 내일 또 얘기하자.", "굿나잇 🌙")),
)


def small_talk_reply(text):
    normalized = normalize_chat(text)
    for pattern, replies in SMALL_TALK:
        if pattern.fullmatch(normalized):
            return secrets.choice(replies)
    return secrets.choice((
        "음, 그 얘긴 아직 잘 모르겠어. 조금만 더 말해줄래?",
        "그건 아직 모르겠네 ㅋㅋ 다른 얘기 해볼까?",
    ))


def normalize_chat(text):
    return "".join(re.findall(r"[가-힣a-z0-9]+", text.casefold()))


CHAT_INTENTS = (
    ("dinner", re.compile(r"저메추|(?:저녁|석식|저녁밥).*(?:메뉴|추천|먹)")),
    ("lunch", re.compile(r"점메추|(?:점심|중식|점심밥).*(?:메뉴|추천|먹)")),
    ("breakfast", re.compile(r"아메추|(?:아침|조식|아침밥).*(?:메뉴|추천|먹)")),
    ("meal", re.compile(r"메뉴추천|(?:뭐|무엇)(?:를)?먹(?:을|지|자|으면)")),
    ("greeting", re.compile(r"(?:안녕(?:하세요|하십니까)?|안뇽|하이|반가워(?:요)?|hello|hi)")),
)
CHAT_FILLER = {"오늘", "지금", "혹시", "그냥", "진짜", "뭐", "어떤", "추천", "알려줘", "추천해줘"}
QUESTION_END = re.compile(
    r"[?？]\s*$|(?:뭐\s*(?:해|먹지|먹을까)|어디\s*(?:가|야|살아)|"
    r"누구야|어떻게\s*해|(?:할까|갈까|일까|맞아)|(?:추천|알려|말해)\s*줘)[.!…~ㅋㅎ]*$"
)
ANSWER_CUE = re.compile(r"^(?:응|ㅇㅇ|아니|아냐|네|맞아|그래)(?:$|[\s.!?,ㅋㅎ])")
FOOD_ANSWER = re.compile(r"먹|메뉴|추천|제육|치킨|피자|국밥|라면|김밥|돈까스|돈가스|떡볶이|고기|찌개|햄버거|초밥|파스타")


def chat_intent(normalized):
    for intent, pattern in CHAT_INTENTS:
        if pattern.fullmatch(normalized) if intent == "greeting" else pattern.search(normalized):
            return intent
    return None


_kiwi_lock = Lock()
_kiwi = None


@lru_cache(maxsize=4096)
def chat_terms(text):
    global _kiwi
    with _kiwi_lock:
        if _kiwi is None:
            _kiwi = Kiwi(num_workers=1, load_multi_dict=False)
        tokens = _kiwi.tokenize(text.casefold())
    return frozenset(
        token.form for token in tokens
        if token.tag.startswith(("NN", "VV", "VA", "XR", "SL", "SN", "MAG"))
        and token.form not in CHAT_FILLER
    )


QUESTION_WORDS = re.compile(r"어디|언제|몇\s*(?:시|개|명|살)|누구|무엇|어떻게|왜|(?:^|\s)뭐")
TIME_QUESTION = re.compile(r"몇\s*시|언제")
TIME_ANSWER = re.compile(r"\d+\s*(?:시|분|월|일)|(?:오늘|내일|모레|아침|점심|저녁|주말)(?:에|쯤|이야|$)")
PLACE_QUESTION = re.compile(r"어디|사는\s*곳")
PLACE_ANSWER = re.compile(r"(?:서울|부산|인천|대구|대전|광주|울산|세종|제주)|(?:에|에서)\s*(?:살|가|봐|만나|일해)")
REACTION_ONLY = re.compile(r"[\sㅋㅎㅠㅜ.!?~…]+")
CONTEXT_FILLER = {"있", "없", "하", "되", "가", "오", "나", "너", "말", "그냥", "지금"}


def learning_match(question, answer, elapsed):
    if QUESTION_END.search(answer) or REACTION_ONLY.fullmatch(answer):
        return 0
    intent = chat_intent(normalize_chat(question))
    if intent == "greeting":
        return 3 if chat_intent(normalize_chat(answer)) == "greeting" else 0
    if intent in ("meal", "dinner", "lunch", "breakfast"):
        return 3 if FOOD_ANSWER.search(answer) else 0
    if not QUESTION_END.search(question) and not QUESTION_WORDS.search(question):
        return 0
    if PLACE_QUESTION.search(question) and PLACE_ANSWER.search(answer):
        return 3
    if TIME_QUESTION.search(question) and TIME_ANSWER.search(answer):
        return 3
    shared = (chat_terms(question) & chat_terms(answer)) - CONTEXT_FILLER
    if shared:
        return 3 if len(shared) >= 2 else 2
    if elapsed <= 12 and not QUESTION_WORDS.search(question) and ANSWER_CUE.search(answer):
        return 1
    return 0


def select_learning_question(rows):
    best = None
    best_score = 0
    ambiguous = False
    for index, (message_id, question, answer, question_author, answer_author, elapsed) in enumerate(rows):
        if question_author == answer_author:
            continue
        score = learning_match(question, answer, elapsed)
        if score == 0 or (score < 3 and index > 0):
            continue
        if score > best_score:
            best, best_score, ambiguous = (message_id, question), score, False
        elif score == best_score and normalize_chat(question) != normalize_chat(best[1]):
            ambiguous = True
    return None if ambiguous else best


def match_chat(question, intent, terms, known):
    candidate = normalize_chat(known)
    if candidate == question:
        return 1.0
    known_intent = chat_intent(candidate)
    if intent or known_intent:
        return 0.94 if intent == known_intent else 0.0
    if min(len(question), len(candidate)) < 5:
        return 0.0
    character_score = fuzz.ratio(question, candidate) / 100
    known_terms = chat_terms(known)
    if not terms or not known_terms:
        return character_score
    token_score = fuzz.token_sort_ratio(" ".join(sorted(terms)), " ".join(sorted(known_terms))) / 100
    return max(character_score, 0.85 * token_score)


def choose_reply(text, rows):
    question = normalize_chat(text)
    if not question:
        return None
    intent, terms = chat_intent(question), chat_terms(text)
    matches = {}
    for known, answer, explicit in rows:
        score = match_chat(question, intent, terms, known)
        if score >= 0.68:
            weighted = score + (0.07 if explicit else 0.0)
            matches[answer] = max(matches.get(answer, 0.0), weighted)
    if not matches:
        return None
    cutoff = max(matches.values()) - 0.10
    return secrets.choice([answer for answer, score in matches.items() if score >= cutoff])


def learned_reply(group, user, text):
    with db() as conn:
        room = conn.execute("SELECT enabled FROM learning_rooms WHERE group_id=%s", (group,)).fetchone()
        if not room or not room[0]:
            return "이 방의 대화 학습이 꺼져 있어. 관리자가 /학습켜기로 시작할 수 있어."
        statement = lookup_statement(conn, group, user, text)
        if statement:
            return statement
        with conn.cursor(name="room_learned_answers") as cursor:
            cursor.execute("""
                SELECT question,answer,explicit_reply FROM learned_pairs
                WHERE group_id=%s ORDER BY learned_at DESC,answer_id
            """, (group,))
            answer = choose_reply(text[:160], cursor)
    return answer or small_talk_reply(text)


def learning_command(token, group, command, answer):
    with db() as conn:
        if command in ("켜기", "끄기"):
            enabled = command == "켜기"
            conn.execute("""
                INSERT INTO learning_rooms (group_id,enabled) VALUES (%s,%s)
                ON CONFLICT (group_id) DO UPDATE SET
                    enabled=EXCLUDED.enabled,
                    context_since=CASE WHEN learning_rooms.enabled IS DISTINCT FROM EXCLUDED.enabled
                                      THEN NOW() ELSE learning_rooms.context_since END
            """, (group, enabled))
            if enabled:
                result = (
                    "이 방의 자동 학습을 켰어. 일반 텍스트는 약 30일간 보관하고, "
                    "가까운 일반 대화와 LINE 답장에서 배운 대화 및 한 줄 정보는 계속 기억해. /학습끄기로 끌 수 있어."
                )
            else:
                conn.execute("DELETE FROM question_context WHERE group_id=%s", (group,))
                result = "이 방의 자동 학습과 학습 답변을 껐어."
        elif not answer:
            result = "사용법 /학습삭제 지울 답변 전체"
        else:
            target = answer.strip()
            conn.execute("SELECT 1 FROM learning_rooms WHERE group_id=%s FOR UPDATE", (group,))
            deleted = conn.execute("""
                DELETE FROM learned_pairs WHERE group_id=%s AND (answer=%s OR question=%s)
            """, (group, target, target)).rowcount
            conn.execute("DELETE FROM learning_messages WHERE group_id=%s AND body=%s",
                         (group, target))
            statements = conn.execute(
                "DELETE FROM learned_statements WHERE group_id=%s AND body=%s",
                (group, target),
            ).rowcount
            result = f"일치하는 학습 대화 {deleted}개와 정보 {statements}개를 지웠어."
    reply(token, result)


def daily_fortune(group, user, day):
    import hashlib
    digest = hashlib.sha256(f"{group}:{user}:{day}:redbot-fortune".encode()).digest()
    fortunes = (
        "작은 도전이 즐거운 결과로 이어질 수 있는 날이야! 🌱",
        "주변 사람과의 대화에서 좋은 아이디어를 얻을 수 있어. 💬",
        "서두르지 말고 차근차근 하면 만족스러운 하루가 될 거야. ✨",
        "평소 미뤄둔 일을 하나 끝내 보면 뿌듯할 거야. 🎯",
        "맛있는 음식과 잠깐의 휴식이 기분을 바꿔 줄 거야. 🍀",
        "오늘은 새로운 취미나 재미있는 일을 시도해 봐! 🎨",
        "가벼운 칭찬 한마디가 좋은 분위기를 만들 수 있어. 💖",
        "집중력이 필요한 일부터 시작해 보면 좋겠어. 🚀",
    )
    return fortunes[digest[0] % len(fortunes)], digest[1] % 45 + 1


def weekly_member_counts(group, target, day):
    from datetime import timedelta
    today = datetime.fromisoformat(day).date()
    days = [(today - timedelta(days=i)).isoformat() for i in range(6, -1, -1)]
    with db() as conn:
        rows = dict(conn.execute(
            "SELECT message_date, COUNT(*) FROM message_events WHERE group_id=%s AND user_id=%s AND message_date BETWEEN %s AND %s GROUP BY message_date",
            (group, target, days[0], days[-1])).fetchall())
    total = sum(rows.values())
    lines = [f"📊 {profile(group, target)} 주간 마딧수", f"{days[0]} ~ {days[-1]}"]
    for d in days:
        lines.append(f"{d[5:]} ({'월화수목금토일'[datetime.fromisoformat(d).weekday()]}) : {rows.get(d, 0)}마디")
    lines.extend([f"총합: {total}마디", f"일평균: {total / 7:.1f}마디"])
    if days[0][:7] != day[:7]:
        lines.append("※ 월별 초기화로 이전 달 기록은 조회되지 않을 수 있습니다.")
    return "\n".join(lines)

def answer_question(token, group, user, question):
    app.logger.info("White Bot chat question received")
    if not question:
        answer = "사용법은 !저녁 뭐 먹을까?처럼 물어보면 돼."
    else:
        try:
            answer = local_answer(question)
            if answer is None:
                answer = learned_reply(group, user, question)
        except Exception:
            app.logger.exception("White Bot chat answer failed")
            answer = small_talk_reply(question)
    reply(token, answer)
    app.logger.info("White Bot chat reply accepted by LINE")


def handle(event):
    source = event.get("source") or {}
    group, user = source.get("groupId"), source.get("userId")
    message = event.get("message") or {}
    if event.get("type") == "unsend" and group:
        message_id = (event.get("unsend") or {}).get("messageId")
        if message_id:
            with db() as conn:
                conn.execute("SELECT 1 FROM learning_rooms WHERE group_id=%s FOR UPDATE", (group,))
                conn.execute("""
                    DELETE FROM learned_pairs WHERE group_id=%s AND (question_id=%s OR answer_id=%s)
                """, (group, message_id, message_id))
                conn.execute("DELETE FROM learned_statements WHERE group_id=%s AND message_id=%s",
                             (group, message_id))
                conn.execute("DELETE FROM learning_messages WHERE group_id=%s AND message_id=%s",
                             (group, message_id))
        return
    if event.get("type") != "message" or message.get("type") != "text" or not group or not user: return
    token = event.get("replyToken")
    eid = event.get("webhookEventId") or message.get("id")
    if not token or not eid: return
    text = message.get("text", "").strip()
    if text.startswith("！"):
        text = "!" + text[1:]
    day = datetime.now(KST).strftime("%Y-%m-%d")
    name = profile(group, user)
    with db() as conn:
        inserted = conn.execute("INSERT INTO processed_events(event_id) VALUES(%s) ON CONFLICT DO NOTHING RETURNING event_id", (eid,)).fetchone()
        if not inserted: return
        conn.execute("""INSERT INTO member_profiles(group_id,user_id,display_name) VALUES(%s,%s,%s)
            ON CONFLICT(group_id,user_id) DO UPDATE SET display_name=EXCLUDED.display_name,updated_at=NOW()
            WHERE EXCLUDED.display_name NOT IN (LEFT(EXCLUDED.user_id,12),EXCLUDED.user_id,'')""", (group,user,name))
        conn.execute("""INSERT INTO message_events(event_id,group_id,user_id,display_name,message_date,message_hour)
            VALUES(%s,%s,%s,%s,%s,%s) ON CONFLICT DO NOTHING""", (eid,group,user,name,day,datetime.now(KST).hour))
        learn_from_message(conn, group, user, message, text)
        if text in ("/남초", "/여초"):
            category = text[1:]
            mention_ids = [row[0] for row in conn.execute(
                "SELECT user_id FROM mention_members WHERE group_id=%s AND category=%s ORDER BY user_id",
                (group, category))]
    if text in ("/남초", "/여초"):
        reply_message(token, group, mention_text(group, category, mention_ids))
        return
    if text.startswith("!"):
        answer_question(token, group, user, text[1:].strip())
        return
    with db() as conn:
        is_admin = user in ADMINS or conn.execute(
            "SELECT 1 FROM group_admins WHERE group_id=%s AND user_id=%s", (group,user)
        ).fetchone() is not None
    study = re.fullmatch(r"/학습(켜기|끄기|삭제)(?:\s+(.*))?", text, re.DOTALL)
    if study:
        if is_admin:
            learning_command(token, group, *study.groups())
        else:
            reply(token, "학습 설정은 등록된 관리자만 바꿀 수 있어.")
        return
    if text == "/관리자목록":
        if not is_admin:
            reply(token, "⛔ 관리자 목록은 등록된 관리자만 확인할 수 있어.")
            return
        with db() as conn:
            registered = {row[0] for row in conn.execute(
                "SELECT user_id FROM group_admins WHERE group_id=%s", (group,)).fetchall()}
        all_admins = sorted(registered | ADMINS)
        lines = [f"🛡️ 이 단체방 관리자 목록 ({len(all_admins)}명)"]
        for number, uid in enumerate(all_admins, 1):
            label = " · 최초 설정 관리자" if uid in ADMINS else ""
            lines.append(f"{number}. {profile(group,uid)}{label}")
        reply(token, "\n".join(lines) if all_admins else "🛡️ 등록된 관리자가 없어.")
        return
    admin_command = re.fullmatch(r"/관리자(추가|삭제)(?:\s+.*)?", text)
    if admin_command:
        if not is_admin:
            reply(token, "⛔ 관리자 추가·삭제는 기존 관리자만 가능해.")
            return
        action = admin_command.group(1)
        targets = list(dict.fromkeys(
            m["userId"] for m in (message.get("mention") or {}).get("mentionees", [])
            if m.get("userId")
        ))
        if not targets:
            reply(token, f"사용법: /관리자{action} @멤버 (LINE 실제 멘션)")
            return
        changed = 0
        protected = 0
        with db() as conn:
            for target in targets:
                if target in ADMINS:
                    protected += 1
                    continue
                if action == "추가":
                    result = conn.execute(
                        "INSERT INTO group_admins(group_id,user_id) VALUES(%s,%s) ON CONFLICT DO NOTHING RETURNING user_id",
                        (group,target)).fetchone()
                else:
                    result = conn.execute(
                        "DELETE FROM group_admins WHERE group_id=%s AND user_id=%s RETURNING user_id",
                        (group,target)).fetchone()
                changed += bool(result)
        reply(token, f"🛡️ 관리자 {action} 완료: {changed}명" +
              (f"\n최초 설정 관리자는 변경 불가: {protected}명" if protected else "") +
              "\n이 단체방에만 적용돼.")
        return
    if text in ("/도움말", "/명령어"):
        reply(token, """🤖 화이트봇 전체 명령어

📊 마딧수·통계
마딧수 조회는 등록된 관리자만 사용할 수 있어요.
/마딧수
/@닉네임 마딧수 (최근 7일, 실제 멘션)
/YYMMDD마딧수 (예: /261113마딧수)
/261101~261125마딧수 (기간 합계)
/261101~마딧수 (시작일부터 오늘까지)
/방통계

👥 멤버 호출
/남초 / /여초
/남초추가 @멘션 /남초삭제 @멘션 /남초목록
/여초추가 @멘션 /여초삭제 @멘션 /여초목록
※ 남초·여초 명단 수정/조회는 관리자만
/관리자추가 @멘션 /관리자삭제 @멘션 /관리자목록 (관리자만)

🗺️ 지역 명단 (모든 멤버 수정 가능)
/지역추가 서울 홍길동
/지역삭제 서울 홍길동
/서울 /부산 등 지역명 /지역목록

🍜 메뉴 추천
/점메추 / /저메추 / /메뉴추천

🔮 운세
/오늘운세 / /행운숫자

💬 화이트봇과 대화
!오늘 뭐 먹을까?
/학습켜기 /학습끄기 /학습삭제 답변 (관리자만)

🌤️ 날씨·날짜·시간
!내일 서울 날씨 / !오늘 날짜 / !지금 몇 시

📖 /도움말 / /명령어""")
        return
    if text in ("/오늘운세","/행운숫자"):
        fortune, lucky = daily_fortune(group,user,day)
        if text == "/오늘운세":
            reply(token, f"🔮 {name}님의 오늘의 운세 ({day})\n{fortune}\n🍀 행운의 숫자: {lucky}\n※ 재미로 보는 랜덤 운세야.")
        else:
            reply(token, f"🍀 {name}님의 오늘 행운의 숫자: {lucky}\n※ 재미로 보는 숫자야.")
        return
    # Region roster: administrator-managed plain names, without LINE mentions.
    region_edit = re.fullmatch(r"/지역(추가|삭제)\s+([가-힣A-Za-z0-9]{2,20})\s+(.{1,60})", text)
    if region_edit:
        action, region, member_name = region_edit.groups()
        member_name = member_name.strip()
        if not member_name or "\n" in member_name or "\r" in member_name:
            reply(token, "사용법: /지역추가 서울 홍길동 또는 /지역삭제 서울 홍길동")
            return
        with db() as conn:
            if action == "추가":
                changed = conn.execute(
                    "INSERT INTO region_members(group_id,region,member_name) VALUES(%s,%s,%s) ON CONFLICT DO NOTHING RETURNING member_name",
                    (group,region,member_name)).fetchone()
            else:
                changed = conn.execute(
                    "DELETE FROM region_members WHERE group_id=%s AND region=%s AND member_name=%s RETURNING member_name",
                    (group,region,member_name)).fetchone()
        if action == "추가":
            reply(token, f"📍 {region} 명단에 {member_name} 등록 완료!" if changed else f"{member_name}님은 이미 {region} 명단에 있어.")
        else:
            reply(token, f"🗑️ {region} 명단에서 {member_name} 삭제 완료!" if changed else f"{region} 명단에서 {member_name}님을 찾지 못했어.")
        return
    if text.startswith("/지역추가") or text.startswith("/지역삭제"):
        reply(token, "사용법: /지역추가 서울 홍길동\n삭제: /지역삭제 서울 홍길동")
        return
    if text == "/지역목록":
        with db() as conn:
            regions = conn.execute(
                "SELECT region,COUNT(*) FROM region_members WHERE group_id=%s GROUP BY region ORDER BY region",
                (group,)).fetchall()
        if not regions:
            reply(token, "📍 등록된 지역이 아직 없어.\n관리자가 /지역추가 서울 홍길동 으로 등록할 수 있어.")
        else:
            lines = [f"📍 지역별 등록 현황 ({len(regions)}개 지역)"]
            for region, count in regions:
                line = f"• {region}: {count}명"
                if sum(len(x) + 1 for x in lines) + len(line) > 4700:
                    lines.append("…이하 생략")
                    break
                lines.append(line)
            reply(token, "\n".join(lines))
        return
    if text in ("/점메추", "/저메추", "/메뉴추천"):
        lunch = (
            "김치찌개", "된장찌개", "제육볶음", "돈가스", "비빔밥", "순두부찌개",
            "국밥", "냉면", "칼국수", "쌀국수", "짜장면", "짬뽕", "볶음밥",
            "초밥", "우동", "라멘", "김밥", "떡볶이", "카레", "샌드위치",
            "파스타", "부대찌개", "콩나물국밥", "오므라이스", "덮밥",
        )
        dinner = (
            "삼겹살", "치킨", "피자", "족발", "보쌈", "곱창", "닭갈비",
            "찜닭", "감자탕", "마라탕", "샤브샤브", "소고기구이",
            "양꼬치", "회", "초밥", "파스타", "햄버거", "부대찌개",
            "닭볶음탕", "갈비찜", "떡볶이", "순대국", "고등어구이",
            "불고기", "쭈꾸미볶음",
        )
        if text == "/점메추":
            title, choices = "🍱 오늘의 점심 추천", lunch
        elif text == "/저메추":
            title, choices = "🍽️ 오늘의 저녁 추천", dinner
        else:
            title, choices = "🍴 오늘의 메뉴 추천", tuple(dict.fromkeys(lunch + dinner))
        reply(token, f"{title}\n🎯 {secrets.choice(choices)}!\n다시 뽑으려면 {text} 입력해 줘.")
        return
    if text == "/방통계":
        from datetime import timedelta
        today = datetime.now(KST).date()
        start = (today - timedelta(days=6)).isoformat()
        with db() as conn:
            today_row = conn.execute(
                """SELECT COUNT(*), COUNT(DISTINCT user_id) FROM message_events
                   WHERE group_id=%s AND message_date=%s""",
                (group, today.isoformat())).fetchone()
            week_row = conn.execute(
                """SELECT COUNT(*), COUNT(DISTINCT user_id) FROM message_events
                   WHERE group_id=%s AND message_date >= %s AND message_date <= %s""",
                (group, start, today.isoformat())).fetchone()
            peak = conn.execute(
                """SELECT message_hour, COUNT(*) AS cnt FROM message_events
                   WHERE group_id=%s AND message_date=%s AND message_hour IS NOT NULL
                   GROUP BY message_hour ORDER BY cnt DESC, message_hour ASC LIMIT 1""",
                (group, today.isoformat())).fetchone()
        peak_text = f"{peak[0]:02d}:00~{peak[0]:02d}:59 ({peak[1]}개)" if peak else "기록 없음"
        reply(token,
              f"📊 단체방 활동 통계\n"
              f"📅 오늘 ({today.strftime('%m/%d')})\n"
              f"💬 메시지: {today_row[0]:,}개\n"
              f"👥 활동 인원: {today_row[1]:,}명\n"
              f"⏰ 가장 활발한 시간: {peak_text}\n\n"
              f"📆 최근 7일 ({start} ~ {today.isoformat()})\n"
              f"💬 총 메시지: {week_row[0]:,}개\n"
              f"👥 활동 인원: {week_row[1]:,}명\n"
              f"※ 화이트봇이 수집한 텍스트 메시지 기준. 시간대는 업데이트 이후 기록부터 집계돼.")
        return
    if re.fullmatch(r"/\s*@.+\s*/?마딧수", text):
        if not is_admin:
            reply(token, "⛔ 마딧수는 등록된 관리자만 조회할 수 있어요.")
            return
        targets = (message.get("mention") or {}).get("mentionees", [])
        if len(targets) != 1 or not targets[0].get("userId"):
            reply(token, "사용법: /@닉네임 마딧수 (한 명을 실제 LINE 멘션)")
            return
        reply(token, weekly_member_counts(group, targets[0]["userId"], day))
        return
    if text == "/마딧수":
        if not is_admin:
            reply(token, "⛔ 마딧수는 등록된 관리자만 조회할 수 있어요.")
            return
        reply_counts(token, group, counts(group, day))
        return
    period_match = re.fullmatch(r"/?(\d{6})\s*~\s*(\d{6})?\s*/?마딧수", text)
    if period_match:
        if not is_admin:
            reply(token, "⛔ 마딧수는 등록된 관리자만 조회할 수 있어요.")
            return
        start_raw, end_raw = period_match.groups()
        today = datetime.now(KST).date()
        def parse_day(raw):
            return datetime(2000 + int(raw[:2]), int(raw[2:4]), int(raw[4:6]), tzinfo=KST).date()
        try:
            start_date = parse_day(start_raw)
            end_date = parse_day(end_raw) if end_raw else today
            if not start_date <= end_date <= today:
                raise ValueError()
        except ValueError:
            reply(token, "올바른 기간을 입력해 주세요. 시작일 ≤ 종료일 ≤ 오늘\n예: /261101~261125마딧수 또는 /261101~마딧수")
            return
        reply_counts(token, group, counts(group, start_date.isoformat(), end_date.isoformat()))
        return
    match = re.fullmatch(r"/(\d{2})(\d{2})(\d{2})마딧수", text)
    if match:
        if not is_admin:
            reply(token, "⛔ 마딧수는 등록된 관리자만 조회할 수 있어요.")
            return
        yy, mm, dd = map(int, match.groups())
        try:
            date = datetime(2000+yy, mm, dd, tzinfo=KST).date()
            if date > datetime.now(KST).date(): raise ValueError()
        except ValueError:
            reply(token, "올바른 과거 날짜를 입력해 주세요. 예: /261111마딧수")
            return
        reply_counts(token, group, counts(group, date.isoformat()))
        return
    match = re.fullmatch(r"/(남초|여초)(추가|삭제|목록)(?:\s+.*)?", text)
    if match:
        category, action = match.groups()
        if not is_admin:
            reply(token, "등록된 관리자만 사용할 수 있어요.")
            return
        if action == "목록":
            with db() as conn:
                ids = [r[0] for r in conn.execute("SELECT user_id FROM mention_members WHERE group_id=%s AND category=%s", (group,category))]
            reply(token, f"{category} 명단 ({len(ids)}명)\n" + ("\n".join(profile(group, x) for x in ids[:80]) if ids else "등록된 멤버 없음"))
            return
        targets = [m["userId"] for m in (message.get("mention") or {}).get("mentionees", []) if m.get("userId")]
        if not targets:
            reply(token, f"/{category}{action} @상대방 형태로 LINE 멘션을 넣어 주세요.")
            return
        with db() as conn:
            for target in targets:
                if action == "추가":
                    conn.execute("INSERT INTO mention_members(group_id,category,user_id) VALUES(%s,%s,%s) ON CONFLICT DO NOTHING", (group,category,target))
                else:
                    conn.execute("DELETE FROM mention_members WHERE group_id=%s AND category=%s AND user_id=%s", (group,category,target))
        reply(token, f"{category} 명단 {len(targets)}명 {'등록' if action == '추가' else '삭제'} 처리했어요.")
        return

    region_query = re.fullmatch(r"/([가-힣A-Za-z0-9]{2,20})", text)
    if region_query:
        region = region_query.group(1)
        with db() as conn:
            members = conn.execute(
                "SELECT member_name FROM region_members WHERE group_id=%s AND region=%s ORDER BY member_name",
                (group,region)).fetchall()
        if members:
            lines = [f"📍 {region} 거주자 명단 ({len(members)}명)"]
            for i, (member_name,) in enumerate(members, 1):
                line = f"{i}. {member_name}"
                if sum(len(x) + 1 for x in lines) + len(line) > 4700:
                    lines.append("…이하 생략")
                    break
                lines.append(line)
            reply(token, "\n".join(lines))
            return
        # Only respond to recognizable geographic names; keep other slash commands intact.
        if region in WEATHER_CITIES or region in WEATHER_ALIASES or region in (
            "경기", "경기도", "강원", "강원도", "충북", "충청북도", "충남", "충청남도",
            "전북", "전라북도", "전남", "전라남도", "경북", "경상북도", "경남", "경상남도",
            "제주도", "세종시"):
            reply(token, f"📍 {region} 명단은 아직 비어 있어.")
            return

def ensure_db():
    global _ready
    if request.path != "/callback" or _ready: return
    with _lock:
        if not _ready:
            initialize()
            _ready = True

_cleanup_month = None
_cleanup_lock = Lock()

def reset_monthly_chat_history():
    global _cleanup_month
    if request.path != "/callback":
        return
    now = datetime.now(KST)
    month = now.strftime("%Y-%m")
    if _cleanup_month == month:
        return
    with _cleanup_lock:
        if _cleanup_month == month:
            return
        # Keep November records until the first scheduled reset.
        if month >= "2026-12":
            with db() as conn:
                conn.execute("DELETE FROM message_events WHERE message_date < %s", (month + "-01",))
        _cleanup_month = month

_learning_cleanup_day = None


def clean_expired_learning():
    global _learning_cleanup_day
    day = datetime.now(KST).date()
    if _learning_cleanup_day != day:
        with _cleanup_lock:
            if _learning_cleanup_day != day:
                with db() as conn:
                    conn.execute("DELETE FROM learning_messages WHERE received_at <= NOW() - INTERVAL '30 days'")
                    conn.execute("DELETE FROM question_context WHERE touched_at <= NOW() - INTERVAL '5 minutes'")
                _learning_cleanup_day = day


@app.get("/")
def health():
    return {"status": "ok", "bot": "White Bot"}

@app.post("/callback")
def callback():
    raw = request.get_data()
    if not SECRET or not TOKEN: abort(503)
    signature = request.headers.get("X-Line-Signature", "")
    expected = base64.b64encode(hmac.new(SECRET.encode(), raw, hashlib.sha256).digest()).decode()
    if not hmac.compare_digest(signature, expected): abort(400)
    ensure_db()
    reset_monthly_chat_history()
    clean_expired_learning()
    for event in (request.get_json(silent=True) or {}).get("events", []):
        try: handle(event)
        except Exception: app.logger.exception("Webhook event failed")
    return "OK", 200

if __name__ == "__main__":
    app.run(host="0.0.0.0", port=int(os.getenv("PORT", "10000")))
