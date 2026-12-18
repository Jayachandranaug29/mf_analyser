import os, requests
from pathlib import Path
from dotenv import load_dotenv

load_dotenv(Path(__file__).resolve().parent / ".env")
token = os.getenv("TELEGRAM_BOT_TOKEN")
if not token:
    raise SystemExit("Add TELEGRAM_BOT_TOKEN to .env first.")
data = requests.get(f"https://api.telegram.org/bot{token}/getUpdates", timeout=30).json()
if not data.get("ok"):
    raise SystemExit(f"Telegram API error: {data}")
chats = {}
for update in data.get("result", []):
    message = update.get("message") or update.get("edited_message")
    if message and message.get("chat"):
        chat = message["chat"]
        chats[str(chat["id"])] = (chat.get("type"), chat.get("first_name", chat.get("title", "")))
if not chats:
    print("No Telegram updates found. Open your bot, press Start, send 'hello', then rerun this script.")
else:
    for chat_id, details in chats.items():
        print(f"Chat ID: {chat_id} | Type: {details[0]} | Name: {details[1]}")
    print("Copy your personal chat ID into TELEGRAM_CHAT_ID in .env.")
