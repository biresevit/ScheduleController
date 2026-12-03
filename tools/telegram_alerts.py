"""Set up Telegram health alerts: the bot token (kept in the function's settings) and who gets messages.

  telegram_alerts.py token                              store the token from @BotFather (typed hidden)
  telegram_alerts.py chats                              list people who pressed Start in the bot, with their chat ID
  telegram_alerts.py add CHAT_ID NAME [--customer ID]   send that person alerts (default: every customer's sites)
  telegram_alerts.py remove CHAT_ID
  telegram_alerts.py test                               send a test message to everybody on the list
"""
import argparse
import getpass
import json
import sys
import urllib.error
import urllib.request

from configure_function import RESOURCE, ROOT, arm

sys.path.insert(0, str(ROOT))
SETTING = "TELEGRAM_BOT_TOKEN"


def settings():
    return arm("POST", RESOURCE + "/config/appsettings/list", {}).get("properties", {})


def telegram(token, method):
    try:
        with urllib.request.urlopen(f"https://api.telegram.org/bot{token}/{method}", timeout=20) as response:
            return json.load(response)["result"]
    except urllib.error.HTTPError as exc:
        raise SystemExit(f"Telegram refused the request (HTTP {exc.code}); check the token.") from None


def saved_token():
    return settings().get(SETTING) or sys.exit("No bot token yet: run 'telegram_alerts.py token' first.")


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    sub = parser.add_subparsers(dest="command", required=True)
    for name in ("token", "chats", "test"):
        sub.add_parser(name)
    add = sub.add_parser("add"); add.add_argument("chat_id", type=int); add.add_argument("name"); add.add_argument("--customer", type=int)
    sub.add_parser("remove").add_argument("chat_id", type=int)
    args = parser.parse_args()
    if args.command == "token":
        token = getpass.getpass("Bot token: ").strip()
        bot = telegram(token, "getMe")["username"]
        arm("PUT", RESOURCE + "/config/appsettings", {"properties": {**settings(), SETTING: token}})
        return print(f"Saved. Now everybody who should get alerts opens https://t.me/{bot} and presses Start.")
    if args.command == "chats":
        chats = {u["message"]["chat"]["id"]: u["message"]["chat"] for u in telegram(saved_token(), "getUpdates") if "message" in u}
        for chat in chats.values():
            print(chat["id"], chat.get("first_name") or chat.get("title"), chat.get("username") or "")
        return print("" if chats else "Nobody pressed Start in the last 24 hours.")
    import pyodbc
    from schedule_controller.database import connection_string
    db = pyodbc.connect(connection_string(), autocommit=True, timeout=15)
    if args.command == "add":
        db.execute("DELETE scheduler.AlertRecipient WHERE ChatId=?", args.chat_id)
        db.execute("INSERT scheduler.AlertRecipient(ChatId,Name,CustomerId) VALUES(?,?,?)", args.chat_id, args.name, args.customer)
    elif args.command == "remove":
        db.execute("DELETE scheduler.AlertRecipient WHERE ChatId=?", args.chat_id)
    else:
        from schedule_controller.health_alerts import send
        token = saved_token()
        for chat, name in db.execute("SELECT ChatId,Name FROM scheduler.AlertRecipient WHERE IsEnabled=1").fetchall():
            print(name, "sent" if send(token, chat, "Test: poker bot health alerts reach you here.") else "FAILED")


if __name__ == "__main__":
    main()
