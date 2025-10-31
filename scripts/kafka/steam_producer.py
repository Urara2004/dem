import os
import json
import time
import requests
import pathlib
from datetime import datetime, timezone
from confluent_kafka import Producer
from requests import HTTPError

topic_name = "steam.players.raw"
poll_seconds = 300
watchlist_path = pathlib.Path("watchlist.json")
invalid_path = pathlib.Path("steam_invalid.json")

kafka_config = {
    "bootstrap.servers": "localhost:19092",
    # Makes sure retries dont create duplicates
    "enable.idempotence": True
}

producer = Producer(kafka_config)


def read_invalid():
    try:
        return set(json.loads(invalid_path.read_text()))
    except Exception:
        return set()

def write_invalid(s):
    invalid_path.write_text(json.dumps(sorted(list(s)), indent=2))

def remove_from_watchlist(app_id):
    try:
        del watchlist[str(app_id)]
    except KeyError:
        pass
    watchlist_path.write_text(json.dumps(watchlist, indent=2))

def current_time_utc():
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")

def read_watchlist():
    try:
        return json.loads(watchlist_path.read_text())
    except Exception:
        return {}

def keep_active(watchlist):
    now = int(time.time())
    return {app_id: expiry for app_id, expiry in watchlist.items() if int(expiry) >= now}

def fetch_current_players(app_id):
    url = f"https://api.steampowered.com/ISteamUserStats/GetNumberOfCurrentPlayers/v1/?appid={app_id}"
    response = requests.get(url, timeout=10)
    response.raise_for_status()
    return response.json().get("response", {}).get("player_count")

def send_record(app_id, player_count, timestamp):
    event = {"appid": app_id, "player_count": int(player_count), "ts": timestamp}
    producer.produce(topic_name, json.dumps(event).encode("utf-8"))

invalid_ids = read_invalid()
if __name__ == "__main__":
    while True:
        watchlist = keep_active(read_watchlist())
        watchlist = {k: v for k, v in watchlist.items() if k not in invalid_ids}
        if not watchlist:
            print("watchlist empty")
            time.sleep(poll_seconds)
            continue

        timestamp = current_time_utc()
        sent_count = 0

        for app_id_str in list(watchlist.keys()):
            try:
                app_id = int(app_id_str)
                player_count = fetch_current_players(app_id)
                if player_count is not None:
                    send_record(app_id, player_count, timestamp)
                    sent_count += 1
            except HTTPError as e:
                if e.response is not None and e.response.status_code == 404:
                    print(f"steam 404 drop appid {app_id}")
                    invalid_ids.add(app_id_str)
                    write_invalid(invalid_ids)
                    remove_from_watchlist(app_id)
                else:
                    print(f"http error for appid {app_id_str}: {e}")
            except Exception as e:
                print(f"steam error for appid {app_id_str}: {e}")

        producer.flush(5)
        print(f"[{current_time_utc()}] players produced: {sent_count} (watchlist size: {len(watchlist)})")
        time.sleep(poll_seconds)
