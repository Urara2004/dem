import json
import time
import requests
import pathlib
from datetime import datetime, timezone
from confluent_kafka import Producer

topic_name = "deals.raw"
store_id = "1"
poll_seconds = 3600
watch_ttl_hours = 24

state_path = pathlib.Path("cheapshark_state.json")
watchlist_path = pathlib.Path("watchlist.json")

kafka_config = {
    "bootstrap.servers": "localhost:19092",
    "enable.idempotence": True
}

producer = Producer(kafka_config)

def current_time_utc():
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")

def read_json(path, default):
    try:
        return json.loads(path.read_text())
    except Exception:
        return default

def write_json(path, data):
    tmp = path.with_suffix(".tmp")
    tmp.write_text(json.dumps(data, indent=2))
    tmp.replace(path)

state = read_json(state_path, {"lastChange_max": 0})
watch = read_json(watchlist_path, {})

def extend_watchlist(app_id, ttl_hours):
    expiry = int(time.time() + ttl_hours * 3600)
    watch[str(app_id)] = expiry

def clean_watchlist():
    now_epoch = int(time.time())
    to_delete = [k for k, v in watch.items() if int(v) < now_epoch]
    for k in to_delete:
        del watch[k]

def send_deal(deal, app_id):
    event = {
        "dealID": deal["dealID"],
        "storeID": deal.get("storeID"),
        "steamAppID": int(app_id),
        "title": deal.get("title"),
        "salePrice": float(deal.get("salePrice", 0.0)),
        "normalPrice": float(deal.get("normalPrice", 0.0)),
        "savings": float(deal.get("savings", 0.0)),
        "isOnSale": int(deal.get("isOnSale", "0")),
        "lastChange": int(deal.get("lastChange", 0)),
        "releaseDate": int(deal.get("releaseDate", 0)),
        "steamRatingPercent": int(deal["steamRatingPercent"]) if deal.get("steamRatingPercent") else None,
        "steamRatingCount": int(deal["steamRatingCount"]) if deal.get("steamRatingCount") else None,
        "ts": current_time_utc()
    }
    producer.produce(topic_name, json.dumps(event).encode("utf-8"), key=str(app_id))

def fetch_all_deals():
    all_deals = []
    page_size = 60

    url0 = (
        "https://www.cheapshark.com/api/1.0/deals"
        f"?storeID={store_id}&onSale=1&sortBy=Recent&pageNumber=0&pageSize={page_size}"
    )
    resp0 = requests.get(url0, timeout=20, headers={"User-Agent": "cheapshark-poller/1.0"})
    resp0.raise_for_status()
    deals0 = resp0.json()
    all_deals.extend(deals0)

    # get number of pages from header
    total_pages_str = resp0.headers.get("x-total-page-count", "1")
    try:
        total_pages = int(total_pages_str)
    except ValueError:
        total_pages = 1

    for page in range(1, total_pages):
        url = (
            "https://www.cheapshark.com/api/1.0/deals"
            f"?storeID={store_id}&onSale=1&sortBy=Recent&pageNumber={page}&pageSize={page_size}"
        )
        r = requests.get(url, timeout=20, headers={"User-Agent": "cheapshark-poller/1.0"})
        # stop when page is out of range
        if r.status_code == 400:
            break
        r.raise_for_status()
        page_deals = r.json()
        all_deals.extend(page_deals)
        time.sleep(0.2)
    return all_deals


def poll_once():
    deals = fetch_all_deals()
    if not isinstance(deals, list):
        print("CheapShark: unexpected response")
        return 0

    clean_watchlist()

    last_max = int(state.get("lastChange_max", 0))
    new_max = last_max
    produced = 0

    for deal in deals:
        app_id_raw = deal.get("steamAppID")
        # safe cast to int and skip None/invalid
        try:
            app_id = int(app_id_raw)
        except (TypeError, ValueError):
            continue

        extend_watchlist(app_id, watch_ttl_hours)

        last_changed = int(deal.get("lastChange", 0))
        if last_changed > last_max:
            send_deal(deal, app_id)
            new_max = max(new_max, last_changed)
            produced += 1

    if new_max > last_max:
        state["lastChange_max"] = new_max
        write_json(state_path, state)

    write_json(watchlist_path, watch)
    producer.flush(5)

    print(f"[{current_time_utc()}] deals produced: {produced}, watchlist size: {len(watch)}")
    return produced

if __name__ == "__main__":
    while True:
        try:
            poll_once()
        except Exception as e:
            print("cheapshark error:", e)
        time.sleep(poll_seconds)
