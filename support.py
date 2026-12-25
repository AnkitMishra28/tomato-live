"""Local nearest-example intent model. Only trusted functions supply facts."""

import re
from collections import Counter
from math import sqrt

EXAMPLES = {
    "location": [
        "where is my order",
        "track my food",
        "what is the status of my delivery",
        "where is the rider",
        "when will it arrive",
        "eta",
        "order location",
    ],
    "delay": [
        "why is it late",
        "why is my order delayed",
        "what is taking so long",
        "delay reason",
        "why hasn't it arrived yet",
        "my food is overdue",
    ],
}


def features(text):
    return Counter(
        w
        for w in re.findall("[a-z]+", text.lower())
        if w not in {"my", "the", "is", "of", "it", "a", "order", "what"}
    )


TRAIN = [(features(x), label) for label, examples in EXAMPLES.items() for x in examples]


def classify(text):
    q = features(text)

    def score(v):
        dot = sum(n * q[w] for w, n in v.items())
        return dot / sqrt(
            max(1, sum(n * n for n in v.values()) * sum(n * n for n in q.values()))
        )

    return max((score(v), label) for v, label in TRAIN)


def classify_delay(d, age):
    if d["status"] in ("DELIVERED", "CANCELLED"):
        return "closed"
    if not d["paid"]:
        return "payment_pending"
    if d.get("online") is False:
        return "rider_signal_lost"
    if d["status"] == "PLACED":
        return "awaiting_restaurant"
    if d["status"] == "ACCEPTED":
        return "preparation"
    if not d["rider_id"]:
        return "awaiting_dispatch"
    if d["status"] == "READY":
        return "awaiting_pickup"
    return "in_transit"


def answer(question, get_order_status):
    score, intent = classify(question)
    d, age = get_order_status()
    calls = ["get_order_status"]
    message = f"Order {d['id']} is {d['status']}."
    code = None
    if not score:
        message += " Ask about tracking or delays."
    elif intent == "delay":
        code = classify_delay(d, age)
        calls.append("classify_delay")
        message += f" Latest checkpoint: {code.replace('_', ' ')} ({age}s since last status or assignment)."
        if code == "awaiting_dispatch" and "dispatch" in d:
            info = d["dispatch"]
            if info["expired_offers"]:
                message += f" Offers that expired without acceptance: {info['expired_offers']}."
            if info["active_offer"]:
                message += " A rider offer is awaiting a response."
            else:
                message += " No rider offer is currently open."
        elif code == "rider_signal_lost":
            message += " No rider update in the last 60 seconds. A live ETA is unavailable."
        elif code == "in_transit" and d["eta_seconds"] is not None:
            message += f" Estimated arrival in {d['eta_seconds']} seconds."
        message += " No confirmed cause of lateness is recorded."
    elif d["location"]:
        p = d["location"]
        message += f" Rider at {p['lat']}, {p['lng']}. Estimated arrival in {d['eta_seconds']} seconds."
    elif d["status"] not in ("DELIVERED", "CANCELLED"):
        message += " No live rider position available."
    return dict(answer=message, order=d, delay_reason=code, tool_calls=calls)
