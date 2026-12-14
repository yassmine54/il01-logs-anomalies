
import random
from datetime import datetime, timedelta, timezone
import uuid

SERVICES = ("auth", "payment", "catalog")
LEVELS = ("INFO", "WARN", "ERROR")
MODES = ("normal", "spike")

NORMAL_TOTAL = (15, 35)   # evenements par service et par minute
NORMAL_ERRORS = (0, 3)    # ERROR par service et par minute
NORMAL_WARNS = (0, 4)     # WARN par service et par minute
SPIKE_SERVICE = "payment"
SPIKE_TOTAL = 30
SPIKE_ERRORS = 25

# Messages types par service et par niveau (aucune donnee personnelle ni secret).
TEMPLATES = {
    "auth": {
        "INFO": ["Login succeeded", "Token refreshed", "Logout completed"],
        "WARN": ["Slow login response", "Rate limit almost reached"],
        "ERROR": ["Invalid token", "Login backend unavailable"],
    },
    "payment": {
        "INFO": ["Payment accepted", "Refund processed", "Invoice created"],
        "WARN": ["Slow response", "Retry scheduled"],
        "ERROR": ["Timeout", "Retry exhausted", "Gateway returned 502"],
    },
    "catalog": {
        "INFO": ["Product viewed", "Search executed", "Page served from cache"],
        "WARN": ["Cache miss", "Slow query"],
        "ERROR": ["Index unavailable", "Product lookup failed"],
    },
}


def make_event(service, level, message, ts, event_id=None):
    """Construit l'enveloppe {event_id, raw_line}. Refuse les parametres invalides.

    - ts doit etre un datetime avec fuseau horaire (converti en UTC).
    - event_id est genere (UUID) s'il est absent. Pour un renvoi, on repasse
      le MEME event_id : la raw_line reste alors identique.
    """
    if service not in SERVICES:
        raise ValueError("service inconnu : %r" % (service,))
    if level not in LEVELS:
        raise ValueError("niveau inconnu : %r" % (level,))
    if not isinstance(message, str) or not message.strip():
        raise ValueError("message vide")
    if "\n" in message or "\r" in message:
        raise ValueError("le message doit tenir sur une seule ligne")
    if not isinstance(ts, datetime) or ts.tzinfo is None or ts.utcoffset() is None:
        raise ValueError("ts doit etre un datetime avec fuseau horaire")
    stamp = ts.astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    return {
        "event_id": event_id or str(uuid.uuid4()),
        "raw_line": "%s %s %s %s" % (stamp, level, service, message),
    }


def _floor_minute(start):
    if start.tzinfo is None or start.utcoffset() is None:
        raise ValueError("start doit etre un datetime avec fuseau horaire")
    return start.astimezone(timezone.utc).replace(second=0, microsecond=0)


def generate_minute(start, seed, mode="normal", run_id="fixture"):
    """Fonction pure : tous les evenements d'une minute, tries par heure.

    Meme (start, seed, mode, run_id) => exactement le meme resultat.
    - run_id : identifiant du run. Utiliser un run_id neuf (ex. uuid) pour des
      evenements live uniques ; garder 'fixture' pour des resultats reproductibles.
    Retourne une liste de dicts {event_id, raw_line}.
    """
    if mode not in MODES:
        raise ValueError("mode inconnu : %r (attendu : %s)" % (mode, ", ".join(MODES)))
    minute = _floor_minute(start)
    # Un generateur aleatoire par minute, derive de (seed, minute) : pure et reproductible.
    rng = random.Random("%s|%s" % (seed, minute.strftime("%Y%m%dT%H%M")))

    rows = []  # (seconde, service, niveau, message)
    for service in SERVICES:
        if mode == "spike" and service == SPIKE_SERVICE:
            total, errors, warns = SPIKE_TOTAL, SPIKE_ERRORS, rng.randint(0, 2)
        else:
            total = rng.randint(*NORMAL_TOTAL)
            errors = rng.randint(*NORMAL_ERRORS)
            warns = rng.randint(*NORMAL_WARNS)
        infos = total - errors - warns
        levels = ["ERROR"] * errors + ["WARN"] * warns + ["INFO"] * infos
        rng.shuffle(levels)
        for level in levels:
            rows.append((rng.randrange(60), service, level, rng.choice(TEMPLATES[service][level])))

    rows.sort(key=lambda r: (r[0], r[1]))
    events = []
    for i, (second, service, level, message) in enumerate(rows):
        ts = minute + timedelta(seconds=second)
        event_id = "%s-%s-%04d" % (run_id, minute.strftime("%Y%m%dT%H%M"), i)
        events.append(make_event(service, level, message, ts, event_id=event_id))
    return events


if __name__ == "__main__":
    # Petit apercu a la main : python ingestion/generator.py
    demo = generate_minute(datetime(2026, 12, 10, 10, 0, tzinfo=timezone.utc), seed=42)
    for e in demo[:5]:
        print(e)
    print("... %d evenements dans la minute" % len(demo))
