import argparse
import json
import os
import signal
import sys
import time
import uuid
from collections import Counter, deque
from datetime import datetime, timedelta, timezone
from pathlib import Path

# Permet `python /workspace/ingestion/producer.py` sans PYTHONPATH.
ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from ingestion import generator  # noqa: E402
from shared.contract import TOPIC  # noqa: E402

MAX_BUFFER_RETRIES = 20      # BufferError : 20 x poll(0.5 s) = 10 s maximum, jamais infini
FLUSH_TIMEOUT_S = 45        # > delivery.timeout.ms (30 s) pour laisser les callbacks d'echec arriver
TICK_S = 0.2                 # pas de la boucle continue
DEFAULT_REPLAY_FILE = ROOT / "fixtures" / "kafka_messages.jsonl"
TS_FORMAT = "%Y-%m-%dT%H:%M:%SZ"


def producer_config(bootstrap):
    """acks=all + idempotence : evite les doublons dus aux renvois du producteur (dans une session)."""
    return {
        "bootstrap.servers": bootstrap,
        "acks": "all",
        "enable.idempotence": True,
        "delivery.timeout.ms": 30000,
    }


def build_producer(bootstrap):
    from confluent_kafka import Producer  # import tardif : les tests n'en ont pas besoin
    return Producer(producer_config(bootstrap))


def check_topic(producer, topic, timeout=10):
    """Echoue vite et clairement si le broker ou le topic est injoignable. Retourne le nb de partitions."""
    metadata = producer.list_topics(topic, timeout=timeout)
    info = metadata.topics.get(topic)
    if info is None or info.error is not None:
        raise RuntimeError("topic %r introuvable ou en erreur : %s" % (topic, info.error if info else "absent"))
    return len(info.partitions)


class Publisher:
    """Publie des evenements et compte les VRAIS accuses de reception (callbacks), pas les mises en file."""

    def __init__(self, producer, topic=TOPIC, log_acks=False, log=None):
        self.producer = producer
        self.topic = topic
        self.log_acks = log_acks
        self.log = log or (lambda text: print(text, flush=True))
        self.sent = 0        # mis en file d'attente (PAS une preuve de livraison)
        self.acked = 0       # acquittes par le broker
        self.failed = 0      # echecs de livraison signales par callback
        self.errors = []     # types d'erreur (jamais de secret)
        self.remaining = 0   # messages encore en file apres flush
        self.by_service = Counter()          # volumes mis en file, par service
        self.errors_by_service = Counter()   # dont niveau ERROR

    def on_delivery(self, err, msg):
        if err is not None:
            self.failed += 1
            name = err.name() if hasattr(err, "name") else str(err)
            self.errors.append(name)
            self.log("ECHEC livraison : %s" % name)
            return
        self.acked += 1
        if self.log_acks:
            key = msg.key()
            key = key.decode("utf-8") if isinstance(key, (bytes, bytearray)) else key
            self.log("ACK event_id=%s partition=%s offset=%s" % (key, msg.partition(), msg.offset()))

    def publish(self, event):
        """Envoie une enveloppe. Sur BufferError : poll puis on renvoie le MEME objet (borne)."""
        value = json.dumps(event, separators=(",", ":"))
        for _ in range(MAX_BUFFER_RETRIES):
            try:
                self.producer.produce(self.topic, key=event["event_id"], value=value, callback=self.on_delivery)
                break
            except BufferError:
                self.producer.poll(0.5)  # laisse partir les messages, puis on retente le meme evenement
        else:
            raise RuntimeError("file d'attente pleine : broker trop lent ou indisponible")
        self.sent += 1
        self._count_service(event)
        self.producer.poll(0)  # declenche les callbacks disponibles

    def _count_service(self, event):
        parts = str(event.get("raw_line", "")).split(" ", 3)
        if len(parts) == 4 and parts[2]:
            self.by_service[parts[2]] += 1
            if parts[1] == "ERROR":
                self.errors_by_service[parts[2]] += 1
        else:
            self.by_service["(invalide)"] += 1   # ligne hors contrat : comptee, jamais corrigee

    def stats_line(self):
        """Compteur periodique : acquittements + volume et nombre d'ERROR par service."""
        services = " ".join("%s=%d(err %d)" % (name, n, self.errors_by_service[name])
                            for name, n in sorted(self.by_service.items()))
        return "[stats] envoyes=%d acquittes=%d echecs=%d | %s" % (self.sent, self.acked, self.failed, services or "-")

    def flush(self, timeout=FLUSH_TIMEOUT_S):
        self.remaining = self.producer.flush(timeout)
        return self.remaining

    def ok(self):
        return self.remaining == 0 and self.failed == 0 and self.acked == self.sent

    def summary(self):
        return "envoyes=%d acquittes=%d echecs=%d restants=%d" % (self.sent, self.acked, self.failed, self.remaining)


def send_count(publisher, count, seed, run_id, start, mode="normal"):
    """Envoie exactement `count` evenements valides (normal ou spike) a partir de la minute `start`."""
    sent, minute = 0, start
    while sent < count:
        for event in generator.generate_minute(minute, seed, mode, run_id):
            publisher.publish(event)
            sent += 1
            if sent == count:
                return sent
        minute += timedelta(minutes=1)
    return sent


def utc_now():
    return datetime.now(timezone.utc)


def event_time(event):
    """Horodatage d'un evenement genere (les 20 premiers caracteres de raw_line)."""
    return datetime.strptime(event["raw_line"][:20], TS_FORMAT).replace(tzinfo=timezone.utc)


def run_continuous(publisher, mode, seed, run_id, duration=0, now_fn=utc_now, sleep_fn=time.sleep,
                   report_every=10, tick=TICK_S):
    """Mode continu au rythme reel : chaque evenement part quand son horodatage est atteint.

    - jamais d'horodatage dans le futur (un evenement est envoye seulement une fois son heure passee) ;
    - les secondes deja ecoulees de la minute courante sont envoyees tout de suite : la minute est complete ;
    - une nouvelle minute est generee quand la precedente est terminee (meme graine -> meme minute) ;
    - `duration` secondes (0 = infini) ; Ctrl+C leve KeyboardInterrupt, gere par l'appelant.
    """
    started = now_fn()
    minute = started.replace(second=0, microsecond=0)
    queue = deque(generator.generate_minute(minute, seed, mode, run_id))
    last_report = started
    while True:
        now = now_fn()
        if duration and (now - started).total_seconds() >= duration:
            return
        while queue and event_time(queue[0]) <= now:
            publisher.publish(queue.popleft())
        if not queue and now >= minute + timedelta(minutes=1):
            minute += timedelta(minutes=1)
            queue = deque(generator.generate_minute(minute, seed, mode, run_id))
            continue
        if report_every and (now - last_report).total_seconds() >= report_every:
            publisher.log(publisher.stats_line())
            last_report = now
        sleep_fn(tick)


def read_replay(path):
    """Lit un fichier JSONL d'enveloppes. Les lignes sont rejouees TELLES QUELLES : doublons et
    lignes invalides (raw_line hors contrat) restent, c'est le but du rejeu. Seule une enveloppe
    illisible (JSON casse, event_id ou raw_line absent) est refusee."""
    events = []
    with open(path, encoding="utf-8") as handle:
        for number, line in enumerate(handle, start=1):
            if not line.strip():
                continue
            try:
                event = json.loads(line)
            except ValueError:
                raise ValueError("%s ligne %d : JSON invalide" % (path, number))
            if not (isinstance(event, dict) and isinstance(event.get("event_id"), str)
                    and event["event_id"] and isinstance(event.get("raw_line"), str)):
                raise ValueError("%s ligne %d : enveloppe sans event_id / raw_line" % (path, number))
            events.append(event)
    if not events:
        raise ValueError("%s : fichier vide" % path)
    return events


def send_replay(publisher, path):
    """Rejoue un fichier d'enveloppes dans l'ordre. Retourne le nombre d'evenements envoyes."""
    events = read_replay(path)
    for event in events:
        publisher.publish(event)
    return len(events)


def past_start(count, now=None):
    """Minute de depart telle que TOUS les evenements d'un envoi fini sont dans le passe.

    Une minute contient au moins 3 services x 15 evenements = 45 evenements : en reculant de
    ceil(count / 45) minutes, la derniere minute utilisee est au plus la minute precedente.
    """
    now = (now or datetime.now(timezone.utc)).astimezone(timezone.utc).replace(second=0, microsecond=0)
    per_minute = len(generator.SERVICES) * generator.NORMAL_TOTAL[0]
    return now - timedelta(minutes=-(-count // per_minute))


def _raise_keyboard_interrupt(signum, frame):
    raise KeyboardInterrupt


def main(argv=None):
    ap = argparse.ArgumentParser(description="IL-01 M1 : producteur Kafka (modes normal / spike / replay)")
    ap.add_argument("--mode", choices=("normal", "spike", "replay"), default="normal")
    ap.add_argument("--count", type=int, default=None, help="mode fini : nombre d'evenements (normal / spike)")
    ap.add_argument("--duration", type=float, default=0, help="mode continu : duree en secondes (0 = jusqu'a Ctrl+C)")
    ap.add_argument("--file", default=str(DEFAULT_REPLAY_FILE), help="fichier JSONL pour --mode replay")
    ap.add_argument("--report-every", type=float, default=10, help="secondes entre deux compteurs (0 = aucun)")
    ap.add_argument("--seed", type=int, default=42, help="graine du generateur")
    ap.add_argument("--bootstrap", default=os.getenv("KAFKA_BOOTSTRAP", "localhost:9092"))
    ap.add_argument("--topic", default=TOPIC)
    args = ap.parse_args(argv)
    if args.count is not None and args.count <= 0:
        ap.error("--count doit etre superieur a 0")
    if args.duration < 0:
        ap.error("--duration doit etre >= 0")
    if args.mode == "replay" and args.count is not None:
        ap.error("--count n'a pas de sens en mode replay (tout le fichier est rejoue)")
    if args.count is not None and args.duration:
        ap.error("--count (fini) et --duration (continu) s'excluent")

    replay_events = None
    if args.mode == "replay":
        try:
            replay_events = read_replay(args.file)   # lecture AVANT de toucher Kafka : echec rapide
        except (OSError, ValueError) as exc:
            print("ERREUR : %s" % exc, file=sys.stderr, flush=True)
            return 1

    signal.signal(signal.SIGINT, _raise_keyboard_interrupt)
    if hasattr(signal, "SIGTERM"):
        signal.signal(signal.SIGTERM, _raise_keyboard_interrupt)  # docker stop

    run_id = uuid.uuid4().hex[:8]  # identifiants neufs a chaque execution live
    producer = build_producer(args.bootstrap)
    try:
        partitions = check_topic(producer, args.topic)
    except Exception as exc:  # broker arrete, mauvaise adresse, topic absent
        print("ERREUR : %s (bootstrap=%s)" % (exc, args.bootstrap), file=sys.stderr, flush=True)
        return 2
    print("Broker OK : topic=%s partitions=%d bootstrap=%s mode=%s run_id=%s"
          % (args.topic, partitions, args.bootstrap, args.mode, run_id), flush=True)

    finite = args.mode == "replay" or args.count is not None
    publisher = Publisher(producer, args.topic, log_acks=finite and (args.count or len(replay_events)) <= 100)
    expected = None   # nombre d'evenements attendus en mode fini
    interrupted = False
    try:
        if args.mode == "replay":
            expected = len(replay_events)
            for event in replay_events:
                publisher.publish(event)
        elif args.count is not None:
            expected = args.count
            send_count(publisher, args.count, args.seed, run_id, past_start(args.count), args.mode)
        else:
            print("Mode continu (%s) : Ctrl+C pour arreter." % args.mode, flush=True)
            run_continuous(publisher, args.mode, args.seed, run_id, args.duration,
                           now_fn=utc_now, sleep_fn=time.sleep, report_every=args.report_every)
    except KeyboardInterrupt:
        interrupted = True
        print("Interruption demandee : flush en cours...", flush=True)
    except RuntimeError as exc:
        print("ERREUR : %s" % exc, file=sys.stderr, flush=True)
    finally:
        publisher.flush()
    print(publisher.stats_line(), flush=True)
    print("Termine : " + publisher.summary(), flush=True)
    if interrupted:
        return 130
    # Succes seulement si TOUT ce qui devait partir est parti ET acquitte par le broker.
    if expected is not None and publisher.sent != expected:
        return 1
    return 0 if publisher.ok() else 1


if __name__ == "__main__":
    raise SystemExit(main())