import argparse
import json
import os
import signal
import sys
import uuid
from datetime import datetime, timedelta, timezone
from pathlib import Path

# Permet `python /workspace/ingestion/producer.py` sans PYTHONPATH.
ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from ingestion import generator  # noqa: E402
from shared.contract import TOPIC  # noqa: E402

MAX_BUFFER_RETRIES = 20      # BufferError : 20 x poll(0.5 s) = 10 s maximum, jamais infini
FLUSH_TIMEOUT_S = 45         # > delivery.timeout.ms (30 s) pour laisser les callbacks d'echec arriver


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
        self.producer.poll(0)  # declenche les callbacks disponibles

    def flush(self, timeout=FLUSH_TIMEOUT_S):
        self.remaining = self.producer.flush(timeout)
        return self.remaining

    def ok(self):
        return self.remaining == 0 and self.failed == 0 and self.acked == self.sent

    def summary(self):
        return "envoyes=%d acquittes=%d echecs=%d restants=%d" % (self.sent, self.acked, self.failed, self.remaining)


def send_count(publisher, count, seed, run_id, start):
    """Envoie exactement `count` evenements valides (mode normal) a partir de la minute `start`."""
    sent, minute = 0, start
    while sent < count:
        for event in generator.generate_minute(minute, seed, "normal", run_id):
            publisher.publish(event)
            sent += 1
            if sent == count:
                return sent
        minute += timedelta(minutes=1)
    return sent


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
    ap = argparse.ArgumentParser(description="IL-01 M1 : producteur Kafka (segment 2, mode fini)")
    ap.add_argument("--count", type=int, required=True, help="nombre d'evenements valides a envoyer")
    ap.add_argument("--seed", type=int, default=42, help="graine du generateur")
    ap.add_argument("--bootstrap", default=os.getenv("KAFKA_BOOTSTRAP", "localhost:9092"))
    ap.add_argument("--topic", default=TOPIC)
    args = ap.parse_args(argv)
    if args.count <= 0:
        ap.error("--count doit etre superieur a 0")

    signal.signal(signal.SIGINT, _raise_keyboard_interrupt)
    if hasattr(signal, "SIGTERM"):
        signal.signal(signal.SIGTERM, _raise_keyboard_interrupt)  # docker stop

    run_id = uuid.uuid4().hex[:8]  # identifiants neufs a chaque execution live
    start = past_start(args.count)  # aucun horodatage dans le futur
    producer = build_producer(args.bootstrap)
    try:
        partitions = check_topic(producer, args.topic)
    except Exception as exc:  # broker arrete, mauvaise adresse, topic absent
        print("ERREUR : %s (bootstrap=%s)" % (exc, args.bootstrap), file=sys.stderr, flush=True)
        return 2
    print("Broker OK : topic=%s partitions=%d bootstrap=%s run_id=%s" % (args.topic, partitions, args.bootstrap, run_id), flush=True)

    publisher = Publisher(producer, args.topic, log_acks=args.count <= 100)
    interrupted = False
    try:
        send_count(publisher, args.count, args.seed, run_id, start)
    except KeyboardInterrupt:
        interrupted = True
        print("Interruption demandee : flush en cours...", flush=True)
    except RuntimeError as exc:
        print("ERREUR : %s" % exc, file=sys.stderr, flush=True)
    finally:
        publisher.flush()
    print("Termine : " + publisher.summary(), flush=True)
    if interrupted:
        return 130
    # Succes seulement si TOUS les evenements demandes ont ete envoyes ET acquittes par le broker.
    return 0 if publisher.ok() and publisher.sent == args.count else 1


if __name__ == "__main__":
    raise SystemExit(main())
