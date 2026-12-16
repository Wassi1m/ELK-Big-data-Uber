"""
Simulateur temps reel de taxis et clients (style Uber / Bolt) sur Tunis.

Topics Kafka produits :
  - taxi-locations  : position + statut de chaque taxi (1 message / taxi / tick)
  - client-requests : demandes de course (a chaque changement d'etat ;
                      les demandes en attente sont republiees a chaque tick)
  - trips           : fiche de course finale (terminee ou annulee) : tarif,
                      majoration, attente, duree, paiement, note du chauffeur

Topic Kafka consomme :
  - sim-control     : commandes de pilotage envoyees par le centre de controle
                      (webapp/app.py) ou par un script :
        {"cmd": "set_spawn", "value": 0.8}
        {"cmd": "add_taxis", "value": 10}         / {"cmd": "remove_taxis", "value": 5}
        {"cmd": "event", "zone": "Lac", "factor": 3, "duration_s": 120}
        {"cmd": "request", "request_id": "...", "client_id": "...",
         "pickup_zone": "Lac", "dropoff_zone": "Bardo"}
        {"cmd": "set_rebalance", "value": true}   / {"cmd": "set_rush", "value": true}
        {"cmd": "pause"} / {"cmd": "resume"}

Toutes les durees metier (attente, approche, course) sont exprimees en temps
simule : 1 seconde reelle = --speedup secondes simulees.
"""
import argparse
import json
import math
import random
import time
import uuid
from datetime import datetime, timezone

ZONES = {
    "Centre-ville": (36.8008, 10.1800),
    "Lac": (36.8380, 10.2400),
    "La Marsa": (36.8780, 10.3250),
    "Ariana": (36.8625, 10.1956),
    "Bardo": (36.8092, 10.1340),
    "Ben Arous": (36.7530, 10.2280),
}
ZONE_WEIGHTS = {"Centre-ville": 35, "Lac": 25, "La Marsa": 15, "Ariana": 10, "Bardo": 8, "Ben Arous": 7}
FIRST_NAMES = ["Ali", "Sami", "Mehdi", "Yassine", "Karim", "Omar", "Amine", "Nizar", "Hedi", "Walid",
               "Fares", "Anis", "Bilel", "Slim", "Moez"]
MAX_WAIT_S = 90            # temps reel : un client annule apres 90 s sans taxi
SURGE_MAX = 2.5            # majoration maximale
PAYMENTS = {"especes": 60, "carte": 25, "wallet": 15}
# Tarif (hypothese VTC Tunis, en dinars) : prise en charge + km, minimum de course
FARE_BASE, FARE_PER_KM, FARE_MIN = 2.0, 0.8, 4.0
# Profil horaire de la demande (multiplicateur selon l'heure locale)
HOUR_PROFILE = [0.3, 0.2, 0.15, 0.15, 0.2, 0.4, 0.8, 1.6, 1.8, 1.2, 1.0, 1.0,
                1.2, 1.1, 1.0, 1.0, 1.3, 1.8, 1.9, 1.5, 1.2, 1.0, 0.8, 0.5]


def now_iso():
    return datetime.now(timezone.utc).isoformat()


def random_point(zone=None, weights=None):
    if zone is None:
        w = weights or ZONE_WEIGHTS
        zone = random.choices(list(w), weights=list(w.values()))[0]
    lat, lon = ZONES[zone]
    return lat + random.gauss(0, 0.008), lon + random.gauss(0, 0.008)


def zone_of(lat, lon):
    return min(ZONES, key=lambda z: (ZONES[z][0] - lat) ** 2 + (ZONES[z][1] - lon) ** 2)


def distance_km(lat1, lon1, lat2, lon2):
    r = 6371
    p1, p2 = math.radians(lat1), math.radians(lat2)
    dp, dl = p2 - p1, math.radians(lon2 - lon1)
    a = math.sin(dp / 2) ** 2 + math.cos(p1) * math.cos(p2) * math.sin(dl / 2) ** 2
    return 2 * r * math.asin(math.sqrt(a))


def move_towards(obj, target, speed_kmh, tick_s):
    """Deplace obj vers target. Retourne True si arrive."""
    step = speed_kmh * tick_s / 3600
    dist = distance_km(obj["lat"], obj["lon"], *target)
    if dist <= step:
        obj["lat"], obj["lon"] = target
        return True
    f = step / dist
    obj["lat"] += (target[0] - obj["lat"]) * f
    obj["lon"] += (target[1] - obj["lon"]) * f
    return False


def fare_for(km, surge):
    return round(max(FARE_MIN, FARE_BASE + FARE_PER_KM * km) * surge, 3)


class Simulation:
    """Etat de la flotte et des demandes. step() renvoie les messages a publier."""

    def __init__(self, taxis=40, spawn=0.4, tick=1.0, speedup=10.0, rebalance=False, rush=False,
                 resend_all=False, clock=time.time):
        self.spawn, self.tick, self.speedup = spawn, tick, speedup
        self.rebalance, self.rush, self.resend_all = rebalance, rush, resend_all
        self.clock = clock
        self.paused = False
        self.taxis = []
        self.next_taxi = 1
        self.clients = {}
        self.events = {}          # zone -> (facteur, fin en temps reel)
        self.pending = []         # demandes injectees par le centre de controle
        self.surge = {z: 1.0 for z in ZONES}
        self.totals = {"trips_completed": 0, "trips_cancelled": 0, "revenue_tnd": 0.0}
        self.add_taxis(taxis)

    # ------------------------------------------------------------ flotte
    def add_taxis(self, n):
        for _ in range(int(n)):
            lat, lon = random_point()
            self.taxis.append({
                "taxi_id": f"TX-{self.next_taxi:03d}",
                "driver": random.choice(FIRST_NAMES),
                "lat": lat, "lon": lon,
                "status": "available",          # available | to_pickup | on_trip
                "speed_kmh": random.uniform(25, 45),
                "target": random_point(),
                "request_id": None,
                "rating_base": random.uniform(4.0, 4.95),
                "trips_done": 0, "earnings_tnd": 0.0,
            })
            self.next_taxi += 1

    def remove_taxis(self, n):
        """Retire des taxis libres (jamais un taxi en course)."""
        free = [t for t in self.taxis if t["status"] == "available"]
        for t in free[:int(n)]:
            self.taxis.remove(t)

    # ------------------------------------------------------------ pilotage
    def apply_command(self, c):
        cmd = c.get("cmd")
        if cmd == "set_spawn":
            self.spawn = max(0.0, min(5.0, float(c["value"])))
        elif cmd == "add_taxis":
            self.add_taxis(max(0, min(500, int(c["value"]))))
        elif cmd == "remove_taxis":
            self.remove_taxis(max(0, int(c["value"])))
        elif cmd == "event" and c.get("zone") in ZONES:
            self.events[c["zone"]] = (max(1.0, float(c.get("factor", 3))),
                                      self.clock() + float(c.get("duration_s", 120)))
        elif cmd == "request":
            self.pending.append(c)
        elif cmd == "set_rebalance":
            self.rebalance = bool(c["value"])
        elif cmd == "set_rush":
            self.rush = bool(c["value"])
        elif cmd == "pause":
            self.paused = True
        elif cmd == "resume":
            self.paused = False
        else:
            return False
        return True

    def status(self):
        counts = {s: sum(t["status"] == s for t in self.taxis) for s in ("available", "to_pickup", "on_trip")}
        return {
            "taxis": len(self.taxis), "taxis_by_status": counts,
            "clients_waiting": sum(c["status"] == "waiting" for c in self.clients.values()),
            "spawn": self.spawn, "rebalance": self.rebalance, "rush": self.rush, "paused": self.paused,
            "events": {z: {"factor": f, "remaining_s": round(e - self.clock())} for z, (f, e) in self.events.items()},
            "surge": dict(self.surge), **{k: round(v, 3) for k, v in self.totals.items()},
            "timestamp": now_iso(),
        }

    # ------------------------------------------------------------ demande
    def zone_weights(self):
        w = dict(ZONE_WEIGHTS)
        now = self.clock()
        for z, (f, end) in list(self.events.items()):
            if now > end:
                del self.events[z]
            else:
                w[z] *= f
        return w

    def spawn_rate(self):
        rate = self.spawn
        if self.rush:
            rate *= HOUR_PROFILE[datetime.now().hour]
        # chaque evenement actif ajoute de la demande dans sa zone
        rate *= sum(self.zone_weights().values()) / sum(ZONE_WEIGHTS.values())
        return rate

    def update_surge(self):
        """Majoration par zone : rapport demande / offre locale."""
        for z in ZONES:
            waiting = sum(1 for c in self.clients.values() if c["status"] == "waiting" and c["zone"] == z)
            free = sum(1 for t in self.taxis if t["status"] == "available" and zone_of(t["lat"], t["lon"]) == z)
            ratio = waiting / max(free, 1)
            self.surge[z] = round(min(SURGE_MAX, max(1.0, 1 + 0.15 * (ratio - 1))), 2)

    def make_client(self, pickup=None, dropoff=None, request_id=None, client_id=None, source="simulateur"):
        pickup = pickup or random_point(weights=self.zone_weights())
        dropoff = dropoff or random_point()
        zone = zone_of(*pickup)
        km = distance_km(*pickup, *dropoff)
        surge = self.surge.get(zone, 1.0)
        return {
            "request_id": request_id or str(uuid.uuid4())[:8],
            "client_id": client_id or f"CL-{random.randint(1, 9999):04d}",
            "pickup": pickup, "dropoff": dropoff,
            "lat": pickup[0], "lon": pickup[1],
            "zone": zone, "dropoff_zone": zone_of(*dropoff),
            "status": "waiting",            # waiting | assigned | picked_up | completed | cancelled
            "taxi_id": None, "trip_km": round(km, 2),
            "surge": surge, "fare_tnd": fare_for(km, surge),
            "payment": random.choices(list(PAYMENTS), weights=list(PAYMENTS.values()))[0],
            "source": source,
            "created": self.clock(), "assigned_at": None, "picked_at": None,
            "dirty": True,
        }

    def sim_minutes(self, real_seconds):
        return round(real_seconds * self.speedup / 60, 2)

    # ------------------------------------------------------------ evenements
    def taxi_event(self, t):
        return {
            "taxi_id": t["taxi_id"], "driver": t["driver"],
            "lat": round(t["lat"], 6), "lon": round(t["lon"], 6),
            "status": t["status"], "speed_kmh": round(t["speed_kmh"], 1),
            "zone": zone_of(t["lat"], t["lon"]),
            "request_id": t["request_id"],
            "trips_done": t["trips_done"], "earnings_tnd": round(t["earnings_tnd"], 3),
            "timestamp": now_iso(),
        }

    def client_event(self, c):
        ev = {
            "request_id": c["request_id"], "client_id": c["client_id"],
            "lat": round(c["lat"], 6), "lon": round(c["lon"], 6),
            "pickup_lat": round(c["pickup"][0], 6), "pickup_lon": round(c["pickup"][1], 6),
            "dropoff_lat": round(c["dropoff"][0], 6), "dropoff_lon": round(c["dropoff"][1], 6),
            "status": c["status"], "taxi_id": c["taxi_id"],
            "zone": c["zone"], "dropoff_zone": c["dropoff_zone"],
            "trip_km": c["trip_km"], "surge": c["surge"], "fare_tnd": c["fare_tnd"],
            "source": c["source"],
            "wait_min": self.sim_minutes(self.clock() - c["created"]),
            "timestamp": now_iso(),
        }
        if c["status"] == "assigned":
            t = next((x for x in self.taxis if x["taxi_id"] == c["taxi_id"]), None)
            if t:
                eta_h = distance_km(t["lat"], t["lon"], *c["pickup"]) / t["speed_kmh"]
                ev["eta_min"] = round(eta_h * 60, 1)
        return ev

    def trip_event(self, c, t=None):
        done = c["status"] == "completed"
        now = self.clock()
        wait_end = c["picked_at"] if c["picked_at"] else now
        rating = None
        if done and t:
            rating = round(min(5.0, max(1.0, random.gauss(t["rating_base"], 0.4))), 1)
        return {
            "request_id": c["request_id"], "client_id": c["client_id"],
            "taxi_id": c["taxi_id"], "driver": t["driver"] if t else None,
            "status": c["status"], "cancelled": 0 if done else 1,
            "zone": c["zone"], "pickup_zone": c["zone"], "dropoff_zone": c["dropoff_zone"],
            "pickup_lat": round(c["pickup"][0], 6), "pickup_lon": round(c["pickup"][1], 6),
            "dropoff_lat": round(c["dropoff"][0], 6), "dropoff_lon": round(c["dropoff"][1], 6),
            "trip_km": c["trip_km"] if done else 0.0,
            "surge": c["surge"], "fare_tnd": c["fare_tnd"] if done else 0.0,
            "payment": c["payment"] if done else None,
            "rating": rating, "source": c["source"],
            "wait_min": self.sim_minutes(wait_end - c["created"]),
            "pickup_eta_min": self.sim_minutes(c["picked_at"] - c["assigned_at"]) if c["picked_at"] and c["assigned_at"] else None,
            "duration_min": self.sim_minutes(now - c["picked_at"]) if done and c["picked_at"] else None,
            "hour": datetime.now().hour,
            "timestamp": now_iso(),
        }

    # ------------------------------------------------------------ boucle
    def step(self):
        """Avance d'un tick. Renvoie [(topic, cle, message), ...]."""
        out = []
        if self.paused:
            for t in self.taxis:
                out.append(("taxi-locations", t["taxi_id"], self.taxi_event(t)))
            return out
        sim_tick = self.tick * self.speedup
        now = self.clock()
        self.update_surge()

        # 1. Nouveaux clients : processus de Poisson approche (plusieurs par tick possibles)
        rate = self.spawn_rate()
        n_new = int(rate) + (1 if random.random() < rate - int(rate) else 0)
        for _ in range(n_new):
            c = self.make_client()
            self.clients[c["request_id"]] = c
        for p in self.pending:     # reservations du centre de controle
            pz = p.get("pickup_zone") if p.get("pickup_zone") in ZONES else None
            dz = p.get("dropoff_zone") if p.get("dropoff_zone") in ZONES else None
            pickup = (p["pickup_lat"], p["pickup_lon"]) if "pickup_lat" in p else random_point(pz)
            dropoff = (p["dropoff_lat"], p["dropoff_lon"]) if "dropoff_lat" in p else random_point(dz)
            c = self.make_client(pickup, dropoff, p.get("request_id"), p.get("client_id"), source="reservation")
            self.clients[c["request_id"]] = c
        self.pending = []

        # 2. Dispatch : taxi disponible le plus proche (demandes les plus anciennes d'abord)
        free = [t for t in self.taxis if t["status"] == "available"]
        for c in sorted(self.clients.values(), key=lambda x: x["created"]):
            if c["status"] != "waiting" or not free:
                continue
            t = min(free, key=lambda x: distance_km(x["lat"], x["lon"], *c["pickup"]))
            free.remove(t)
            t.update(status="to_pickup", target=c["pickup"], request_id=c["request_id"])
            c.update(status="assigned", taxi_id=t["taxi_id"], assigned_at=now, dirty=True)

        # 3. Deplacement des taxis
        finished = []
        for t in self.taxis:
            arrived = move_towards(t, t["target"], t["speed_kmh"], sim_tick)
            c = self.clients.get(t["request_id"])
            if t["status"] == "available" and arrived:
                t["target"] = self.idle_target()
            elif t["status"] == "to_pickup" and arrived and c:
                t.update(status="on_trip", target=c["dropoff"])
                c.update(status="picked_up", picked_at=now, dirty=True)
            elif t["status"] == "on_trip":
                if c:
                    c["lat"], c["lon"] = t["lat"], t["lon"]
                if arrived:
                    if c:
                        c.update(status="completed", dirty=True)
                        t["trips_done"] += 1
                        t["earnings_tnd"] += c["fare_tnd"]
                        self.totals["trips_completed"] += 1
                        self.totals["revenue_tnd"] += c["fare_tnd"]
                        finished.append((c, t))
                    t.update(status="available", request_id=None, target=self.idle_target())

        # 4. Annulations
        for c in self.clients.values():
            if c["status"] == "waiting" and now - c["created"] > MAX_WAIT_S:
                c.update(status="cancelled", dirty=True)
                self.totals["trips_cancelled"] += 1
                finished.append((c, None))

        # 5. Messages
        for t in self.taxis:
            out.append(("taxi-locations", t["taxi_id"], self.taxi_event(t)))
        for rid, c in list(self.clients.items()):
            if c["dirty"] or c["status"] == "waiting" or self.resend_all:
                out.append(("client-requests", rid, self.client_event(c)))
                c["dirty"] = False
            if c["status"] in ("completed", "cancelled"):
                del self.clients[rid]
        for c, t in finished:
            out.append(("trips", c["request_id"], self.trip_event(c, t)))
        return out

    def idle_target(self):
        """Cible d'un taxi libre : zone la plus en tension si le repositionnement est actif."""
        if self.rebalance and random.random() < 0.7:
            tension = {}
            for c in self.clients.values():
                if c["status"] == "waiting":
                    tension[c["zone"]] = tension.get(c["zone"], 0) + 1
            if tension:
                return random_point(max(tension, key=tension.get))
        return random_point()


def control_consumer(bootstrap):
    from kafka import KafkaConsumer
    try:
        return KafkaConsumer("sim-control", bootstrap_servers=bootstrap, auto_offset_reset="latest",
                             enable_auto_commit=False, value_deserializer=lambda b: json.loads(b.decode()))
    except Exception as e:  # le simulateur fonctionne aussi sans pilotage
        print(f"Pilotage indisponible ({e}) : le simulateur continue sans sim-control")
        return None


def main():
    ap = argparse.ArgumentParser(description="Simulateur Uber Tunis -> Kafka")
    ap.add_argument("--bootstrap", default="localhost:9092")
    ap.add_argument("--taxis", type=int, default=40)
    ap.add_argument("--spawn", type=float, default=0.4, help="nombre moyen de nouveaux clients par tick")
    ap.add_argument("--tick", type=float, default=1.0, help="secondes entre deux envois (cadence fixe)")
    ap.add_argument("--speedup", type=float, default=10.0, help="acceleration du temps simule")
    ap.add_argument("--rebalance", action="store_true", help="repositionner les taxis libres vers les zones en tension")
    ap.add_argument("--rush", action="store_true", help="appliquer le profil horaire de la demande (heures de pointe)")
    ap.add_argument("--resend-all", action="store_true", help="republier toutes les demandes actives a chaque tick")
    args = ap.parse_args()

    from kafka import KafkaProducer
    producer = KafkaProducer(
        bootstrap_servers=args.bootstrap,
        value_serializer=lambda v: json.dumps(v).encode(),
        key_serializer=lambda k: k.encode(),
    )
    control = control_consumer(args.bootstrap)
    sim = Simulation(args.taxis, args.spawn, args.tick, args.speedup, args.rebalance, args.rush, args.resend_all)
    print(f"Simulation : {args.taxis} taxis -> Kafka {args.bootstrap} (Ctrl+C pour arreter)", flush=True)

    next_tick = time.monotonic()
    last_status = 0.0
    while True:
        # Commandes de pilotage
        if control:
            for msgs in control.poll(timeout_ms=0).values():
                for m in msgs:
                    ok = sim.apply_command(m.value if isinstance(m.value, dict) else {})
                    print(f"commande {'appliquee' if ok else 'ignoree'} : {m.value}", flush=True)

        for topic, key, value in sim.step():
            producer.send(topic, key=key, value=value)
        if time.monotonic() - last_status >= 5:
            producer.send("sim-status", key="simulator", value=sim.status())
            last_status = time.monotonic()
        producer.flush()

        st = sim.status()
        print(f"{datetime.now():%H:%M:%S} taxis={st['taxis_by_status']} clients_en_attente={st['clients_waiting']} "
              f"courses={st['trips_completed']} annulees={st['trips_cancelled']} CA={st['revenue_tnd']:.1f} TND",
              flush=True)
        # Cadence fixe : on compense le temps de calcul et d'envoi
        next_tick += args.tick
        time.sleep(max(0.0, next_tick - time.monotonic()))
        if time.monotonic() - next_tick > 5 * args.tick:   # retard important : on recale
            next_tick = time.monotonic()


if __name__ == "__main__":
    main()
