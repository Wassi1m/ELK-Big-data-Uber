#!/usr/bin/env python3
"""Génère les diagrammes SVG du rapport (style sobre, cohérent avec les figures d'origine)."""
import os
from xml.sax.saxutils import escape

OUT = os.path.join(os.path.dirname(os.path.abspath(__file__)), "img")
os.makedirs(OUT, exist_ok=True)

FONT = "Liberation Sans, DejaVu Sans, sans-serif"
INK, MUTE, LINE = "#16181d", "#5b5f66", "#BDBAB0"
HL_FILL, HL_STROKE = "#E7F0FB", "#2F74D0"
NAVY = "#1F3864"


class SVG:
    def __init__(self, w, h, title=None):
        self.w, self.h, self.el = w, h, []
        if title:
            self.text(24, 34, title, 19, bold=True, anchor="start")

    def add(self, s):
        self.el.append(s)

    def text(self, x, y, s, size=14, bold=False, color=INK, anchor="middle", italic=False):
        fw = "bold" if bold else "normal"
        fs = "italic" if italic else "normal"
        self.add(f'<text x="{x}" y="{y}" font-family="{FONT}" font-size="{size}" font-weight="{fw}" '
                 f'font-style="{fs}" fill="{color}" text-anchor="{anchor}">{escape(s)}</text>')

    def box(self, x, y, w, h, title, sub=None, hl=False, fill="#fff", stroke=LINE, rx=9, tsize=15, ssize=13, sw=1.6):
        if hl:
            fill, stroke, sw = HL_FILL, HL_STROKE, 2.4
        self.add(f'<rect x="{x}" y="{y}" width="{w}" height="{h}" rx="{rx}" fill="{fill}" stroke="{stroke}" stroke-width="{sw}"/>')
        lines = sub.split("\n") if sub else []
        total = tsize + len(lines) * (ssize + 4)
        ty = y + h / 2 - total / 2 + tsize * 0.85
        if title:
            self.text(x + w / 2, ty, title, tsize, bold=True)
        for i, l in enumerate(lines):
            self.text(x + w / 2, ty + (i + 1) * (ssize + 4) + 1, l, ssize, color=MUTE)

    def arrow(self, x1, y1, x2, y2, dashed=False, color="#9C9A92", label=None, lx=None, ly=None, head=True, sw=1.6, lsize=12, lcolor=MUTE):
        d = ' stroke-dasharray="5,4"' if dashed else ""
        m = ' marker-end="url(#ah)"' if head else ""
        self.add(f'<line x1="{x1}" y1="{y1}" x2="{x2}" y2="{y2}" stroke="{color}" stroke-width="{sw}"{d}{m}/>')
        if label:
            self.text(lx if lx is not None else (x1 + x2) / 2, ly if ly is not None else (y1 + y2) / 2 - 6, label, lsize, color=lcolor)

    def path(self, d, dashed=False, color="#9C9A92", head=True, sw=1.6):
        da = ' stroke-dasharray="5,4"' if dashed else ""
        m = ' marker-end="url(#ah)"' if head else ""
        self.add(f'<path d="{d}" fill="none" stroke="{color}" stroke-width="{sw}"{da}{m}/>')

    def save(self, name):
        defs = ('<defs><marker id="ah" viewBox="0 0 10 10" refX="9" refY="5" markerWidth="8" markerHeight="8" orient="auto-start-reverse">'
                '<path d="M0,0 L10,5 L0,10 z" fill="#8F8D85"/></marker>'
                '<marker id="ahb" viewBox="0 0 10 10" refX="9" refY="5" markerWidth="8" markerHeight="8" orient="auto-start-reverse">'
                f'<path d="M0,0 L10,5 L0,10 z" fill="{INK}"/></marker>'
                '<marker id="aho" viewBox="0 0 10 10" refX="9" refY="5" markerWidth="9" markerHeight="9" orient="auto-start-reverse">'
                f'<path d="M0,0 L10,5 L0,10" fill="none" stroke="{INK}" stroke-width="1.3"/></marker></defs>')
        svg = (f'<svg xmlns="http://www.w3.org/2000/svg" width="{self.w}" height="{self.h}" viewBox="0 0 {self.w} {self.h}">'
               f'<rect width="100%" height="100%" fill="white"/>{defs}' + "".join(self.el) + "</svg>")
        with open(os.path.join(OUT, name), "w", encoding="utf-8") as f:
            f.write(svg)


# ------------------------------------------------------------------ 1. Pipeline (chapitre 1)
def pipeline():
    s = SVG(1340, 640, "Chaque position GPS traverse Kafka avant d'être indexée et affichée")
    y = 250
    s.box(40, y, 200, 120, "Simulateur", "positions GPS\net demandes")
    s.box(290, y, 210, 120, "Apache Kafka", "topics taxi-locations,\nclient-requests,\nzone-stats", hl=True)
    s.box(560, y, 190, 120, "Logstash", "JSON → geo_point\nroutage par topic")
    s.box(810, y, 220, 120, "Elasticsearch", "index -live,\n-history, zone-stats")
    s.box(1090, y, 210, 120, "Kibana", "carte et tableau\nde bord (5 s)")
    s.arrow(240, y + 60, 288, y + 60)
    s.arrow(500, y + 60, 558, y + 60)
    s.arrow(750, y + 60, 808, y + 60)
    s.arrow(1030, y + 60, 1088, y + 60)
    s.box(290, 80, 210, 92, "Kafka UI", "supervision")
    s.arrow(395, 172, 395, 248, dashed=True, head=False)
    s.box(40, 80, 200, 92, "Zookeeper", "coordination")
    s.path("M240,126 C280,126 300,200 340,248", dashed=True, head=False)
    # Spark streaming en boucle sur Kafka
    s.box(290, 450, 260, 104, "Spark Structured", "Streaming\nstats par zone / 30 s", hl=False)
    s.path("M360,370 L360,448")
    s.path("M470,448 L470,372")
    s.text(372, 415, "lit", 12, color=MUTE, anchor="start")
    s.text(482, 415, "écrit zone-stats", 12, color=MUTE, anchor="start")
    # Spark batch sur l'historique
    s.box(810, 450, 220, 104, "Spark (batch)", "analyse de\nl'historique")
    s.path("M920,370 L920,448")
    s.add(f'<rect x="40" y="586" width="1260" height="40" rx="9" fill="#EEEDE8" stroke="{LINE}" stroke-width="1.4"/>')
    s.text(670, 612, "Les 7 services tournent dans Docker Compose ; le simulateur s'exécute sur l'hôte", 15)
    s.save("fig_pipeline.svg")


# ------------------------------------------------------------------ 2. Architecture en couches
def layers():
    s = SVG(1340, 700, "Architecture logique : cinq couches découplées par Kafka")
    rows = [
        ("Source", "#F5F4EF", [("Simulateur Python", "40 taxis · 1 msg/s/taxi\ndemandes clients (p = 0,4)")]),
        ("Ingestion", HL_FILL, [("Apache Kafka", "taxi-locations · client-requests\nclé = taxi_id / request_id"), ("Zookeeper", "métadonnées du broker"), ("Kafka UI", "supervision des topics")]),
        ("Traitement", "#F5F4EF", [("Logstash", "désérialisation JSON,\nconstruction des geo_point"), ("Spark Structured Streaming", "fenêtres de 30 s par zone\n→ topic zone-stats"), ("Spark batch", "analyse de l'historique")]),
        ("Stockage", "#F5F4EF", [("Elasticsearch", "5 index : -live (upsert), -history (append),\nzone-stats · template uber-geo")]),
        ("Restitution", "#F5F4EF", [("Kibana", "carte temps réel · 13 panneaux\nrafraîchissement 5 s")]),
    ]
    y0, rh, gap = 64, 112, 14
    for i, (name, bg, comps) in enumerate(rows):
        y = y0 + i * (rh + gap)
        s.add(f'<rect x="24" y="{y}" width="1292" height="{rh}" rx="10" fill="{bg}" stroke="{LINE}" stroke-width="1.2"/>')
        s.text(110, y + rh / 2 + 6, name, 16, bold=True, color=NAVY)
        n = len(comps)
        x0, x1 = 210, 1296
        w = (x1 - x0 - (n - 1) * 20) / n
        for j, (t, sub) in enumerate(comps):
            s.box(x0 + j * (w + 20), y + 12, w, rh - 24, t, sub, tsize=15, ssize=12.5)
    for i in range(len(rows) - 1):
        y = y0 + i * (rh + gap)
        s.arrow(196, y + rh / 2 + 10, 196, y + rh + gap + rh / 2 - 10, color="#7B90B8", sw=2)
    s.save("fig_layers.svg")


# ------------------------------------------------------------------ 3. Déploiement Docker
def deployment():
    s = SVG(1340, 760, "Déploiement : un hôte Ubuntu, sept conteneurs, un réseau Docker")
    s.add(f'<rect x="20" y="56" width="1300" height="690" rx="12" fill="#FAFAF8" stroke="{LINE}" stroke-width="1.6"/>')
    s.text(40, 84, "Hôte : Ubuntu 24.04 · Intel Core i7-1355U (12 threads) · 15 Go RAM", 14, bold=True, anchor="start")
    s.box(40, 150, 250, 120, "simulator.py", "Python 3.12 + kafka-python\n(venv sur l'hôte)")
    s.box(40, 380, 250, 150, "Navigateur", "Kibana :5601\nKafka UI :8085\nJupyter :8888\nSpark UI :4040")
    s.add(f'<rect x="330" y="100" width="970" height="630" rx="12" fill="#FFFFFF" stroke="{HL_STROKE}" stroke-width="1.8" stroke-dasharray="7,5"/>')
    s.text(1290, 718, "Réseau Docker « ubber_default » (docker compose up -d)", 14, bold=True, color=HL_STROKE, anchor="end")
    s.box(360, 150, 280, 120, "kafka", "cp-kafka 7.6.1\nINTERNAL kafka:29092\nEXTERNAL localhost:9092", hl=True, tsize=15, ssize=12.5)
    s.box(680, 150, 280, 120, "zookeeper", "cp-zookeeper 7.6.1\n:2181", tsize=15, ssize=12.5)
    s.box(1000, 150, 280, 120, "kafka-ui", "provectuslabs/kafka-ui\n:8085 → 8080", tsize=15, ssize=12.5)
    s.box(360, 380, 280, 120, "logstash", "logstash 8.15.0\nheap 512 Mo", tsize=15, ssize=12.5)
    s.box(680, 380, 280, 120, "elasticsearch", "8.15.0 · single-node\nheap 1 Go · sécurité off", tsize=15, ssize=12.5)
    s.box(1000, 380, 280, 120, "kibana", "kibana 8.15.0\n:5601", tsize=15, ssize=12.5)
    s.box(680, 570, 280, 110, "pyspark-jupyter", "jupyter/pyspark-notebook\n:8888 · Spark UI :4040", tsize=15, ssize=12.5)
    s.add(f'<path d="M1030,580 h220 v74 h-220 z" fill="#EEEDE8" stroke="{LINE}" stroke-width="1.4"/>')
    s.text(1140, 611, "volume es-data", 14, bold=True)
    s.text(1140, 633, "données persistantes", 12, color=MUTE)
    s.arrow(290, 210, 358, 210, label="produce", lx=324, ly=200)
    s.text(324, 232, ":9092", 11.5, color=MUTE)
    s.arrow(642, 210, 678, 210, head=False, color=INK)
    s.text(660, 200, "", 11)
    s.path("M1140,150 C1140,118 500,118 500,148", dashed=True)
    s.text(820, 116, "supervision (kafka:29092)", 12, color=MUTE)
    s.arrow(500, 272, 500, 378, label="", )
    s.text(510, 330, "consume", 12, color=MUTE, anchor="start")
    s.text(510, 346, "kafka:29092", 12, color=MUTE, anchor="start")
    s.arrow(640, 440, 678, 440)
    s.arrow(1000, 440, 962, 440)
    s.path("M680,625 H345 V250 H358")
    s.text(512, 600, "lit / écrit (kafka:29092)", 12, color=MUTE)
    s.path("M900,500 C930,540 1000,600 1028,612", dashed=True, head=False)
    s.save("fig_deploy.svg")


# ------------------------------------------------------------------ 4. Diagramme de classes
def classes():
    s = SVG(1340, 700, None)

    def cls(x, y, w, name, attrs, ops, stereo=None):
        lh = 22
        h1 = 40 if not stereo else 56
        h2 = lh * len(attrs) + 12
        h3 = lh * len(ops) + 12 if ops else 14
        s.add(f'<rect x="{x}" y="{y}" width="{w}" height="{h1+h2+h3}" fill="#fff" stroke="{INK}" stroke-width="1.4"/>')
        s.add(f'<rect x="{x}" y="{y}" width="{w}" height="{h1}" fill="{HL_FILL}" stroke="{INK}" stroke-width="1.4"/>')
        if stereo:
            s.text(x + w / 2, y + 20, f"«{stereo}»", 12, color=MUTE)
            s.text(x + w / 2, y + 42, name, 15, bold=True)
        else:
            s.text(x + w / 2, y + 26, name, 15, bold=True)
        s.add(f'<line x1="{x}" y1="{y+h1+h2}" x2="{x+w}" y2="{y+h1+h2}" stroke="{INK}" stroke-width="1.2"/>')
        for i, a in enumerate(attrs):
            s.text(x + 10, y + h1 + 22 + i * lh, a, 12.5, anchor="start")
        for i, o in enumerate(ops):
            s.text(x + 10, y + h1 + h2 + 22 + i * lh, o, 12.5, anchor="start")
        return h1 + h2 + h3

    cls(470, 20, 400, "Simulateur", ["- bootstrap : str = \"localhost:9092\"", "- nb_taxis : int = 40", "- spawn : float = 0.4",
                                       "- tick : float = 1.0 s", "- speedup : float = 10"],
        ["+ main()", "- dispatch()", "- deplacer_taxis()", "- annuler_demandes()", "- publier()"])
    cls(30, 360, 360, "Taxi", ["- taxi_id : str  (TX-001…)", "- driver : str", "- lat, lon : float", "- status : StatutTaxi",
                                "- speed_kmh : float [25 ; 45]", "- target : (lat, lon)", "- request_id : str"],
        ["+ taxi_event() : dict", "+ move_towards(cible) : bool"])
    cls(490, 360, 360, "DemandeClient", ["- request_id : str", "- client_id : str  (CL-xxxx)", "- pickup, dropoff : (lat, lon)",
                                         "- status : StatutDemande", "- taxi_id : str", "- created : float"],
        ["+ client_event() : dict", "+ trip_km() : float"])
    cls(950, 360, 360, "Zone", ["- nom : str", "- centre : (lat, lon)", "- poids : int  (35, 25, 15, 10, 8, 7)"],
        ["+ random_point(zone) : (lat, lon)", "+ zone_of(lat, lon) : Zone"])
    cls(950, 40, 340, "KafkaProducer", ["- value_serializer : JSON", "- key_serializer : UTF-8"],
        ["+ send(topic, key, value)", "+ flush()"], stereo="bibliothèque kafka-python")
    # associations
    s.add(f'<path d="M470,190 L210,190 L210,358" fill="none" stroke="{INK}" stroke-width="1.3"/>')
    s.add(f'<polygon points="470,190 458,184 446,190 458,196" fill="{INK}"/>')
    s.text(222, 350, "1..*", 13, anchor="start"); s.text(440, 182, "1", 13)
    s.add(f'<path d="M670,288 L670,358" fill="none" stroke="{INK}" stroke-width="1.3"/>')
    s.add(f'<polygon points="670,288 664,300 670,312 676,300" fill="{INK}"/>')
    s.text(682, 350, "0..*", 13, anchor="start"); s.text(682, 326, "clients en cours", 12, color=MUTE, anchor="start")
    s.add(f'<line x1="870" y1="120" x2="948" y2="120" stroke="{INK}" stroke-width="1.3" marker-end="url(#aho)"/>')
    s.text(909, 110, "utilise", 12, color=MUTE)
    s.add(f'<line x1="390" y1="470" x2="488" y2="470" stroke="{INK}" stroke-width="1.3" stroke-dasharray="5,4"/>')
    s.text(439, 460, "dessert", 12, color=MUTE); s.text(400, 490, "0..1", 12, anchor="start"); s.text(478, 490, "0..1", 12, anchor="end")
    s.add(f'<line x1="850" y1="440" x2="948" y2="440" stroke="{INK}" stroke-width="1.3" marker-end="url(#aho)"/>')
    s.text(899, 430, "située dans", 12, color=MUTE)
    s.path("M210,640 C210,690 1130,690 1130,560", color=INK, head=True, sw=1.2)
    s.text(670, 682, "position → zone la plus proche", 12, color=MUTE)
    s.save("fig_classes.svg")


# ------------------------------------------------------------------ 5. États
def state(name, title, states, trans, init, finals, w=1340, h=430):
    h = 320 if "taxi" in name else 430
    s = SVG(w, h, title)
    pos = {}
    for key, (x, y, label, hl) in states.items():
        pos[key] = (x, y)
        s.box(x - 95, y - 32, 190, 64, label, None, hl=hl, rx=30, tsize=15)
    ix, iy, tgt = init
    s.add(f'<circle cx="{ix}" cy="{iy}" r="10" fill="{INK}"/>')
    tx, ty = pos[tgt]
    s.arrow(ix + 10, iy, tx - 97, ty, color=INK)
    for fx, fy, src in finals:
        s.add(f'<circle cx="{fx}" cy="{fy}" r="13" fill="none" stroke="{INK}" stroke-width="1.6"/><circle cx="{fx}" cy="{fy}" r="8" fill="{INK}"/>')
    for t in trans:
        s.add(f'<path d="{t[0]}" fill="none" stroke="{INK}" stroke-width="1.4" marker-end="url(#ahb)"/>')
        s.text(t[1], t[2], t[3], 12.5, color=MUTE, anchor=t[4] if len(t) > 4 else "middle")
    s.save(name)


def states():
    state("fig_state_taxi.svg", "Cycle de vie d'un taxi (champ status)", {
        "a": (330, 230, "available", True), "p": (760, 230, "to_pickup", False), "o": (1100, 230, "on_trip", False)},
        [("M425,215 L663,215", 545, 205, "dispatch : demande la plus proche assignée"),
         ("M855,215 L1003,215", 930, 205, "arrivé au point de prise"),
         ("M1100,262 C1100,370 330,370 330,264", 715, 360, "arrivé à destination → course terminée (completed)"),
         ("M300,198 C260,110 400,110 360,198", 330, 112, "arrivé au point aléatoire → nouvelle cible")],
        (80, 230, "a"), [])
    state("fig_state_client.svg", "Cycle de vie d'une demande client (champ status)", {
        "w": (300, 170, "waiting", True), "a": (650, 170, "assigned", False), "p": (1000, 170, "picked_up", False),
        "c": (1000, 330, "completed", False), "x": (300, 330, "cancelled", False)},
        [("M395,170 L553,170", 474, 160, "taxi libre trouvé"),
         ("M745,170 L903,170", 824, 160, "taxi au point de prise"),
         ("M1000,202 L1000,296", 1012, 255, "arrivée à destination", "start"),
         ("M300,202 L300,296", 312, 255, "aucun taxi après 90 s", "start")],
        (70, 170, "w"), [(1200, 330, "c"), (100, 330, "x")])
    s = None


def finals_arrows():
    # ajoute les flèches vers les états finaux (post-traitement simple)
    p = os.path.join(OUT, "fig_state_client.svg")
    txt = open(p, encoding="utf-8").read()
    extra = (f'<line x1="1095" y1="330" x2="1185" y2="330" stroke="{INK}" stroke-width="1.4" marker-end="url(#ahb)"/>'
             f'<line x1="205" y1="330" x2="115" y2="330" stroke="{INK}" stroke-width="1.4" marker-end="url(#ahb)"/>'
             f'<text x="650" y="410" font-family="{FONT}" font-size="12.5" fill="{MUTE}" text-anchor="middle">'
             "Chaque changement d'état produit un message dans le topic client-requests ; l'état final retire la demande de la mémoire du simulateur."
             "</text></svg>")
    open(p, "w", encoding="utf-8").write(txt.replace("</svg>", extra))


# ------------------------------------------------------------------ 6. Séquences
def sequence(name, title, actors, msgs, h, notes=()):
    s = SVG(1340, h, title)
    n = len(actors)
    xs = [110 + i * (1120 / (n - 1)) for i in range(n)]
    for x, (a, hl) in zip(xs, actors):
        s.box(x - 95, 60, 190, 52, a, None, hl=hl, tsize=14)
        s.add(f'<line x1="{x}" y1="112" x2="{x}" y2="{h-20}" stroke="#A9A7A0" stroke-width="1.3" stroke-dasharray="6,5"/>')
    y = 150
    for m in msgs:
        kind = m[0]
        if kind == "loop":
            _, label, y0, y1 = m
            s.add(f'<rect x="30" y="{y0}" width="1280" height="{y1-y0}" fill="none" stroke="{NAVY}" stroke-width="1.2"/>')
            s.add(f'<path d="M30,{y0} h120 v20 l-10,10 h-110 z" fill="{HL_FILL}" stroke="{NAVY}" stroke-width="1.2"/>')
            s.text(36, y0 + 20, label, 12.5, bold=True, color=NAVY, anchor="start")
            continue
        _, a, b, label, yy, ret = m
        x1, x2 = xs[a], xs[b]
        if a == b:
            s.path(f"M{x1},{yy} h60 v26 h-58", color=INK, sw=1.3)
            s.text(x1 + 68, yy + 18, label, 12.5, anchor="start")
            continue
        dash = ' stroke-dasharray="6,4"' if ret else ""
        mk = "aho" if ret else "ahb"
        s.add(f'<line x1="{x1}" y1="{yy}" x2="{x2 - (6 if x2 > x1 else -6)}" y2="{yy}" stroke="{INK}" stroke-width="1.3"{dash} marker-end="url(#{mk})"/>')
        s.text((x1 + x2) / 2, yy - 7, label, 12.5)
    for (x, y, w, txt) in notes:
        s.add(f'<path d="M{x},{y} h{w-14} l14,14 v34 h-{w} z" fill="#FFF8DC" stroke="#C8B46A" stroke-width="1.1"/>')
        s.text(x + w / 2, y + 30, txt, 12, color=INK)
    s.save(name)


def sequences():
    sequence("fig_seq_position.svg", "Publication et indexation d'une position GPS",
             [("Simulateur", False), ("Kafka", True), ("Logstash", False), ("Elasticsearch", False), ("Kibana", False)],
             [("loop", "loop [chaque seconde]", 128, 560),
              ("m", 0, 0, "calcule la nouvelle position (move_towards)", 160, False),
              ("m", 0, 1, "send(taxi-locations, key=taxi_id, JSON)", 220, False),
              ("m", 0, 1, "flush()", 260, False),
              ("m", 2, 1, "poll() — groupe logstash-uber", 310, False),
              ("m", 1, 2, "lot de messages JSON", 345, True),
              ("m", 2, 2, "location = \"lat,lon\" ; @timestamp", 370, False),
              ("m", 2, 3, "index taxi-locations-history (ajout)", 430, False),
              ("m", 2, 3, "index taxi-locations-live (_id = taxi_id)", 470, False),
              ("m", 4, 3, "requête carte / agrégations (toutes les 5 s)", 520, False),
              ("m", 3, 4, "documents + agrégats", 550, True)],
             600, notes=[(1010, 380, 300, "refresh ES ≈ 1 s → document visible")])
    sequence("fig_seq_dispatch.svg", "Attribution d'une course au taxi libre le plus proche",
             [("Client (simulé)", False), ("Simulateur", True), ("Taxi le plus proche", False), ("Kafka", False)],
             [("m", 0, 1, "nouvelle demande (pickup, dropoff) — p = 0,4 par tick", 160, False),
              ("m", 1, 1, "free = taxis où status = available", 200, False),
              ("m", 1, 1, "t = argmin Haversine(taxi, pickup)", 250, False),
              ("m", 1, 2, "status = to_pickup ; target = pickup", 310, False),
              ("m", 1, 0, "status = assigned ; taxi_id = t", 350, True),
              ("m", 1, 3, "taxi-locations (to_pickup) + client-requests (assigned)", 400, False),
              ("m", 2, 1, "arrivé au pickup", 460, True),
              ("m", 1, 0, "status = picked_up", 500, True),
              ("m", 2, 1, "arrivé à destination", 550, True),
              ("m", 1, 0, "status = completed ; taxi → available", 590, True),
              ("m", 1, 3, "événements finaux publiés", 630, False)],
             670, notes=[(30, 410, 330, "sans taxi libre pendant 90 s → cancelled")])


# ------------------------------------------------------------------ 7. Fenêtres Spark
def windows():
    s = SVG(1340, 470, "Spark Structured Streaming : fenêtres fixes de 30 s et filigrane d'une minute")
    x0, x1, y = 90, 1270, 300
    s.arrow(x0, y, x1, y, color=INK)
    s.text(x1, y - 50 - 0, "", 1)
    s.text(x1 - 4, y + 50, "temps d'événement (champ timestamp)", 13, color=MUTE, anchor="end")
    seg = (x1 - x0 - 40) / 4
    labels = ["12:00:00", "12:00:30", "12:01:00", "12:01:30", "12:02:00"]
    for i in range(5):
        x = x0 + i * seg
        s.add(f'<line x1="{x}" y1="{y-8}" x2="{x}" y2="{y+8}" stroke="{INK}" stroke-width="1.3"/>')
        s.text(x, y + 26, labels[i], 12.5)
    for i in range(4):
        x = x0 + i * seg
        hl = i == 2
        s.box(x + 6, 150, seg - 12, 110, f"Fenêtre {i+1}", "groupBy(window, zone)\ncount distinct taxis,\nclients, courses", hl=hl, tsize=14, ssize=12)
    import random
    random.seed(4)
    for i in range(70):
        x = x0 + 10 + random.random() * (x1 - x0 - 60)
        s.add(f'<circle cx="{x:.0f}" cy="{y - 22 - random.random()*14:.0f}" r="3.2" fill="#2F74D0" opacity="0.65"/>')
    s.add(f'<rect x="{x0 + 2*seg - 160}" y="352" width="{2*seg}" height="34" rx="6" fill="#FFF8DC" stroke="#C8B46A"/>')
    s.text(x0 + 3 * seg - 160, 374, "filigrane (watermark) = 1 min : une fenêtre reste ouverte aux retards jusqu'à 60 s", 12.5)
    s.text(670, 432, "Mode update : à chaque micro-lot, seules les lignes (fenêtre, zone) modifiées sont réécrites dans le topic zone-stats.", 13, color=INK)
    s.save("fig_windows.svg")


# ------------------------------------------------------------------ 8. Planning (Gantt)
def gantt():
    import datetime as dt
    tasks = [
        ("Étude du besoin et état de l'art", "2026-10-13", "2026-10-24", False),
        ("Rédaction du cahier des charges", "2026-10-20", "2026-10-28", False),
        ("Infrastructure Docker Compose", "2026-10-25", "2026-10-26", True),
        ("Simulateur et publication Kafka", "2026-10-25", "2026-10-27", True),
        ("Ingestion Logstash et mapping ES", "2026-10-25", "2026-10-28", True),
        ("Traitement Spark Streaming", "2026-10-25", "2026-11-01", True),
        ("Carte, tableau de bord, scripts", "2026-11-01", "2026-11-07", True),
        ("Rédaction (chapitres 1 à 3)", "2026-11-08", "2026-11-15", False),
        ("Tests, mesures et analyse Spark", "2026-11-16", "2026-12-01", True),
        ("Rédaction finale du rapport", "2026-11-16", "2026-12-01", False),
    ]
    start, end = dt.date(2026, 10, 12), dt.date(2026, 12, 3)
    days = (end - start).days
    s = SVG(1340, 120 + len(tasks) * 44 + 30, "Planning de réalisation (octobre – décembre 2026)")
    lx, x0, x1 = 30, 400, 1310
    sc = (x1 - x0) / days
    # semaines
    d = start
    while d <= end:
        x = x0 + (d - start).days * sc
        s.add(f'<line x1="{x:.1f}" y1="70" x2="{x:.1f}" y2="{100 + len(tasks)*44}" stroke="#E4E2DC" stroke-width="1"/>')
        s.text(x + 3, 88, d.strftime("%d/%m"), 11.5, color=MUTE, anchor="start")
        d += dt.timedelta(days=7)
    for i, (t, a, b, impl) in enumerate(tasks):
        y = 104 + i * 44
        da, db = dt.date.fromisoformat(a), dt.date.fromisoformat(b)
        xa = x0 + (da - start).days * sc
        xb = x0 + ((db - start).days + 1) * sc
        s.text(lx, y + 21, t, 13.5, anchor="start")
        col = "#2F74D0" if impl else "#9FB4D8"
        s.add(f'<rect x="{xa:.1f}" y="{y+6}" width="{xb-xa:.1f}" height="22" rx="4" fill="{col}"/>')
    yl = 104 + len(tasks) * 44 + 10
    s.add(f'<rect x="{x0}" y="{yl}" width="16" height="12" fill="#9FB4D8"/>')
    s.text(x0 + 22, yl + 11, "étude et rédaction", 12, color=MUTE, anchor="start")
    s.add(f'<rect x="{x0+200}" y="{yl}" width="16" height="12" fill="#2F74D0"/>')
    s.text(x0 + 222, yl + 11, "développement et tests (dates des commits Git)", 12, color=MUTE, anchor="start")
    s.save("fig_gantt.svg")


if __name__ == "__main__":
    pipeline(); layers(); deployment(); classes(); states(); finals_arrows(); sequences(); windows(); gantt()
    print("SVG générés dans", OUT)
