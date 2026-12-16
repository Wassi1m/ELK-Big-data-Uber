#!/usr/bin/env python3
"""
Uber Tunis — crée dans Kibana : data views, graphiques, carte et 4 tableaux de bord.

  - uber-dashboard          : Suivi temps réel (carte, statuts, zones)
  - uber-dash-business      : Activité & revenus (CA, courses, attente, paiements, flux)
  - uber-dash-surge         : Tension & tarification dynamique (alertes Spark)
  - uber-dash-drivers       : Chauffeurs (classement, notes, analyse Spark)

    python kibana/setup_kibana.py          # crée les tableaux de bord absents (les autres sont conservés)
    python kibana/setup_kibana.py --force  # les recrée tous (écrase les modifs faites dessus)
"""
import json, os, sys, time, uuid, urllib.request, urllib.error

ES, KB = "http://localhost:9200", "http://localhost:5601"
WEBAPP = "http://localhost:5000"
HERE = os.path.dirname(os.path.abspath(__file__))
OUT = os.path.join(HERE, "dashboard_uber.ndjson")
DASH_ID, MAP_ID = "uber-dashboard", "uber-map"
TS = "@timestamp"

# data view id -> (index, champ temporel ou None)
DV = {
    "dv-taxis-live": ("taxi-locations-live", TS),
    "dv-taxis-history": ("taxi-locations-history", TS),
    "dv-clients-live": ("client-requests-live", TS),
    "dv-clients-history": ("client-requests-history", TS),
    "dv-zones": ("zone-stats", TS),
    "dv-trips": ("trips-history", TS),
    "dv-alerts": ("zone-alerts", TS),
    # résultats de l'analyse batch Spark : pas de filtre temporel
    "dv-an-zones": ("analytics-zones", None),
    "dv-an-drivers": ("analytics-drivers", None),
    "dv-an-flows": ("analytics-flows", None),
    "dv-an-hours": ("analytics-hours", None),
}
DASHBOARDS = [  # (id, titre court pour la navigation)
    (DASH_ID, "En direct"),
    ("uber-dash-business", "Courses et revenus"),
    ("uber-dash-surge", "Quartiers en manque de taxis"),
    ("uber-dash-drivers", "Chauffeurs"),
]


# ------------------------------------------------------------------ HTTP
def http(method, url, body=None, raw=False):
    h = {"kbn-xsrf": "true", "Content-Type": "application/json"}
    data = json.dumps(body).encode() if body is not None else None
    req = urllib.request.Request(url, data=data, headers=h, method=method)
    try:
        with urllib.request.urlopen(req, timeout=60) as r:
            txt = r.read().decode()
            return r.status, (txt if raw else (json.loads(txt) if txt else {}))
    except urllib.error.HTTPError as e:
        return e.code, e.read().decode()


def wait_for(name, url, ok):
    print(f"⏳ Attente de {name}...", end="", flush=True)
    for _ in range(90):
        try:
            s, r = http("GET", url)
            if s == 200 and ok(r):
                print(" OK")
                return
        except Exception:
            pass
        print(".", end="", flush=True)
        time.sleep(4)
    sys.exit(f"\n❌ {name} ne répond pas. Vérifie : docker compose ps")


# ------------------------------------------------------------------ Lens
PERCENT = {"id": "percent", "params": {"decimals": 1}}


def _opts(col, filt=None, fmt=None):
    if filt:
        col["filter"] = {"query": filt, "language": "kuery"}
    if fmt:
        col.setdefault("params", {})["format"] = fmt
    return col


def c_count(label="Nombre", filt=None):
    return _opts({"label": label, "dataType": "number", "operationType": "count", "isBucketed": False,
                  "scale": "ratio", "sourceField": "___records___", "customLabel": True}, filt)


def c_num(op, field, label, filt=None, fmt=None):
    return _opts({"label": label, "dataType": "number", "operationType": op, "isBucketed": False,
                  "scale": "ratio", "sourceField": field, "customLabel": True}, filt, fmt)


def c_date():
    return {"label": "Temps", "dataType": "date", "operationType": "date_histogram",
            "sourceField": TS, "isBucketed": True, "scale": "interval",
            "params": {"interval": "auto", "includeEmptyRows": True, "dropPartials": False}}


def c_terms(field, order_col, size=10, label=None, number=False, alpha=False):
    order = {"type": "alphabetical", "fallback": True} if alpha else {"type": "column", "columnId": order_col}
    return {"label": label or field, "dataType": "number" if number else "string", "operationType": "terms",
            "sourceField": field, "isBucketed": True, "scale": "ordinal", "customLabel": True,
            "params": {"size": size, "orderBy": order,
                       "orderDirection": "asc" if alpha else "desc", "otherBucket": not alpha,
                       "missingBucket": False, "parentFormat": {"id": "terms"}}}


def lens(oid, title, dv, vtype, cols, order, vis):
    return {"id": oid, "type": "lens", "attributes": {
        "title": title, "description": "", "visualizationType": vtype,
        "state": {"datasourceStates": {"formBased": {"layers": {"layer1": {
            "columns": cols, "columnOrder": order, "incompleteColumns": {}}}}},
            "visualization": vis, "query": {"query": "", "language": "kuery"},
            "filters": [], "adHocDataViews": {}, "internalReferences": []}},
        "references": [{"type": "index-pattern", "id": dv,
                        "name": "indexpattern-datasource-layer-layer1"}]}


def metric(oid, title, dv, col):
    return lens(oid, title, dv, "lnsMetric", {"m": col}, ["m"],
                {"layerId": "layer1", "layerType": "data", "metricAccessor": "m"})


def xy(oid, title, dv, x, ys, series="line", split=None):
    cols, order = {"x": x}, ["x"]
    if split:
        cols["s"], order = split, order + ["s"]
    acc = []
    for i, y in enumerate(ys):
        cols[f"y{i}"] = y
        order.append(f"y{i}")
        acc.append(f"y{i}")
    layer = {"layerId": "layer1", "layerType": "data", "seriesType": series,
             "xAccessor": "x", "accessors": acc}
    if split:
        layer["splitAccessor"] = "s"
    return lens(oid, title, dv, "lnsXY", cols, order, {
        "preferredSeriesType": series, "layers": [layer],
        "legend": {"isVisible": True, "position": "bottom"},
        "valueLabels": "hide", "fittingFunction": "Linear"})


def pie(oid, title, dv, field, value=None):
    value = value or c_count()
    return lens(oid, title, dv, "lnsPie", {"g": c_terms(field, "c", 8), "c": value},
                ["g", "c"], {"shape": "donut", "layers": [{
                    "layerId": "layer1", "layerType": "data", "primaryGroups": ["g"],
                    "metrics": ["c"], "numberDisplay": "percent", "categoryDisplay": "default",
                    "legendDisplay": "default", "nestedLegend": False}]})


def table(oid, title, dv, rows, metrics):
    """Tableau : rows = [(id, colonne terms)], metrics = [(id, colonne)]."""
    cols, order = {}, []
    for cid, c in rows:
        c["params"]["otherBucket"] = False
    for cid, c in rows + metrics:
        cols[cid] = c
        order.append(cid)
    return lens(oid, title, dv, "lnsDatatable", cols, order, {
        "layerId": "layer1", "layerType": "data",
        "sorting": {"columnId": metrics[0][0], "direction": "desc"},   # tri sur la 1re mesure
        "columns": [{"columnId": cid} for cid in order]})


def nav(oid, current):
    """Barre de navigation (Markdown) entre les tableaux de bord et vers le centre de contrôle."""
    links = " · ".join(f"**{t}**" if i == current else f"[{t}](/app/dashboards#/view/{i})" for i, t in DASHBOARDS)
    md = f"🚕 **Uber Tunis** — {links} · [Centre de contrôle (réserver, piloter) ↗]({WEBAPP})"
    vis = {"title": "Navigation", "type": "markdown", "aggs": [],
           "params": {"markdown": md, "fontSize": 12, "openLinksInNewTab": False}}
    return {"id": oid, "type": "visualization", "attributes": {
        "title": f"Navigation — {current}", "description": "", "version": 1,
        "visState": json.dumps(vis), "uiStateJSON": "{}",
        "kibanaSavedObjectMeta": {"searchSourceJSON": json.dumps(
            {"query": {"query": "", "language": "kuery"}, "filter": []})}},
        "references": []}
# ------------------------------------------------------------------ Carte
def vstyle(status_field=None, color="#54B399", size=7, icon="circle"):
    props = {
        "fillColor": {"type": "STATIC", "options": {"color": color}},
        "lineColor": {"type": "STATIC", "options": {"color": "#FFFFFF"}},
        "lineWidth": {"type": "STATIC", "options": {"size": 1}},
        "iconSize": {"type": "STATIC", "options": {"size": size}},
        "symbolizeAs": {"options": {"value": "icon" if icon != "circle" else "circle"}},
        "icon": {"type": "STATIC", "options": {"value": icon if icon != "circle" else "marker"}},
    }
    if status_field:
        props["fillColor"] = {"type": "DYNAMIC", "options": {
            "field": {"name": status_field, "origin": "source"}, "colorCategory": "palette_0",
            "type": "CATEGORICAL", "useCustomColorPalette": False}}
    return {"type": "VECTOR", "isTimeAware": True, "properties": props}


def es_layer(lid, label, ref, geo, tooltips, style, visible=True, query=None):
    return {"id": lid, "label": label, "type": "GEOJSON_VECTOR", "visible": visible,
            **({"query": {"query": query, "language": "kuery"}} if query else {}),
            "alpha": 0.9, "minZoom": 0, "maxZoom": 24, "includeInFitToBounds": True,
            "joins": [], "style": style,
            "sourceDescriptor": {"type": "ES_SEARCH", "id": str(uuid.uuid4()), "geoField": geo,
                                 "scalingType": "LIMIT", "sortField": TS, "sortOrder": "desc",
                                 "tooltipProperties": tooltips, "indexPatternRefName": ref,
                                 "applyGlobalQuery": True, "applyGlobalTime": True,
                                 "applyForceRefresh": True, "filterByMapBounds": True}}


def build_map():
    layers = [
        {"id": "basemap", "label": "Fond de carte", "type": "EMS_VECTOR_TILE", "visible": True,
         "alpha": 1, "minZoom": 0, "maxZoom": 24, "includeInFitToBounds": True,
         "sourceDescriptor": {"type": "EMS_TMS", "isAutoSelect": True,
                              "lightModeDefault": "road_map_desaturated"},
         "style": {"type": "EMS_VECTOR_TILE", "color": ""}},
        {"id": "heat", "label": "Rues les plus parcourues", "type": "HEATMAP",
         "visible": False, "alpha": 0.75, "minZoom": 0, "maxZoom": 24, "includeInFitToBounds": True,
         "style": {"type": "HEATMAP", "colorRampName": "theclassic"},
         "sourceDescriptor": {"type": "ES_GEO_GRID", "id": str(uuid.uuid4()), "geoField": "location",
                              "requestType": "heatmap", "resolution": "COARSE",
                              "metrics": [{"type": "count"}], "indexPatternRefName": "layer_3_source_index_pattern",
                              "applyGlobalQuery": True, "applyGlobalTime": True, "applyForceRefresh": True}},
        es_layer("clients", "Clients qui attendent un taxi", "layer_2_source_index_pattern",
                 "pickup_location", ["client_id", "status", "zone", "trip_km", "taxi_id"],
                 vstyle(color="#E7664C", size=6), query='status : "waiting"'),
        es_layer("taxis", "Taxis", "layer_1_source_index_pattern",
                 "location", ["taxi_id", "driver", "status", "speed_kmh", "zone", "client_id"],
                 vstyle(status_field="status", size=8)),
    ]
    state = {"zoom": 11, "center": {"lon": 10.18, "lat": 36.81},
             "timeFilters": {"from": "now-15m", "to": "now"},
             "refreshConfig": {"isPaused": False, "interval": 5000},
             "query": {"query": "", "language": "kuery"}, "filters": [],
             "settings": {"autoFitToDataBounds": False}}
    return {"id": MAP_ID, "type": "map", "attributes": {
        "title": "Carte des taxis et des clients", "description": "",
        "layerListJSON": json.dumps(layers), "mapStateJSON": json.dumps(state),
        "uiStateJSON": json.dumps({"isLayerTOCOpen": True, "openTOCDetails": []})},
        "references": [
            {"name": "layer_1_source_index_pattern", "type": "index-pattern", "id": "dv-taxis-live"},
            {"name": "layer_2_source_index_pattern", "type": "index-pattern", "id": "dv-clients-live"},
            {"name": "layer_3_source_index_pattern", "type": "index-pattern", "id": "dv-taxis-history"}]}



# ------------------------------------------------------------------ Tableaux de bord
DONE = 'status : "completed"'


def panels_live():
    return [
        (nav("uber-nav-live", DASH_ID), 0, 0, 48, 3),
        (metric("uber-kpi-taxis", "Nombre de taxis", "dv-taxis-live",
                c_num("unique_count", "taxi_id", "Taxis en service")), 0, 3, 12, 7),
        (metric("uber-kpi-clients", "Clients en cours", "dv-clients-live",
                c_num("unique_count", "request_id", "Clients qui attendent ou roulent",
                      'status : ("waiting" or "assigned" or "picked_up")')), 12, 3, 12, 7),
        (metric("uber-kpi-speed", "Vitesse moyenne des taxis", "dv-taxis-live",
                c_num("average", "speed_kmh", "km/h")), 24, 3, 12, 7),
        (metric("uber-kpi-trip", "Longueur moyenne d'une course", "dv-clients-history",
                c_num("average", "trip_km", "km")), 36, 3, 12, 7),
        (build_map(), 0, 10, 32, 26),
        (pie("uber-pie-taxis", "Que font les taxis ?", "dv-taxis-live", "status"), 32, 10, 16, 13),
        (pie("uber-pie-clients", "Où en sont les demandes ?", "dv-clients-live", "status"), 32, 23, 16, 13),
        (xy("uber-requests-time", "Demandes des clients au fil du temps", "dv-clients-history",
            c_date(), [c_count("Demandes")], "bar_stacked", c_terms("status", "y0", 5, "État")),
         0, 36, 24, 14),
        (xy("uber-speed-time", "Vitesse des taxis au fil du temps", "dv-taxis-history",
            c_date(), [c_num("average", "speed_kmh", "Vitesse (km/h)")], "line"),
         24, 36, 24, 14),
        (xy("uber-zone-taxis", "Taxis libres et occupés par quartier", "dv-zones",
            c_terms("zone", "y0", 15, "Quartier"),
            [c_num("average", "taxis_available", "Libres"),
             c_num("average", "taxis_busy", "Occupés")], "bar"), 0, 50, 24, 15),
        (xy("uber-zone-waiting", "Clients qui attendent, par quartier", "dv-zones",
            c_terms("zone", "y0", 15, "Quartier"),
            [c_num("average", "clients_waiting", "Clients qui attendent")], "bar_horizontal"),
         24, 50, 24, 15),
        (xy("uber-zone-requests", "Quartiers les plus demandés", "dv-clients-history",
            c_terms("zone", "y0", 10, "Quartier"), [c_count("Demandes")], "bar_horizontal"),
         0, 65, 24, 14),
        (xy("uber-zone-trips", "Courses finies et annulées, par quartier", "dv-zones",
            c_terms("zone", "y0", 15, "Quartier"),
            [c_num("max", "trips_completed", "Finies"),
             c_num("max", "trips_cancelled", "Annulées")], "bar_stacked"), 24, 65, 24, 14),
    ]


def panels_business():
    T = "dv-trips"
    k = [
        metric("biz-kpi-revenue", "Argent gagné", T, c_num("sum", "fare_tnd", "dinars")),
        metric("biz-kpi-trips", "Courses finies", T, c_count("courses", DONE)),
        metric("biz-kpi-fare", "Prix moyen d'une course", T, c_num("average", "fare_tnd", "dinars", DONE)),
        metric("biz-kpi-wait", "Temps d'attente moyen", T, c_num("average", "wait_min", "minutes")),
        metric("biz-kpi-cancel", "Courses annulées", T, c_num("average", "cancelled", "des demandes", fmt=PERCENT)),
        metric("biz-kpi-rating", "Note moyenne des chauffeurs", T, c_num("average", "rating", "sur 5", DONE)),
    ]
    P = [(nav("uber-nav-business", "uber-dash-business"), 0, 0, 48, 3)]
    P += [(o, 8 * i, 3, 8, 7) for i, o in enumerate(k)]
    P += [
        (xy("biz-revenue-time", "Argent gagné au fil du temps, selon le paiement", T, c_date(),
            [c_num("sum", "fare_tnd", "Dinars")], "bar_stacked", c_terms("payment", "y0", 5, "Paiement")),
         0, 10, 28, 15),
        (pie("biz-payment", "Comment les clients paient", T, "payment", c_num("sum", "fare_tnd", "Dinars")),
         28, 10, 20, 15),
        (xy("biz-status-time", "Courses finies et annulées au fil du temps", T, c_date(),
            [c_count("Courses")], "bar_stacked", c_terms("status", "y0", 3, "État")), 0, 25, 24, 14),
        (xy("biz-revenue-zone", "Argent gagné par quartier de départ", T,
            c_terms("pickup_zone", "y0", 10, "Quartier"), [c_num("sum", "fare_tnd", "Dinars")], "bar_horizontal"),
         24, 25, 24, 14),
        (xy("biz-wait-zone", "Temps d'attente moyen par quartier", T,
            c_terms("pickup_zone", "y0", 10, "Quartier"),
            [c_num("average", "wait_min", "Minutes")], "bar"), 0, 39, 24, 14),
        (xy("biz-cancel-zone", "Courses annulées par quartier", T,
            c_terms("pickup_zone", "y0", 10, "Quartier"),
            [c_num("average", "cancelled", "Annulées", fmt=PERCENT)], "bar"), 24, 39, 24, 14),
        (xy("biz-flows", "D'où partent et où vont les clients", T,
            c_terms("pickup_zone", "y0", 6, "Départ"), [c_count("Courses", DONE)], "bar_horizontal_stacked",
            c_terms("dropoff_zone", "y0", 6, "Arrivée")), 0, 53, 28, 16),
        (xy("biz-surge-zone", "Hausse moyenne du prix par quartier", T,
            c_terms("pickup_zone", "y0", 10, "Quartier"), [c_num("average", "surge", "Prix multiplié par")], "bar"),
         28, 53, 20, 16),
        (xy("biz-hours", "Nombre de demandes selon l'heure", T,
            c_terms("hour", "y0", 24, "Heure", number=True, alpha=True),
            [c_count("Demandes")], "bar"), 0, 69, 32, 14),
        (pie("biz-source", "D'où viennent les demandes", T, "source"), 32, 69, 16, 14),
    ]
    return P


def panels_surge():
    A = "dv-alerts"
    return [
        (nav("uber-nav-surge", "uber-dash-surge"), 0, 0, 48, 3),
        (metric("srg-kpi-zones", "Quartiers en manque de taxis", A, c_num("unique_count", "zone", "quartiers", "alert : true")),
         0, 3, 12, 7),
        (metric("srg-kpi-surge", "Plus forte hausse de prix conseillée", A, c_num("max", "surge", "prix multiplié par")), 12, 3, 12, 7),
        (metric("srg-kpi-ratio", "Pire situation", A, c_num("max", "ratio", "clients pour 1 taxi libre")),
         24, 3, 12, 7),
        (metric("srg-kpi-demand", "Le plus de clients qui attendent", A, c_num("max", "demand", "dans un même quartier")),
         36, 3, 12, 7),
        (xy("srg-ratio-time", "Clients pour 1 taxi libre, au fil du temps", A, c_date(),
            [c_num("max", "ratio", "Clients par taxi libre")], "line", c_terms("zone", "y0", 6, "Quartier")), 0, 10, 48, 15),
        (xy("srg-surge-zone", "Hausse de prix conseillée par quartier", A,
            c_terms("zone", "y0", 6, "Quartier"), [c_num("max", "surge", "Prix multiplié par")], "bar"), 0, 25, 24, 14),
        (xy("srg-supply-demand", "Clients qui attendent et taxis libres, par quartier", A, c_terms("zone", "y0", 6, "Quartier"),
            [c_num("average", "demand", "Clients qui attendent"), c_num("average", "supply", "Taxis libres")], "bar"),
         24, 25, 24, 14),
        (pie("srg-level", "État des quartiers", A, "level"), 0, 39, 16, 15),
        (table("srg-alerts", "Quartiers en manque de taxis", A,
               [("z", c_terms("zone", "n", 10, "Quartier"))],
               [("n", c_count("Alertes", "alert : true")),
                ("c", c_count("dont saturé", 'level : "critique"')),
                ("r", c_num("max", "ratio", "Clients par taxi (max)")), ("d", c_num("max", "demand", "Clients qui attendent (max)")),
                ("s", c_num("max", "surge", "Prix multiplié par (max)"))]), 16, 39, 32, 15),
    ]


def panels_drivers():
    T, D, Z = "dv-trips", "dv-an-drivers", "dv-an-zones"
    return [
        (nav("uber-nav-drivers", "uber-dash-drivers"), 0, 0, 48, 3),
        (metric("drv-kpi-active", "Chauffeurs qui ont travaillé", T, c_num("unique_count", "taxi_id", "chauffeurs", DONE)),
         0, 3, 16, 7),
        (metric("drv-kpi-per", "Gain moyen par course", T, c_num("average", "fare_tnd", "dinars", DONE)), 16, 3, 16, 7),
        (metric("drv-kpi-eta", "Temps pour arriver au client", T, c_num("average", "pickup_eta_min", "minutes en moyenne")),
         32, 3, 16, 7),
        (table("drv-top", "Chauffeurs qui gagnent le plus", T,
               [("t", c_terms("taxi_id", "ca", 20, "Taxi")), ("d", c_terms("driver", "ca", 1, "Chauffeur"))],
               [("ca", c_num("sum", "fare_tnd", "Argent gagné (dinars)", DONE)), ("n", c_count("Courses", DONE)),
                ("km", c_num("sum", "trip_km", "Kilomètres", DONE)), ("r", c_num("average", "rating", "Note sur 5", DONE))]),
         0, 10, 30, 20),
        (xy("drv-ratings", "Notes données par les clients", T,
            c_terms("rating", "y0", 41, "Note sur 5", number=True, alpha=True), [c_count("Courses", DONE)], "bar"),
         30, 10, 18, 20),
        (table("drv-spark", "Classement général (argent gagné + note)", D,
               [("t", c_terms("taxi_id", "s", 20, "Taxi")), ("d", c_terms("driver", "s", 1, "Chauffeur"))],
               [("s", c_num("max", "score", "Points sur 100")), ("ca", c_num("max", "revenue_tnd", "Argent gagné (dinars)")),
                ("n", c_num("max", "trips", "Courses")), ("r", c_num("max", "avg_rating", "Note sur 5"))]),
         0, 30, 24, 20),
        (table("drv-spark-zones", "Bilan par quartier", Z,
               [("z", c_terms("zone", "q", 10, "Quartier"))],
               [("q", c_num("max", "requests", "Demandes")), ("c", c_num("max", "cancel_rate", "Annulées", fmt=PERCENT)),
                ("w", c_num("max", "avg_wait_min", "Attente moyenne (min)")), ("p", c_num("max", "p90_wait_min", "Attente la plus longue (min)")),
                ("ca", c_num("max", "revenue_tnd", "Argent gagné (dinars)"))]),
         24, 30, 24, 20),
        (xy("drv-spark-flows", "Trajets les plus fréquents", "dv-an-flows",
            dict(c_terms("flow", "y0", 12, "Trajet"), params={**c_terms("flow", "y0", 12)["params"], "otherBucket": False}), [c_num("max", "trips", "Courses")], "bar_horizontal"), 0, 50, 48, 16),
    ]


def dashboard(did, title, panels, time_from="now-15m", refresh=5000):
    objs, pj, refs = [], [], []
    for n, (o, x, y, w, h) in enumerate(panels, 1):
        objs.append(o)
        pid = str(n)
        pj.append({"type": o["type"], "panelIndex": pid, "panelRefName": f"panel_{pid}",
                   "gridData": {"x": x, "y": y, "w": w, "h": h, "i": pid},
                   "embeddableConfig": {"enhancements": {}, **({"hidePanelTitles": True} if o["type"] == "visualization" else {})}})
        refs.append({"name": f"{pid}:panel_{pid}", "type": o["type"], "id": o["id"]})
    objs.append({"id": did, "type": "dashboard", "attributes": {
        "title": title, "description": "Généré par setup_kibana.py",
        "panelsJSON": json.dumps(pj),
        "optionsJSON": json.dumps({"useMargins": True, "syncColors": True, "syncCursor": True,
                                   "syncTooltips": False, "hidePanelTitles": False}),
        "timeRestore": True, "timeFrom": time_from, "timeTo": "now",
        "refreshInterval": {"pause": False, "value": refresh},
        "kibanaSavedObjectMeta": {"searchSourceJSON": json.dumps(
            {"query": {"query": "", "language": "kuery"}, "filter": []})}},
        "references": refs})
    return objs


LABELS = {
    "status": {"available": "Libre", "to_pickup": "Va chercher le client", "on_trip": "En course",
               "waiting": "Attend un taxi", "assigned": "Taxi en route", "picked_up": "Client à bord",
               "completed": "Finie", "cancelled": "Annulée"},
    "level": {"normal": "Calme", "tendu": "Chargé", "critique": "Saturé"},
    "payment": {"especes": "Espèces", "carte": "Carte bancaire", "wallet": "Paiement mobile"},
    "source": {"simulateur": "Clients simulés", "reservation": "Réservations web"},
}
FIELD_FORMATS = json.dumps({f: {"id": "static_lookup", "params": {
    "lookupEntries": [{"key": k, "value": v} for k, v in m.items()], "unknownKeyValue": None}}
    for f, m in LABELS.items()})


def data_views():
    out = []
    for i, (idx, tf) in DV.items():
        attrs = {"title": idx, "name": idx, "fieldFormatMap": FIELD_FORMATS}
        if tf:
            attrs["timeFieldName"] = tf
        out.append({"id": i, "type": "index-pattern", "attributes": attrs, "references": []})
    return out


def build():
    """Renvoie (data views, {id du tableau de bord: [objets]})."""
    return data_views(), {
        DASH_ID: dashboard(DASH_ID, "Uber Tunis — En direct", panels_live()),
        "uber-dash-business": dashboard("uber-dash-business", "Uber Tunis — Courses et revenus",
                                        panels_business(), "now-1h", 10000),
        "uber-dash-surge": dashboard("uber-dash-surge", "Uber Tunis — Quartiers en manque de taxis",
                                     panels_surge(), "now-15m", 5000),
        "uber-dash-drivers": dashboard("uber-dash-drivers", "Uber Tunis — Chauffeurs",
                                       panels_drivers(), "now-24h", 30000),
    }


# ------------------------------------------------------------------ Main
def post(o):
    s, r = http("POST", f"{KB}/api/saved_objects/{o['type']}/{o['id']}?overwrite=true",
                {"attributes": o["attributes"], "references": o["references"]})
    if s != 200:
        print(f"❌ {o['type']} '{o['attributes'].get('title')}' : {str(r)[:300]}")
    return s == 200


def main():
    force = "--force" in sys.argv
    wait_for("Elasticsearch", ES, lambda r: "version" in r)
    wait_for("Kibana", f"{KB}/api/status",
             lambda r: r.get("status", {}).get("overall", {}).get("level") == "available")

    views, dashes = build()
    for v in views:     # les data views manquantes sont toujours créées
        if force or http("GET", f"{KB}/api/saved_objects/index-pattern/{v['id']}")[0] != 200:
            post(v)
    missing = [idx for idx, _ in DV.values() if http("HEAD", f"{ES}/{idx}")[0] != 200]
    if missing:
        print("⚠️  Index encore absents (graphiques vides en attendant les données) :", ", ".join(missing))

    for did, objs in dashes.items():
        title = objs[-1]["attributes"]["title"]
        if not force and http("GET", f"{KB}/api/saved_objects/dashboard/{did}")[0] == 200:
            print(f"ℹ️  « {title} » existe déjà (modifs conservées ; --force pour le recréer)")
            continue
        ok = sum(post(o) for o in objs)
        print(f"✅ « {title} » : {ok}/{len(objs)} objets créés")

    # Sauvegarde (format exporté par Kibana, réimportable)
    s, r = http("POST", f"{KB}/api/saved_objects/_export",
                {"objects": [{"type": "dashboard", "id": d} for d in dashes],
                 "includeReferencesDeep": True}, raw=True)
    if s == 200:
        open(OUT, "w").write(r)
        print(f"💾 Sauvegarde : {OUT}")
    print()
    for did, t in DASHBOARDS:
        print(f"👉 {t:<24}: {KB}/app/dashboards#/view/{did}")
    print(f"👉 {'Carte':<24}: {KB}/app/maps/map/{MAP_ID}")


if __name__ == "__main__":
    main()
