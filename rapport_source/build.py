#!/usr/bin/env python3
"""Assemble les parties HTML du rapport, numérote titres/figures/tableaux,
génère table des matières + listes, puis produit le PDF avec WeasyPrint."""
import glob, html, os, re, sys
import weasyprint

HERE = os.path.dirname(os.path.abspath(__file__))
OUT = sys.argv[1] if len(sys.argv) > 1 else os.path.join(HERE, "rapport.pdf")

ROMAN = ["I", "II", "III", "IV", "V", "VI", "VII", "VIII", "IX", "X", "XI", "XII"]
ALPHA = "abcdefghijklmnop"

BIBLIO = [  # (clé, texte HTML) — l'ordre fixe la numérotation
    ("laney", "D. Laney, « 3D Data Management: Controlling Data Volume, Velocity and Variety », <i>META Group Research Note</i>, n° 6, 2001."),
    ("marz", "N. Marz et J. Warren, <i>Big Data: Principles and Best Practices of Scalable Real-Time Data Systems</i>, Manning Publications, 2015."),
    ("kreps2014", "J. Kreps, « Questioning the Lambda Architecture », <i>O'Reilly Radar</i>, juillet 2014. [En ligne] https://www.oreilly.com/radar/questioning-the-lambda-architecture/"),
    ("kafka2011", "J. Kreps, N. Narkhede et J. Rao, « Kafka: a Distributed Messaging System for Log Processing », <i>Proc. NetDB Workshop</i>, Athènes, 2011."),
    ("rdd", "M. Zaharia <i>et al.</i>, « Resilient Distributed Datasets: A Fault-Tolerant Abstraction for In-Memory Cluster Computing », <i>Proc. USENIX NSDI</i>, 2012."),
    ("structured", "M. Armbrust <i>et al.</i>, « Structured Streaming: A Declarative API for Real-Time Applications in Apache Spark », <i>Proc. ACM SIGMOD</i>, 2018."),
    ("flink", "P. Carbone <i>et al.</i>, « Apache Flink: Stream and Batch Processing in a Single Engine », <i>IEEE Data Engineering Bulletin</i>, vol. 38, n° 4, 2015."),
    ("esguide", "C. Gormley et Z. Tong, <i>Elasticsearch: The Definitive Guide</i>, O'Reilly Media, 2015."),
    ("h3", "Uber Engineering, « H3: Uber's Hexagonal Hierarchical Spatial Index », blog technique d'Uber, juin 2018. [En ligne] https://www.uber.com/blog/h3/"),
    ("haversine", "R. W. Sinnott, « Virtues of the Haversine », <i>Sky and Telescope</i>, vol. 68, n° 2, p. 159, 1984."),
    ("kafkadoc", "Apache Software Foundation, <i>Apache Kafka Documentation</i>. [En ligne] https://kafka.apache.org/documentation/"),
    ("sparkdoc", "Apache Software Foundation, <i>Structured Streaming Programming Guide</i>. [En ligne] https://spark.apache.org/docs/latest/structured-streaming-programming-guide.html"),
    ("lsdoc", "Elastic, <i>Logstash Reference — Kafka input plugin</i>. [En ligne] https://www.elastic.co/guide/en/logstash/current/plugins-inputs-kafka.html"),
    ("geopoint", "Elastic, <i>Elasticsearch Reference — Geopoint field type</i>. [En ligne] https://www.elastic.co/guide/en/elasticsearch/reference/current/geo-point.html"),
    ("kibanamaps", "Elastic, <i>Kibana Guide — Maps</i>. [En ligne] https://www.elastic.co/guide/en/kibana/current/maps.html"),
    ("compose", "Docker Inc., <i>Docker Compose Documentation</i>. [En ligne] https://docs.docker.com/compose/"),
    ("confluent", "Confluent, <i>Docker Image Configuration Reference for Confluent Platform</i>. [En ligne] https://docs.confluent.io/platform/current/installation/docker/config-reference.html"),
]
BIB_NUM = {k: i + 1 for i, (k, _) in enumerate(BIBLIO)}


def roman(n):
    return ROMAN[n - 1]


def strip_tags(s):
    return html.unescape(re.sub(r"<[^>]+>", "", s)).strip()


def main():
    parts = sorted(glob.glob(os.path.join(HERE, "parts", "*.html")))
    src = "\n".join(open(p, encoding="utf-8").read() for p in parts)
    # Valeurs mesurées (chapitre 6, conclusion, résumé) : @@V:cle@@
    import json
    vals_path = os.path.join(HERE, "values.json")
    vals = json.load(open(vals_path, encoding="utf-8")) if os.path.exists(vals_path) else {}
    missing = set()

    def val(m):
        k = m.group(1)
        if k not in vals:
            missing.add(k)
            return f'<span style="background:#ffd">[{k}]</span>'
        return str(vals[k])
    src = re.sub(r"@@V:([\w.]+)@@", val, src)
    for p in glob.glob(os.path.join(HERE, "snippets", "*.html")):
        src = src.replace(f"@@SNIP:{os.path.basename(p)[:-5]}@@", open(p, encoding="utf-8").read())
    if missing:
        print("Valeurs manquantes :", ", ".join(sorted(missing)))

    toc, lof, lot = [], [], []
    fig_keys, tab_keys = {}, {}
    state = {"chap": 0, "h2": 0, "h3": 0, "h4": 0, "fig": 0, "tab": 0, "anchor": 0}

    def new_id(prefix):
        state["anchor"] += 1
        return f"{prefix}-{state['anchor']}"

    out = []
    for line in src.split("\n"):
        m = re.match(r"\s*@@CHAPTER\s+(\d+)\s*\|\s*(.+?)\s*(?:\|\s*(.+))?$", line)
        if m:
            n, title, plan = int(m.group(1)), m.group(2), m.group(3)
            state.update(chap=n, h2=0, h3=0, h4=0)
            aid = f"chap-{n}"
            plan_html = ""
            if plan:
                items = [p.strip() for p in plan.split(";")]
                plan_html = '<div class="plan"><b>Plan du chapitre</b><br>' + "<br>".join(
                    f"{roman(i+1)}. {html.escape(t)}" for i, t in enumerate(items)) + "</div>"
            out.append(f'<!--RESET--><!--T0|{aid}|Chapitre {n} : {title}--><section class="chapter-page"><div class="runhead">Chapitre {n} : {title}</div>'
                       f'<div class="num">Chapitre {n}</div><h1 id="{aid}">{title}</h1>{plan_html}</section>')
            continue
        m = re.match(r"\s*@@SECTION\s+(.+?)\s*(\|\s*notoc)?$", line)
        if m:
            title = m.group(1)
            state.update(chap=0, h2=0, h3=0, h4=0)
            aid = new_id("sec")
            mark = "" if m.group(2) else f"<!--T0|{aid}|{title}-->"
            out.append(f'<!--RESET-->{mark}<h1 class="fm" id="{aid}">{title}</h1><div class="runhead">{title}</div>')
            continue
        out.append(line)
    src = "\n".join(out)

    # Titres h2/h3/h4 numérotés + figures + tableaux, dans l'ordre du document
    pat = re.compile(r'<!--T0\|(?:.*?)-->|<!--RESET-->|<h2 data-nonum>(.*?)</h2>|<h2>(.*?)</h2>|<h3>(.*?)</h3>|<h4>(.*?)</h4>|<figure([^>]*)>|<figcaption>(.*?)</figcaption>|<div class="tbl"([^>]*)>', re.S)
    pending_fig = []

    def repl(m):
        if m.group(0).startswith("<!--T0|"):
            _, aid, title = m.group(0)[4:-3].split("|", 2)
            toc.append((0, title, aid))
            return ""
        if m.group(0) == "<!--RESET-->":
            state.update(h2=0, h3=0, h4=0)
            return ""
        if m.group(1) is not None:
            aid = new_id("h")
            toc.append((1, m.group(1), aid))
            return f'<h2 id="{aid}">{m.group(1)}</h2>'
        g = lambda i: m.group(i + 1)
        if g(1) is not None:
            state["h2"] += 1; state["h3"] = 0; state["h4"] = 0
            aid = new_id("h")
            label = f"{roman(state['h2'])}. {g(1)}"
            if state["chap"] or True:
                toc.append((1, label, aid))
            return f'<h2 id="{aid}">{label}</h2>'
        if g(2) is not None:
            state["h3"] += 1; state["h4"] = 0
            aid = new_id("h")
            label = f"{state['h3']}. {g(2)}"
            toc.append((2, label, aid))
            return f'<h3 id="{aid}">{label}</h3>'
        if g(3) is not None:
            state["h4"] += 1
            return f'<h4>{ALPHA[state["h4"]-1]}. {g(3)}</h4>'
        if g(4) is not None:
            state["fig"] += 1
            attrs = g(4)
            k = re.search(r'data-key="([^"]+)"', attrs)
            if k:
                fig_keys[k.group(1)] = state["fig"]
            pending_fig.append(state["fig"])
            return f'<figure id="fig-{state["fig"]}"{attrs}>'
        if g(5) is not None:
            n = pending_fig.pop()
            lof.append((n, g(5)))
            return f'<figcaption>Figure {n} : {g(5)}</figcaption>'
        if g(6) is not None:
            state["tab"] += 1
            attrs = g(6)
            cap = re.search(r'data-cap="([^"]+)"', attrs).group(1)
            k = re.search(r'data-key="([^"]+)"', attrs)
            if k:
                tab_keys[k.group(1)] = state["tab"]
            lot.append((state["tab"], cap))
            return f'<div class="tbl"{attrs}><div class="cap" id="tab-{state["tab"]}">Tableau {state["tab"]} : {cap}</div>'
        return m.group(0)

    src = pat.sub(repl, src)

    # Références croisées et citations
    def xref(m):
        kind, key = m.group(1), m.group(2)
        table = fig_keys if kind == "fig" else tab_keys
        if key not in table:
            sys.exit(f"Référence inconnue : {kind}:{key}")
        n = table[key]
        word = "figure" if kind == "fig" else "tableau"
        return f'<a href="#{kind}-{n}">{word} {n}</a>'
    src = re.sub(r"\{\{(fig|tab):([\w-]+)\}\}", xref, src)

    def cite(m):
        keys = [k.strip() for k in m.group(1).split(",")]
        for k in keys:
            if k not in BIB_NUM:
                sys.exit(f"Citation inconnue : {k}")
        return '<span class="cite">[' + ", ".join(f'<a href="#bib-{k}">{BIB_NUM[k]}</a>' for k in keys) + "]</span>"
    src = re.sub(r"\[\[([\w,\s]+)\]\]", cite, src)

    # Génération des listes
    toc_html = "".join(f'<div class="l{lvl}"><a href="#{aid}">{t}</a></div>' for lvl, t, aid in toc)
    lof_html = "".join(f'<div><a href="#fig-{n}">Figure {n} : {strip_tags(c)}</a></div>' for n, c in lof)
    lot_html = "".join(f'<div><a href="#tab-{n}">Tableau {n} : {strip_tags(c)}</a></div>' for n, c in lot)
    bib_html = "".join(f'<li id="bib-{k}"><span class="ref">[{BIB_NUM[k]}]</span>{t}</li>' for k, t in BIBLIO)
    src = (src.replace("@@TOC@@", toc_html).replace("@@LOF@@", lof_html)
              .replace("@@LOT@@", lot_html).replace("@@BIBLIO@@", bib_html))

    doc = f"""<!doctype html><html lang="fr"><head><meta charset="utf-8">
<title>Rapport — Uber Tunis Big Data</title>
<meta name="author" content="Wassim MAY, Omar TORKI">
<meta name="description" content="Étude et évaluation d'une architecture Big Data pour le traitement et l'analyse en temps réel des données GPS de véhicules">
<meta name="keywords" content="Big Data, Kafka, Spark, Elasticsearch, Logstash, Kibana, GPS, temps réel">
<link rel="stylesheet" href="style.css"></head><body>{src}</body></html>"""
    with open(os.path.join(HERE, "rapport.html"), "w", encoding="utf-8") as f:
        f.write(doc)
    weasyprint.HTML(os.path.join(HERE, "rapport.html"), base_url=HERE).write_pdf(OUT)
    print(f"OK : {OUT} — {state['fig']} figures, {state['tab']} tableaux, {len(toc)} entrées de TDM")


if __name__ == "__main__":
    main()
