#!/usr/bin/env python3
"""Extraits de code colorés (Pygments) tirés des vrais fichiers du projet."""
import html
import os
import sys

from pygments import highlight
from pygments.formatters import HtmlFormatter
from pygments.lexers import get_lexer_by_name

PROJECT = "/home/user/Bureau/3 eme cycle/big data/ubber"
HERE = os.path.dirname(os.path.abspath(__file__))
OUT = os.path.join(HERE, "snippets")
os.makedirs(OUT, exist_ok=True)

FMT = HtmlFormatter(noclasses=True, nowrap=True, style="friendly")


def snip(name, path, first, last, lang, find=None):
    lines = open(os.path.join(PROJECT, path), encoding="utf-8").read().split("\n")
    if find:  # bornes par motif : (début, fin) inclus
        first = next(i for i, l in enumerate(lines, 1) if find[0] in l)
        last = next(i for i, l in enumerate(lines, 1) if i > first and find[1] in l)
    code = "\n".join(lines[first - 1:last])
    hl = highlight(code, get_lexer_by_name(lang), FMT).rstrip("\n").split("\n")
    w = len(str(last))
    body = "\n".join(f'<span style="color:#9aa0a6">{str(first + i).rjust(w)}</span>  {l}' for i, l in enumerate(hl))
    head = f'<div style="font:8pt DejaVu Sans Mono;color:#555;margin-bottom:2pt">{html.escape(path)} — lignes {first} à {last}</div>'
    with open(os.path.join(OUT, name + ".html"), "w", encoding="utf-8") as f:
        f.write(head + "<pre>" + body + "</pre>")


snip("compose_kafka", "docker-compose.yml", 11, 26, "yaml")
snip("sim_loop", "simulator/simulator.py", 140, 165, "python")
snip("logstash", "logstash/pipeline/logstash.conf", 1, 47, "ruby")
snip("template", "elasticsearch/setup_index.sh", 0, 0, "bash", find=("curl -s -X PUT", "}'"))
snip("spark_read", "notebooks/streaming_stats.py", 14, 51, "python")
snip("spark_stream", "notebooks/streaming_stats.py", 62, 80, "python")
if os.path.exists(os.path.join(PROJECT, "notebooks/historical_analysis.py")):
    a, b = (sys.argv[1], sys.argv[2]) if len(sys.argv) > 2 else ("# --- chronologie", "# --- fin")
    snip("hist", "notebooks/historical_analysis.py", 0, 0, "python", find=(a, b))
print("extraits générés :", sorted(os.listdir(OUT)))
