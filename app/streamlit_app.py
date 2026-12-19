"""Interface de consultation : les résultats affichés sont calculés par Spark via l'API FastAPI.

Lancement : streamlit run app/streamlit_app.py   (l'API doit tourner sur API_URL)
"""
import html
import os

import altair as alt
import pandas as pd
import requests
import streamlit as st

API = os.environ.get("API_URL", "http://localhost:8000")

INK, MUTED = "#12262B", "#5B6E73"
TEAL, SAFFRON, BRICK, INDIGO, MOSS = "#0B6E75", "#E3A72F", "#B23A48", "#5C7AEA", "#7A9E3B"
FONT = "Source Sans Pro, Segoe UI, sans-serif"
NB = "\u202f"  # espace fine insécable

st.set_page_config(page_title="Marchés émetteurs du tourisme marocain", layout="wide")

CSS = """<style>
@import url('https://fonts.googleapis.com/css2?family=Fraunces:opsz,wght@9..144,600;9..144,700&display=swap');
:root{--ink:#12262B;--muted:#5B6E73;--line:#DCE6E7;--teal:#0B6E75;--saffron:#E3A72F;--brick:#B23A48;}
#MainMenu, footer {visibility:hidden;}
header[data-testid="stHeader"]{background:transparent;}
.block-container{padding-top:1.4rem;padding-bottom:3rem;max-width:1240px;}
.hero{background-color:#0B3C43;background-image:url("data:image/svg+xml,%3Csvg xmlns='http://www.w3.org/2000/svg' width='48' height='48'%3E%3Cpath d='M24 2l6 16 16 6-16 6-6 16-6-16L2 24l16-6z' fill='none' stroke='white' stroke-opacity='.10'/%3E%3C/svg%3E"),linear-gradient(120deg,#0B3C43 0%,#0B6E75 100%);border-radius:16px;padding:28px 32px;margin-bottom:18px;}
.hero h1{font-family:'Fraunces',Georgia,serif;font-weight:700;font-size:2.1rem;line-height:1.15;margin:0 0 6px 0;padding:0;color:#fff;letter-spacing:-.01em;}
.hero p{margin:0 0 14px 0;color:#CFE3E5;font-size:1rem;max-width:780px;}
.chips{display:flex;flex-wrap:wrap;gap:8px;}
.chip{background:rgba(255,255,255,.12);border:1px solid rgba(255,255,255,.22);color:#fff;padding:4px 12px;border-radius:999px;font-size:.78rem;}
.dot{display:inline-block;width:8px;height:8px;border-radius:50%;margin-right:7px;background:#5FD38D;}
.dot.off{background:#F0788A;}
.section{font-family:'Fraunces',Georgia,serif;font-size:1.3rem;font-weight:600;margin:24px 0 2px 0;color:var(--ink);}
.sub{color:var(--muted);font-size:.92rem;margin:0 0 10px 0;}
.kpis{display:grid;grid-template-columns:repeat(auto-fit,minmax(190px,1fr));gap:12px;margin:6px 0 18px 0;}
.kpi{background:#fff;border:1px solid var(--line);border-radius:12px;padding:14px 16px;}
.kpi .l{font-size:.74rem;color:var(--muted);text-transform:uppercase;letter-spacing:.05em;font-weight:600;}
.kpi .v{font-size:1.8rem;font-weight:700;color:var(--ink);line-height:1.2;margin-top:4px;font-variant-numeric:tabular-nums;}
.kpi .s{font-size:.82rem;margin-top:2px;color:var(--muted);}
.kpi .s.pos{color:#1E7F4F;}
.kpi .s.neg{color:var(--brick);}
.note{background:#fff;border:1px solid var(--line);border-left:4px solid var(--teal);border-radius:10px;padding:14px 18px;margin:6px 0 16px 0;}
.note.warn{border-left-color:var(--saffron);}
.note ul{margin:6px 0 0 0;padding-left:18px;}
.note li{margin:4px 0;}
.seg{background:#fff;border:1px solid var(--line);border-top:4px solid var(--c);border-radius:12px;padding:14px 16px;height:100%;}
.seg h4{margin:0 0 4px 0;font-size:1rem;padding:0;}
.seg .m{color:var(--muted);font-size:.85rem;margin-bottom:10px;}
.seg .r{display:flex;justify-content:space-between;font-size:.86rem;padding:3px 0;border-top:1px solid #EDF2F2;}
.seg .r b{font-variant-numeric:tabular-nums;}
.flow{display:flex;flex-wrap:wrap;gap:8px;align-items:stretch;margin:6px 0 12px 0;}
.step{flex:1 1 150px;background:#fff;border:1px solid var(--line);border-radius:10px;padding:10px 12px;}
.step b{display:block;font-size:.9rem;color:var(--ink);}
.step span{font-size:.78rem;color:var(--muted);}
.arrow{align-self:center;color:var(--muted);}
table.jobs{width:100%;border-collapse:collapse;font-size:.88rem;background:#fff;border:1px solid var(--line);}
table.jobs th{background:#F1F6F6;text-align:left;padding:8px 12px;color:var(--muted);font-weight:600;}
table.jobs td{padding:8px 12px;border-top:1px solid var(--line);}
.pill{padding:2px 10px;border-radius:999px;font-size:.78rem;font-weight:600;}
.pill.ok{background:#E2F4EA;color:#1E7F4F;}
.pill.run{background:#FFF1D2;color:#8A6200;}
.pill.err{background:#FBE3E6;color:#B23A48;}
.stTabs [data-baseweb="tab-list"]{gap:6px;border-bottom:1px solid var(--line);}
.stTabs [data-baseweb="tab"]{height:46px;padding:0 14px;font-weight:600;color:var(--muted);}
.stTabs [aria-selected="true"]{color:var(--teal);}
.stButton>button{border-radius:10px;font-weight:600;}

section[data-testid="stSidebar"]{background:linear-gradient(180deg,#EAF2F2 0%,#F6FAFA 100%);border-right:1px solid var(--line);}
section[data-testid="stSidebar"] [data-testid="stSidebarContent"]{padding:1.2rem 0.4rem 1rem 0.4rem;}
.side-eyebrow{font-size:.72rem;letter-spacing:.08em;text-transform:uppercase;font-weight:700;color:var(--teal);margin:0 0 6px 0;}
.side-title{font-family:'Fraunces',Georgia,serif;font-size:1.12rem;line-height:1.3;font-weight:600;color:var(--ink);margin:0 0 14px 0;}
.side-card{background:#fff;border:1px solid var(--line);border-radius:12px;padding:6px 14px;margin-bottom:14px;}
.side-row{display:flex;flex-direction:column;padding:9px 0;border-top:1px solid #EDF2F2;}
.side-row:first-child{border-top:none;}
.side-row span{font-size:.7rem;text-transform:uppercase;letter-spacing:.05em;color:var(--muted);font-weight:600;}
.side-row b{font-size:.88rem;font-weight:600;color:var(--ink);margin-top:2px;line-height:1.3;}
.side-status{display:flex;align-items:center;font-size:.84rem;font-weight:600;color:var(--ink);background:#fff;border:1px solid var(--line);border-radius:10px;padding:8px 12px;margin-bottom:14px;}
.side-status .dot{margin-right:9px;}
section[data-testid="stSidebar"] .stButton>button, section[data-testid="stSidebar"] a[data-testid="stBaseLinkButton-secondary"]{background:#fff;border:1px solid var(--line);color:var(--ink);}
section[data-testid="stSidebar"] .stButton>button:hover, section[data-testid="stSidebar"] a[data-testid="stBaseLinkButton-secondary"]:hover{border-color:var(--teal);color:var(--teal);}
section[data-testid="stSidebar"] [data-testid="stExpander"]{background:#fff;border:1px solid var(--line);border-radius:12px;}
</style>"""
st.markdown(CSS, unsafe_allow_html=True)


# ----------------------------------------------------------------------------- formats
def fr(n, d=0):
    return f"{n:,.{d}f}".replace(",", NB).replace(".", ",")


def pct(x, d=1, sign=False):
    s = f"{x * 100:+.{d}f}" if sign else f"{x * 100:.{d}f}"
    return s.replace(".", ",").replace("-", "\u2212") + NB + "%"


def mil(n):
    if abs(n) >= 1e6:
        return f"{n / 1e6:.1f}".replace(".", ",") + NB + "M"
    if abs(n) >= 1e3:
        return f"{n / 1e3:.0f}{NB}k"
    return f"{n:.0f}"


def seg_color(name):
    n = name.lower()
    for key, col in (("majeurs", TEAL), ("forte croissance", SAFFRON), ("volatils", BRICK), ("établis", INDIGO)):
        if key in n:
            return col
    return MOSS


# ----------------------------------------------------------------------------- éléments d'interface
def section(title, sub=""):
    st.markdown(f'<div class="section">{html.escape(title)}</div>'
                + (f'<div class="sub">{html.escape(sub)}</div>' if sub else ""), unsafe_allow_html=True)


def kpi_grid(items):
    """items : liste de (libellé, valeur, sous-texte, ton) ; ton = '', 'pos' ou 'neg'."""
    cells = "".join(
        f'<div class="kpi"><div class="l">{html.escape(label)}</div><div class="v">{value}</div>'
        + (f'<div class="s {tone}">{sub}</div>' if sub else "") + "</div>"
        for label, value, sub, tone in items)
    st.markdown(f'<div class="kpis">{cells}</div>', unsafe_allow_html=True)


def note(body, tone=""):
    st.markdown(f'<div class="note {tone}">{body}</div>', unsafe_allow_html=True)


def pro(chart, height=320):
    return (chart.properties(height=height)
            .configure(background="transparent", font=FONT)
            .configure_view(stroke=None)
            .configure_axis(labelColor=MUTED, titleColor=MUTED, gridColor="#E3EBEC", domainColor="#C9D6D8",
                            tickColor="#C9D6D8", labelFontSize=12, titleFontSize=12, titleFontWeight=500)
            .configure_legend(orient="top", labelColor=INK, titleColor=MUTED, labelFontSize=12, titleFontSize=12))


def show(chart, height=320):
    st.altair_chart(pro(chart, height), use_container_width=True, theme=None)


# ----------------------------------------------------------------------------- accès à l'API
def call(method, path, **kw):
    """Appel direct (non mis en cache) : état des tâches, flux, démarrages."""
    try:
        r = requests.request(method, f"{API}{path}", timeout=kw.pop("timeout", 120), **kw)
    except requests.RequestException:
        return None, f"API injoignable ({API}). Lancez : uvicorn api.main:app --port 8000"
    if r.status_code >= 400:
        try:
            return None, r.json().get("detail", r.text)
        except ValueError:
            return None, r.text
    return r.json(), None


@st.cache_data(ttl=300, show_spinner=False)
def cached_get(path, params=()):
    try:
        r = requests.get(f"{API}{path}", params=dict(params), timeout=120)
    except requests.RequestException:
        raise RuntimeError(f"API injoignable ({API}).")
    if r.status_code >= 400:
        try:
            detail = r.json().get("detail", r.text)
        except ValueError:
            detail = r.text
        raise RuntimeError(detail)
    return r.json()


def get(path, **params):
    try:
        return cached_get(path, tuple(sorted(params.items()))), None
    except Exception as e:  # noqa: BLE001
        return None, str(e)


def frame(path, **params):
    data, err = get(path, **params)
    if err:
        st.info(err)
        return None
    return pd.DataFrame(data) if data else None


# ----------------------------------------------------------------------------- en-tête et barre latérale
meta, meta_err = call("GET", "/dataset")
health, _ = call("GET", "/health")
online = health is not None

tech = f"Apache Spark {health['spark']}" if online else "Apache Spark"
status = ('<span class="chip"><span class="dot"></span>Backend Spark en ligne</span>' if online
          else '<span class="chip"><span class="dot off"></span>Backend hors ligne</span>')
st.markdown(
    '<div class="hero"><h1>Marchés émetteurs du tourisme marocain</h1>'
    "<p>Quels marchés font venir les touristes au Maroc, comment ont-ils évolué jusqu'à la crise de 2020 "
    "et sur lesquels faut-il concentrer la promotion ?</p>"
    f'<div class="chips">{status}<span class="chip">Source : data.gov.ma · MTAESS · ODbL</span>'
    f'<span class="chip">{tech} · Structured Streaming · Spark SQL · MLlib</span></div></div>',
    unsafe_allow_html=True)

if meta is None:
    st.error(meta_err or "API injoignable.")
    st.markdown("Lancez le backend dans un terminal : `uvicorn api.main:app --port 8000`, "
                "puis rechargez cette page.")
    st.stop()

with st.sidebar:
    dot = '<span class="dot"></span>' if online else '<span class="dot off"></span>'
    st.markdown(
        '<div class="side-eyebrow">Jeu de données</div>'
        f'<div class="side-title">{html.escape(str(meta["titre"]))}</div>'
        f'<div class="side-status">{dot}{"Backend Spark en ligne" if online else "Backend hors ligne"}</div>'
        '<div class="side-card">'
        f'<div class="side-row"><span>Producteur</span><b>{html.escape(str(meta["producteur"]))}</b></div>'
        f'<div class="side-row"><span>Licence</span><b>{html.escape(str(meta["licence"]))}</b></div>'
        f'<div class="side-row"><span>Unité</span><b>{html.escape(str(meta["unite"]))}</b></div>'
        f'<div class="side-row"><span>Année du choc</span><b>{int(meta["annee_choc"])}</b></div>'
        '</div>',
        unsafe_allow_html=True)
    if str(meta["fiche"]).startswith("http"):
        st.link_button("Ouvrir la fiche sur data.gov.ma", meta["fiche"], use_container_width=True)
    if st.button("Actualiser les résultats", use_container_width=True):
        st.cache_data.clear()
        st.rerun()
    with st.expander("Notes de lecture"):
        st.markdown(
            "- **MRE** : Marocains résidant à l'étranger, comptés à part.\n"
            "- **Touristes étrangers** : total officiel, nationalités non ventilées comprises.\n"
            "- Les **parts de marché** sont calculées par rapport à ce total.\n"
            "- Les **11 marchés** analysés sont les nationalités ou groupes listés dans le fichier.")

(t_syn, t_mkt, t_seg, t_prev, t_pipe, t_sql) = st.tabs(
    ["Synthèse", "Marchés", "Segmentation", "Prévision", "Pipeline Spark", "Requêtes SQL"])

choc = int(meta["annee_choc"])
pre = choc - 1

# ----------------------------------------------------------------------------- Synthèse
with t_syn:
    kpi = frame("/kpi")
    conc = frame("/concentration")
    if kpi is not None:
        k = kpi.set_index("annee")
        y0 = int(k.index.min())
        tot = k["total_arrivees"]
        top3, _ = get("/markets/top", annee=pre, n=3)
        share3 = sum(r.get("part_marche", 0) for r in top3) if top3 else None
        names3 = ", ".join(r["nationalite"] for r in top3) if top3 else ""
        if pre in k.index and choc in k.index:
            tcam = (tot[pre] / tot[y0]) ** (1 / (pre - y0)) - 1
            drop = tot[choc] / tot[pre] - 1
            d_e, d_m = k.loc[choc, "croissance_etrangers"], k.loc[choc, "croissance_mre"]
            top5 = conc.set_index("annee").loc[pre, "part_top5"] if conc is not None else None

            kpi_grid([
                (f"Arrivées {pre}", mil(tot[pre]), f"{pct(k.loc[pre, 'croissance'], 1, True)} vs {pre - 1}", "pos"),
                (f"Variation {choc}", pct(drop, 1, True), f"{mil(tot[pre])} → {mil(tot[choc])}", "neg"),
                ("Part des MRE", pct(k.loc[pre, "part_mre"], 0), f"{pct(k.loc[choc, 'part_mre'], 0)} en {choc}", ""),
                ("Top 5 des marchés", pct(top5, 0) if top5 is not None else "n.d.", "des touristes étrangers", ""),
                ("Marchés analysés", str(int(k.loc[pre, "n_marches"])),
                 f"{pct(k.loc[pre, 'part_non_ventilee'], 0)} d'étrangers non ventilés", ""),
            ])
            mieux = "Les MRE" if d_m > d_e else "Les touristes étrangers"
            lignes = [
                f"Entre {y0} et {pre}, les arrivées passent de <b>{mil(tot[y0])}</b> à <b>{mil(tot[pre])}</b>, "
                f"soit <b>{pct(tcam, 1, True)}</b> par an.",
                f"En {choc}, la crise sanitaire fait chuter les arrivées de <b>{pct(abs(drop), 1)}</b>. "
                f"{mieux} résistent un peu mieux (MRE {pct(d_m, 1, True)}, étrangers {pct(d_e, 1, True)}).",
            ]
            if share3 is not None:
                lignes.append(f"{html.escape(names3)} représentent <b>{pct(share3, 0)}</b> des touristes "
                              f"étrangers en {pre}.")
            note("<b>À retenir</b><ul>" + "".join(f"<li>{x}</li>" for x in lignes) + "</ul>")

        section("Arrivées par année", "Touristes étrangers et Marocains résidant à l'étranger (MRE). "
                                      "Le total est indiqué au-dessus de chaque barre.")
        mix = k.reset_index().melt(id_vars="annee", value_vars=["etrangers", "mre"],
                                   var_name="segment", value_name="arrivees")
        mix["segment"] = mix["segment"].map({"etrangers": "Touristes étrangers", "mre": "MRE"})
        bars = alt.Chart(mix).mark_bar().encode(
            x=alt.X("annee:O", title=None, axis=alt.Axis(labelAngle=0)),
            y=alt.Y("arrivees:Q", title=None, axis=alt.Axis(format="~s")),
            color=alt.Color("segment:N", scale=alt.Scale(domain=["Touristes étrangers", "MRE"],
                                                         range=[TEAL, SAFFRON]), legend=alt.Legend(title=None)),
            tooltip=[alt.Tooltip("annee:O", title="Année"), alt.Tooltip("segment:N", title="Segment"),
                     alt.Tooltip("arrivees:Q", title="Arrivées", format=",.0f")])
        labels = alt.Chart(k.reset_index()[["annee", "total_arrivees"]]).mark_text(
            dy=-8, color=INK, fontSize=11, fontWeight=600).encode(
            x=alt.X("annee:O", title=None), y=alt.Y("total_arrivees:Q", title=None),
            text=alt.Text("total_arrivees:Q", format=".3s"))
        show(bars + labels, 340)

        c1, c2 = st.columns(2)
        with c1:
            section("Croissance annuelle", "Variation du total des arrivées d'une année à l'autre.")
            g = k.reset_index()[["annee", "croissance"]].dropna()
            g["sens"] = g["croissance"].apply(lambda v: "hausse" if v >= 0 else "baisse")
            show(alt.Chart(g).mark_bar().encode(
                x=alt.X("annee:O", title=None, axis=alt.Axis(labelAngle=0)),
                y=alt.Y("croissance:Q", title=None, axis=alt.Axis(format="%")),
                color=alt.Color("sens:N", scale=alt.Scale(domain=["hausse", "baisse"], range=[TEAL, BRICK]),
                                legend=None),
                tooltip=[alt.Tooltip("annee:O", title="Année"),
                         alt.Tooltip("croissance:Q", title="Variation", format="+.1%")]), 260)
        with c2:
            section("Concentration des marchés", "Part des 5 premiers marchés dans les touristes étrangers.")
            if conc is not None:
                show(alt.Chart(conc).mark_line(point=True, color=SAFFRON, strokeWidth=3).encode(
                    x=alt.X("annee:O", title=None, axis=alt.Axis(labelAngle=0)),
                    y=alt.Y("part_top5:Q", title=None, axis=alt.Axis(format="%"),
                            scale=alt.Scale(zero=False)),
                    tooltip=[alt.Tooltip("annee:O", title="Année"),
                             alt.Tooltip("part_top5:Q", title="Part du top 5", format=".1%")]), 260)
        q = frame("/qualite")
        if q is not None:
            with st.expander("Qualité des données"):
                st.dataframe(q, hide_index=True, use_container_width=True)

# ----------------------------------------------------------------------------- Marchés
with t_mkt:
    kpi = frame("/kpi")
    names, _ = get("/markets")
    if kpi is not None and names and len(names) > 3:
        years = [int(a) for a in kpi["annee"]]
        section("Classement des marchés", "Arrivées par nationalité pour l'année choisie.")
        c1, c2 = st.columns([3, 1])
        annee = c1.select_slider("Année", options=years, value=pre if pre in years else years[-1])
        n = c2.slider("Marchés affichés", 3, len(names), min(8, len(names)))
        top = frame("/markets/top", annee=annee, n=n)
        if top is not None:
            top = top.copy()
            top["label"] = top.apply(lambda r: f"{fr(r['arrivees'])}  ({pct(r['part_marche'], 1)})", axis=1)
            vmax = float(top["arrivees"].max()) * 1.35
            base = alt.Chart(top).encode(y=alt.Y("nationalite:N", sort="-x", title=None))
            b = base.mark_bar(color=TEAL, cornerRadiusEnd=3).encode(
                x=alt.X("arrivees:Q", title=None, scale=alt.Scale(domain=[0, vmax]),
                        axis=alt.Axis(format="~s")),
                tooltip=[alt.Tooltip("nationalite:N", title="Marché"),
                         alt.Tooltip("arrivees:Q", title="Arrivées", format=",.0f"),
                         alt.Tooltip("part_marche:Q", title="Part des étrangers", format=".1%")])
            t = base.mark_text(align="left", dx=5, color=INK, fontSize=12).encode(
                x=alt.X("arrivees:Q", title=None), text="label:N")
            show(b + t, 34 * len(top) + 40)

        section("Trajectoires", "Comparez l'évolution de plusieurs marchés.")
        default = list(top["nationalite"].head(3)) if top is not None else names[:3]
        pick = st.multiselect("Marchés", names, default=default)
        mode = st.radio("Affichage", ["Indice (base 100 la première année)", "Arrivées"], horizontal=True)
        parts = []
        for nom in pick:
            s, _ = get(f"/series/{nom}")
            if s:
                parts.append(pd.DataFrame(s))
        if parts:
            d = pd.concat(parts)
            d = d.sort_values(["nationalite", "annee"])
            if mode.startswith("Indice"):
                d["valeur"] = d.groupby("nationalite")["arrivees"].transform(lambda s: s / s.iloc[0] * 100)
                ytitle = "Indice (base 100)"
            else:
                d["valeur"] = d["arrivees"]
                ytitle = "Arrivées"
            show(alt.Chart(d).mark_line(point=True, strokeWidth=2.5).encode(
                x=alt.X("annee:O", title=None, axis=alt.Axis(labelAngle=0)),
                y=alt.Y("valeur:Q", title=ytitle, axis=alt.Axis(format="~s")),
                color=alt.Color("nationalite:N", title=None),
                tooltip=[alt.Tooltip("nationalite:N", title="Marché"), alt.Tooltip("annee:O", title="Année"),
                         alt.Tooltip("arrivees:Q", title="Arrivées", format=",.0f")]), 340)

        cl = frame("/clusters")
        if cl is not None:
            section("Fiche des marchés", f"Indicateurs calculés avant le choc de {choc}.")
            tbl = cl.sort_values("moyenne_pre", ascending=False)
            st.dataframe(pd.DataFrame({
                "Marché": tbl["nationalite"], "Segment": tbl["segment"],
                "Arrivées moyennes": tbl["moyenne_pre"].map(fr),
                "Croissance annuelle": tbl["cagr_pre"].map(lambda v: pct(v, 1, True)),
                "Volatilité": tbl["volatilite"].map(lambda v: pct(v, 0)),
                f"Variation {choc}": tbl["choc"].map(lambda v: pct(v, 0, True))}),
                hide_index=True, use_container_width=True)

# ----------------------------------------------------------------------------- Segmentation
with t_seg:
    cl = frame("/clusters")
    if cl is not None:
        info, _ = get("/ml/summary")
        segs = list(cl.groupby("segment")["moyenne_pre"].mean().sort_values(ascending=False).index)
        palette = {s: seg_color(s) for s in segs}
        if info:
            note(f"Le K-Means regroupe les marchés en <b>{info['k_retenu']} segments</b> selon leur taille, leur "
                 f"croissance, leur volatilité et leur réaction au choc (silhouette {info['silhouette']}). "
                 "Avec 11 marchés seulement, ces groupes sont à lire comme des profils indicatifs.", "warn")
        section("Carte des marchés", "Les marchés proches ont des trajectoires semblables (axes issus d'une ACP).")
        base = alt.Chart(cl).encode(x=alt.X("pc1:Q", title="Axe 1"), y=alt.Y("pc2:Q", title="Axe 2"))
        pts = base.mark_circle(size=240, opacity=0.9).encode(
            color=alt.Color("segment:N", scale=alt.Scale(domain=segs, range=[palette[s] for s in segs]),
                            legend=alt.Legend(title=None)),
            tooltip=[alt.Tooltip("nationalite:N", title="Marché"), alt.Tooltip("segment:N", title="Segment"),
                     alt.Tooltip("moyenne_pre:Q", title="Arrivées moyennes", format=",.0f"),
                     alt.Tooltip("cagr_pre:Q", title="Croissance annuelle", format="+.1%")])
        txt = base.mark_text(dy=-15, fontSize=11, color=INK).encode(text="nationalite:N")
        show(pts + txt, 420)

        section("Profil de chaque segment")
        cols = st.columns(len(segs))
        for col, seg in zip(cols, segs):
            g = cl[cl["segment"] == seg]
            members = ", ".join(html.escape(x) for x in sorted(g["nationalite"]))
            col.markdown(
                f'<div class="seg" style="--c:{palette[seg]}"><h4>{html.escape(seg)}</h4>'
                f'<div class="m">{members}</div>'
                f'<div class="r"><span>Arrivées moyennes</span><b>{fr(g["moyenne_pre"].mean())}</b></div>'
                f'<div class="r"><span>Croissance annuelle</span><b>{pct(g["cagr_pre"].mean(), 1, True)}</b></div>'
                f'<div class="r"><span>Volatilité</span><b>{pct(g["volatilite"].mean(), 0)}</b></div>'
                f'<div class="r"><span>Variation {choc}</span><b>{pct(g["choc"].mean(), 0, True)}</b></div></div>',
                unsafe_allow_html=True)
        search = frame("/clusters/search")
        if search is not None:
            with st.expander("Choix du nombre de segments"):
                show(alt.Chart(search).mark_line(point=True, color=SAFFRON, strokeWidth=3).encode(
                    x=alt.X("k:O", title="Nombre de segments (k)", axis=alt.Axis(labelAngle=0)),
                    y=alt.Y("silhouette:Q", title="Coefficient de silhouette"),
                    tooltip=["k", alt.Tooltip("silhouette:Q", format=".3f")]), 220)
                st.caption("k est retenu parmi 3 et 4 selon la silhouette : k = 2 sépare presque toujours "
                           "les très grands marchés des autres, ce qui est trop pauvre pour décider.")

# ----------------------------------------------------------------------------- Prévision
with t_prev:
    met = frame("/ml/metrics")
    info, _ = get("/ml/summary")
    if met is not None:
        t = met[met["jeu"] == "test"]
        ref = t[t["modele"].str.startswith("Référence")]
        ml = t[~t["modele"].str.startswith("Référence")].sort_values("rmse")
        if len(ref) and len(ml):
            best, base_row = ml.iloc[0], ref.iloc[0]
            if best["rmse"] < base_row["rmse"]:
                note(f"<b>Verdict.</b> Sur l'année test, {html.escape(best['modele'])} fait mieux que la référence "
                     f"naïve (erreur relative {pct(best['wape'], 1)} contre {pct(base_row['wape'], 1)}).")
            else:
                note("<b>Verdict.</b> Aucun modèle ne fait mieux que la référence naïve (répéter la valeur de "
                     f"l'an dernier) : erreur relative {pct(base_row['wape'], 1)} pour la référence contre "
                     f"{pct(best['wape'], 1)} pour {html.escape(best['modele'])}. Sur 11 séries annuelles, "
                     "c'est un résultat attendu : la valeur de l'an dernier est déjà très informative.", "warn")
        c1, c2 = st.columns(2)
        with c1:
            section("Erreur relative par modèle", "Plus la barre est courte, meilleure est la prévision (année test).")
            w = t.copy()
            w["type"] = w["modele"].apply(lambda m: "Référence" if m.startswith("Référence") else "Modèle")
            show(alt.Chart(w).mark_bar(cornerRadiusEnd=3).encode(
                y=alt.Y("modele:N", sort="x", title=None),
                x=alt.X("wape:Q", title=None, axis=alt.Axis(format="%")),
                color=alt.Color("type:N", scale=alt.Scale(domain=["Référence", "Modèle"], range=[SAFFRON, TEAL]),
                                legend=alt.Legend(title=None)),
                tooltip=[alt.Tooltip("modele:N", title="Modèle"), alt.Tooltip("wape:Q", title="Erreur", format=".1%")]),
                260)
        with c2:
            pred = frame("/ml/predictions", jeu="test")
            section("Observé et prévu", "Les points proches de la diagonale sont bien prévus.")
            if pred is not None:
                pred = pred[(pred["arrivees"] > 0) & (pred["prevision"] > 0)]
                lo = float(pred[["arrivees", "prevision"]].min().min())
                hi = float(pred[["arrivees", "prevision"]].max().max())
                diag = pd.DataFrame({"x": [lo, hi], "y": [lo, hi]})
                sc = alt.Chart(pred).mark_circle(size=110, color=TEAL, opacity=0.85).encode(
                    x=alt.X("arrivees:Q", scale=alt.Scale(type="log"), title="Observé"),
                    y=alt.Y("prevision:Q", scale=alt.Scale(type="log"), title="Prévu"),
                    tooltip=[alt.Tooltip("nationalite:N", title="Marché"),
                             alt.Tooltip("arrivees:Q", title="Observé", format=",.0f"),
                             alt.Tooltip("prevision:Q", title="Prévu", format=",.0f")])
                line = alt.Chart(diag).mark_line(color=BRICK, strokeDash=[5, 4]).encode(
                    x=alt.X("x:Q", scale=alt.Scale(type="log"), title="Observé"),
                    y=alt.Y("y:Q", scale=alt.Scale(type="log"), title="Prévu"))
                show(sc + line, 260)

        with st.expander("Détail des erreurs"):
            d = met.copy()
            d["Jeu"] = d["jeu"].map({"test": f"Test ({meta['annee_test']})", "stress": f"Résistance ({choc})"})
            st.dataframe(pd.DataFrame({
                "Modèle": d["modele"], "Jeu": d["Jeu"], "RMSE": d["rmse"].map(fr), "MAE": d["mae"].map(fr),
                "R²": d["r2"].map(lambda v: f"{v:.3f}".replace(".", ",")), "Erreur relative": d["wape"].map(pct)}),
                hide_index=True, use_container_width=True)
            st.caption("Séparation temporelle : apprentissage avant l'année test, puis test de résistance sur "
                       f"{choc}. Aucun modèle appris sur la période normale ne peut anticiper un choc extérieur.")

    fc = frame("/ml/forecast")
    if fc is not None and "scenario" in fc.columns:
        section(f"Scénarios de reprise pour {int(fc['annee'].iloc[0])}",
                "Hypothèses de travail, pas une prévision statistique : chaque marché regagne une part de l'écart "
                f"entre son niveau de {choc} et celui de {pre}.")
        nom = st.radio("Scénario", ["prudent", "central", "optimiste"], index=1, horizontal=True,
                       format_func=lambda s: {"prudent": "Prudent (25 %)", "central": "Central (50 %)",
                                              "optimiste": "Optimiste (75 %)"}[s])
        d = fc[fc["scenario"] == nom].sort_values("niveau_reference", ascending=False)
        b0 = alt.Chart(d).encode(y=alt.Y("nationalite:N", sort=list(d["nationalite"]), title=None))
        ref_bar = b0.mark_bar(size=20, color="#D5E3E5").encode(
            x=alt.X("niveau_reference:Q", title=None, axis=alt.Axis(format="~s")),
            tooltip=[alt.Tooltip("nationalite:N", title="Marché"),
                     alt.Tooltip("niveau_reference:Q", title=f"Niveau {pre}", format=",.0f")])
        fc_bar = b0.mark_bar(size=9, color=TEAL).encode(
            x=alt.X("prevision:Q", title=None),
            tooltip=[alt.Tooltip("nationalite:N", title="Marché"),
                     alt.Tooltip("prevision:Q", title="Scénario", format=",.0f")])
        show(ref_bar + fc_bar, 30 * len(d) + 40)
        st.caption(f"Barre claire : niveau {pre}. Barre foncée : niveau du scénario.")
        st.dataframe(pd.DataFrame({
            "Marché": d["nationalite"], str(choc): d["derniere_valeur"].map(fr),
            "Scénario": d["prevision"].map(fr), str(pre): d["niveau_reference"].map(fr),
            f"Part du niveau {pre}": (d["prevision"] / d["niveau_reference"]).map(lambda v: pct(v, 0))}),
            hide_index=True, use_container_width=True)
    imp = frame("/ml/importance")
    if imp is not None:
        with st.expander("Variables les plus utiles au modèle"):
            show(alt.Chart(imp).mark_bar(color=SAFFRON).encode(
                y=alt.Y("variable:N", sort="-x", title=None), x=alt.X("importance:Q", title="Importance")), 200)

# ----------------------------------------------------------------------------- Pipeline Spark
with t_pipe:
    section("Chaîne de traitement", "Chaque étape est exécutée par Spark dans le backend.")
    st.markdown(
        '<div class="flow">'
        '<div class="step"><b>1. Collecte</b><span>Fichier XLSX de data.gov.ma converti en CSV</span></div>'
        '<div class="arrow">→</div>'
        '<div class="step"><b>2. Streaming</b><span>Structured Streaming : un lot par année</span></div>'
        '<div class="arrow">→</div>'
        '<div class="step"><b>3. Spark SQL</b><span>Nettoyage, jointures, agrégations</span></div>'
        '<div class="arrow">→</div>'
        '<div class="step"><b>4. MLlib</b><span>K-Means et régression</span></div>'
        '<div class="arrow">→</div>'
        '<div class="step"><b>5. Application</b><span>API FastAPI et interface</span></div></div>',
        unsafe_allow_html=True)

    st.markdown("**Lancer les traitements**")
    for col, (label, step) in zip(st.columns(4), [
            ("Convertir le fichier", "collect"), ("Prétraiter (Spark SQL)", "preprocess"),
            ("Entraîner (MLlib)", "ml"), ("Tout recalculer", "all")]):
        if col.button(label, use_container_width=True, key=f"job_{step}",
                      type="primary" if step == "all" else "secondary"):
            _, err = call("POST", f"/jobs/{step}")
            if err:
                st.warning(err)
            else:
                st.toast(f"Tâche « {label} » lancée")

    LABELS = {"collect": "Conversion du fichier", "preprocess": "Prétraitement Spark SQL",
              "ml": "Entraînement MLlib", "all": "Prétraitement + entraînement"}

    def jobs_panel():
        jobs, _ = call("GET", "/jobs")
        if not jobs:
            st.caption("Aucune tâche lancée pour l'instant.")
            return
        rows = ""
        for step, j in jobs.items():
            etat = j.get("etat", "")
            cls = {"terminé": "ok", "en cours": "run", "erreur": "err"}.get(etat, "")
            debut, fin = j.get("debut"), j.get("fin")
            duree = ""
            if debut and fin:
                duree = f"{(pd.to_datetime(fin) - pd.to_datetime(debut)).total_seconds():.0f} s"
            rows += (f"<tr><td>{LABELS.get(step, step)}</td><td><span class='pill {cls}'>{html.escape(etat)}</span></td>"
                     f"<td>{str(debut or '')[11:19]}</td><td>{duree}</td>"
                     f"<td>{html.escape(str(j.get('message') or ''))}</td></tr>")
        st.markdown("<table class='jobs'><tr><th>Étape</th><th>État</th><th>Début</th><th>Durée</th>"
                    f"<th>Message</th></tr>{rows}</table>", unsafe_allow_html=True)
        running = any(j.get("etat") == "en cours" for j in jobs.values())
        if st.session_state.get("job_running") and not running:
            st.session_state["job_running"] = False
            st.cache_data.clear()
            st.rerun()      # tâche terminée : toute la page se recharge avec les nouveaux résultats
        st.session_state["job_running"] = running

    st.fragment(run_every="2s")(jobs_panel)()

    section("Flux en temps réel", "Rejoue l'arrivée des données année par année dans Structured Streaming.")
    s1, s2, s3 = st.columns([1, 1, 2])
    delay = s3.slider("Secondes entre deux lots (1 lot = 1 année)", 1, 10, 3)
    if s1.button("Démarrer le flux", type="primary", use_container_width=True):
        _, err = call("POST", "/stream/start", params={"delay": delay})
        if err:
            st.warning(err)
        else:
            st.toast("Flux démarré")
    if s2.button("Arrêter le flux", use_container_width=True):
        call("POST", "/stream/stop")

    def live_panel():
        status, err = call("GET", "/stream/status")
        if err:
            st.info(err)
            return
        if status.get("erreur"):
            st.error(f"La requête de streaming s'est arrêtée : {status['erreur']}")
        kpi_grid([("Requête de streaming", "active" if status["actif"] else "arrêtée", "", ""),
                  ("Lots déposés", str(status["fichiers_deposes"]), "", ""),
                  ("Années ingérées", str(status["annees_traitees"]), "", "")])
        if status["kpi"]:
            d = pd.DataFrame(status["kpi"])
            show(alt.Chart(d).mark_bar(color=TEAL, cornerRadiusTopLeft=3, cornerRadiusTopRight=3).encode(
                x=alt.X("annee:O", title=None, axis=alt.Axis(labelAngle=0)),
                y=alt.Y("total_arrivees:Q", title=None, axis=alt.Axis(format="~s")),
                tooltip=[alt.Tooltip("annee:O", title="Année"),
                         alt.Tooltip("total_arrivees:Q", title="Arrivées", format=",.0f"),
                         alt.Tooltip("dernier_lot:Q", title="Lot")]), 300)

    st.fragment(run_every="2s")(live_panel)()

# ----------------------------------------------------------------------------- Requêtes SQL
with t_sql:
    section("Requêtes Spark SQL", "Lecture seule sur les tables calculées par Spark.")
    EXAMPLES = {
        f"Top 10 des marchés en {pre}":
            f"SELECT nationalite, arrivees, ROUND(part_marche * 100, 1) AS part_pct\nFROM serie_marches\n"
            f"WHERE annee = {pre}\nORDER BY arrivees DESC\nLIMIT 10",
        f"Marchés les plus touchés en {choc}":
            f"SELECT nationalite, lag1 AS avant, arrivees AS apres,\n"
            f"       ROUND((arrivees / lag1 - 1) * 100, 1) AS variation_pct\nFROM serie_marches\n"
            f"WHERE annee = {choc} AND lag1 > 0\nORDER BY variation_pct\nLIMIT 11",
        "Part des MRE par année":
            "SELECT annee, total_arrivees, mre, ROUND(part_mre * 100, 1) AS part_mre_pct\n"
            "FROM kpi_annee\nORDER BY annee",
        "Segments de marchés":
            "SELECT segment, COUNT(*) AS marches, ROUND(AVG(cagr_pre) * 100, 1) AS croissance_pct\n"
            "FROM ml_clusters\nGROUP BY segment\nORDER BY croissance_pct DESC",
    }
    choix = st.selectbox("Exemples", list(EXAMPLES))
    query = st.text_area("Requête", EXAMPLES[choix], height=150, key=f"q_{choix}")
    if st.button("Exécuter sur Spark", type="primary"):
        res, err = call("POST", "/sql", json={"query": query})
        if err:
            st.error(err)
        else:
            out = pd.DataFrame(res["lignes"], columns=res["colonnes"])
            st.caption(f"{len(out)} ligne(s)")
            st.dataframe(out, hide_index=True, use_container_width=True)
            st.download_button("Télécharger en CSV", out.to_csv(index=False).encode("utf-8"),
                               "resultat.csv", "text/csv")

st.caption("Projet Processus décisionnel Big Data · Apache Spark · données ouvertes data.gov.ma")
