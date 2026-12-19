from html import escape
import os
import pandas as pd
import plotly.express as px
import streamlit as st

st.set_page_config(page_title="TubeInsights",page_icon="▶",layout="wide")
demo=os.getenv("TUBE_DEMO")=="1"
if demo:
    from demo_data import load
else:
    from database import load

def html(s):
    st.markdown(s,unsafe_allow_html=True)

def esc(s):
    return escape(str(s))

def fmt(n):
    if pd.isna(n): return "—"
    for limit,label in [(1e9,"B"),(1e6,"M"),(1e3,"K")]:
        if abs(n)>=limit: return f"{n/limit:.2f}".rstrip("0").rstrip(".")+label
    return f"{n:,.0f}"

from pathlib import Path
html("<style>"+Path(__file__).with_name("theme.css").read_text(encoding="utf-8")+"</style>")
html(f"""<div class="banner"><div class="brand"><span class="logo"><i></i><i></i><i></i></span>TubeInsights</div>
<div class="tag">{'Demo · Synthetic data' if demo else 'AWS &nbsp; / &nbsp; Sydney'}</div></div>""")
pages=["Channel duel","Market trends","Categories","Data health","AI Assistant","Pipeline"]
page=st.segmented_control("Explore",pages,default=pages[0],label_visibility="collapsed") or pages[0]
names={"IN":"India","US":"United States","CA":"Canada","GB":"United Kingdom","FR":"France","MX":"Mexico","KR":"South Korea","JP":"Japan","DE":"Germany","RU":"Russia"}
def country(r): return names.get(r,r)
def title(t,s): html(f'<div class="head">{esc(t)}</div><div class="sub">{esc(s)}</div>')
def cards(items):
    for col,(key,val,note) in zip(st.columns(len(items)),items):
        col.markdown(f'<div class="tile"><div class="kicker">{esc(key)}</div><div class="big">{esc(val)}</div><div class="small">{esc(note)}</div></div>',unsafe_allow_html=True)
if page=="Pipeline":
    import monitor
    monitor.show(demo,html,esc,title,cards)
    st.stop()
if page=="AI Assistant":
    import assistant
    assistant.show(demo,load,html,esc,title,country)
    st.stop()
section=["Channels","Daily","Categories","Daily"][pages.index(page)]
try:
    data=load(section).copy()
except Exception as err:
    import traceback
    traceback.print_exc()
    st.error(f"Could not load {section} ({type(err).__name__}). Check the AWS profile, table and query result location.")
    st.stop()
data=data.dropna(subset=["region"])
data["region"]=data.region.astype(str).str.upper()
metrics={"Views":"total_views","Likes":"total_likes","Comments":"total_comments","Videos":"total_videos"}
metrics={k:v for k,v in metrics.items() if v in data}
for field in metrics.values(): data[field]=pd.to_numeric(data[field],errors="coerce")
if section!="Channels":
    data["date"]=pd.to_datetime(data.trending_date_parsed,errors="coerce").dt.date
    data=data.dropna(subset=["date"])
if data.empty or "Views" not in metrics:
    st.warning("No usable rows. Check the selected Gold table.");st.stop()
regions=sorted(data.region.unique())
def ranking(d,key,m,label,a=None,b=None):
    rows=d.dropna(subset=[m]).nlargest(10,m)
    scale=max(1,rows[m].max()) if len(rows) else 1
    s=f'<div class="panel"><div class="ptitle">{esc(label)}</div>'
    for i,(_,r) in enumerate(rows.iterrows(),1):
        name=esc(r[key]);color="#97aaff" if r[key]==a else "#45d5bb" if r[key]==b else "#546fae"
        s+=f'<div class="rank"><span class="small">{i:02}</span><span class="clip" title="{name}">{name}</span><div class="track"><div class="fill" style="width:{100*r[m]/scale:.3f}%;background:{color}"></div></div><b style="text-align:right">{fmt(r[m])}</b></div>'
    html(s+"</div>")
def plot(fig):
    fig.update_layout(template="plotly_dark",paper_bgcolor="#131c2c",plot_bgcolor="#131c2c",font_color="#ccd8ef",height=345,margin=dict(l=10,r=20,t=20,b=10),legend=dict(orientation="h",y=1.14),hovermode="x unified")
    st.plotly_chart(fig,width="stretch",theme=None,config={"displayModeBar":False})
def choose_region(slot):
    return slot.selectbox("Region",regions,index=regions.index("IN") if "IN" in regions else 0,format_func=country,key="region_"+section)
if page=="Channel duel":
    title("Channel duel","Compare two channels in one market. Rankings cover all available trending dates.")
    channels=data.dropna(subset=["channel_title"]).copy()
    if channels.empty: st.warning("No channel titles.");st.stop()
    c1,c2,c3,c4=st.columns([1.1,1,1.3,1.3])
    region=choose_region(c1)
    label=c2.selectbox("Rank by",list(metrics))
    m=metrics[label]
    df=channels[channels.region==region].sort_values(m,ascending=False).drop_duplicates("channel_title")
    opts=list(df.channel_title)
    if not opts: st.warning("No channels for this region.");st.stop()
    a=c3.selectbox("First channel",opts)
    b=c4.selectbox("Second channel",[v for v in opts if v!=a] or opts)
    x,y=[df.set_index("channel_title").loc[q] for q in [a,b]]
    def rate(r):
        v=r.total_views
        if pd.isna(v) or v<=0 or pd.isna(r.get("total_likes")):return "—"
        return f"{100*r.total_likes/v:.2f}%"
    cards([("Channels",fmt(len(df)),country(region)),("Highest "+label.lower(),fmt(df.iloc[0][m]),opts[0]),("Likes / views",rate(x),a),("Likes / views",rate(y),b)])
    left,right=st.columns([1.22,1])
    with left: ranking(df,"channel_title",m,"Top 10 by "+label.lower(),a,b)
    with right:
        s=f'<div class="panel"><div class="ptitle">Head to head</div><div class="pair"><b class="clip" style="color:#a7baff">{esc(a)}</b><b class="clip" style="color:#55e1ca">{esc(b)}</b></div>'
        for name,f in metrics.items():
            u,v=x[f],y[f]
            if pd.isna(u) or pd.isna(v):continue
            pct=100*u/(u+v) if u+v else 50
            s+=f'<div class="pair" style="margin:16px 0 6px"><b>{fmt(u)}</b><span class="small">{name}</span><b>{fmt(v)}</b></div><div class="track" style="background:#45d5bb"><div class="fill" style="background:#97aaff;width:{pct:.2f}%"></div></div>'
        if a==b:msg="Only one channel is available."
        elif pd.isna(x[m]) or pd.isna(y[m]):msg="Comparison unavailable."
        elif x[m]==y[m]:msg=f"Both channels have the same recorded {label.lower()}."
        else:msg=f"{a if x[m]>y[m] else b} leads by {fmt(abs(float(x[m])-float(y[m])))} recorded {label.lower()}."
        html(s+f'<div class="call">{esc(msg)}</div></div>')
elif page=="Data health":
    title("Data health","Compare the dates covered by the daily Gold table. This does not measure Lambda or Glue execution status.")
    df=data.groupby("region").agg(first_date=("date","min"),latest_date=("date","max"),days=("date","nunique")).reset_index()
    newest=df.latest_date.max()
    df["days_behind_latest"]=df.latest_date.map(lambda d:(newest-d).days)
    missing=sorted(set(names)-set(regions))
    cards([("Regions",str(len(regions)),"10 expected"),("Latest trending date",str(newest),"Across all markets"),("Regions behind",str(sum(df.days_behind_latest>0)),"Relative to newest date")])
    if missing:st.warning("Missing from daily results — "+", ".join(map(country,missing)))
    st.dataframe(df,hide_index=True,width="stretch")
else:
    trends=page=="Market trends"
    title(page,"Compare daily snapshots across countries." if trends else "Explore category rankings within a selected date range.")
    c1,c2,c3=st.columns([1.5,1,1.4])
    selected=c1.multiselect("Regions",regions,default=regions[:min(3,len(regions))],format_func=country) if trends else [choose_region(c1)]
    label=c2.selectbox("Metric",list(metrics));m=metrics[label]
    df=data[data.region.isin(selected)].sort_values("date")
    if df.empty:st.info("Select at least one region.");st.stop()
    lo,hi=df.date.min(),df.date.max()
    dates=c3.date_input("Trending dates",(lo,hi),min_value=lo,max_value=hi,key=f"{section}{lo}{hi}") if lo<hi else (lo,hi)
    if len(dates)!=2:st.info("Select an end date.");st.stop()
    df=df[df.date.between(*dates)].dropna(subset=[m])
    if df.empty:st.info("No records for these dates.");st.stop()
    if trends:
        peak=df.loc[df[m].idxmax()]
        cards([("Latest date",str(df.date.max()),"In selection"),("Peak "+label.lower(),fmt(peak[m]),country(peak.region)+" · "+str(peak.date)),("Days covered",str(df.date.nunique()),"Across selected regions")])
        plot(px.line(df,x="date",y=m,color="region",markers=len(df)<90,color_discrete_sequence=["#90abff","#ed4961","#43d8be","#9056bf","#dc842c"],labels={"date":"Trending date",m:label}))
    else:
        key="category_name" if "category_name" in df else "category_id"
        d=df.groupby(key,dropna=False)[m].sum().reset_index().sort_values(m,ascending=False)
        l,r=st.columns([1.2,1])
        with l:ranking(d,key,m,"Top categories by "+label.lower())
        with r:
            parts=d.head(6).copy()
            if len(d)>6: parts.loc[len(d)+1]=["Other",d.iloc[6:][m].sum()]
            plot(px.pie(parts,names=key,values=m,hole=.62,color_discrete_sequence=["#899fff","#44d9bd","#f8b871","#c2a3ff","#69bbe5","#fb919c","#647799"]))
st.caption("Views and likes are counts captured on trending dates. Repeated appearances can include the same views. Counts are not new views earned during the period.")
c1,c2=st.columns([1,3])
c1.download_button("Download CSV",df.to_csv(index=False).encode("utf-8-sig"),f"{section}.csv","text/csv")
if c2.button("Refresh from Athena" if not demo else "Refresh sample"):
    load.clear()
    st.rerun()
with st.expander("View filtered rows"):
    st.dataframe(df,hide_index=True,width="stretch")
st.caption("Cached for 30 minutes · Refresh runs the selected report again.")
