import pandas as pd
import streamlit as st
@st.cache_data
def load(section):
    names=["Orbit Lab","Studio North","The Daily Cut","Tide Films","Lunar Radio","Motion Works","Atlas Science","Horizon TV","Frame One","Pixel Kitchen","Chroma","Story Co"]
    rows=[]
    for j,r in enumerate(["IN","US","CA","GB"]):
        for i,n in enumerate(names):
            v=[894,753,654,515,447,401,320,266,198,175,136,106][i]*(j+1)*1000000
            rows.append(dict(region=r,channel_title=n,category_name=n,total_views=v,total_likes=int(v*(.023+i*.01)),total_comments=int(v*(.003+i*.001)),total_videos=32+(i*31)%90,trending_date_parsed=f"2018-05-{i+1:02d}"))
    return pd.DataFrame(rows)
