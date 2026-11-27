"""Minimal Streamlit dashboard on the SAME driver machine as streaming SQLite."""
import json
import os
import sqlite3
from pathlib import Path
import pandas as pd
import streamlit as st

st.set_page_config(page_title='Wikipedia Real-Time Monitoring', layout='wide')
st.title('Wikipedia Edit Monitoring')
st.caption('ST153 · Streaming 1-minute windows (UTC) · Snapshot analytics')
DB = os.getenv('STREAM_DB', 'results/streaming.sqlite')
BATCH = os.getenv('BATCH_DASHBOARD', 'dashboard/batch_results.json')

@st.fragment(run_every='10s')
def live_panel():
    st.subheader('Aktivitas penyuntingan (live)')
    if not Path(DB).exists():
        st.info('Belum ada hasil Streaming. Jalankan scripts/streaming_analysis.py.')
        return
    con = sqlite3.connect(DB)
    try:
        window_df = pd.read_sql_query('''SELECT window_start,window_end,wiki,total_edits,bot_edits,bot_ratio
                                           FROM wiki_windows ORDER BY window_start DESC LIMIT 5000''', con)
    except Exception as e:
        st.warning(f'Database belum siap: {e}')
        return
    finally:
        con.close()
    if window_df.empty:
        st.info('Belum ada window yang ditulis.')
        return
    latest = window_df['window_start'].max()
    recent = window_df[window_df['window_start'] == latest].sort_values('total_edits', ascending=False)
    st.caption(f'Window terbaru: {latest} UTC; data agregasi dapat berubah sampai watermark lewat')
    col1,col2,col3 = st.columns(3)
    col1.metric('Edit pada window terbaru', int(recent['total_edits'].sum()))
    col2.metric('Wiki aktif', int(recent['wiki'].nunique()))
    col3.metric('Rasio bot (tertimbang)', f"{100 * recent['bot_edits'].sum()/max(int(recent['total_edits'].sum()),1):.1f}%")
    st.dataframe(recent[['wiki','total_edits','bot_edits','bot_ratio']], use_container_width=True, hide_index=True)
    history = (window_df.groupby('window_start',as_index=False)['total_edits'].sum()
               .sort_values('window_start').tail(60).set_index('window_start'))
    st.line_chart(history)

live_panel()
st.subheader('Snapshot: halaman populer dan anomali')
if Path(BATCH).exists():
    result = json.loads(Path(BATCH).read_text(encoding='utf-8'))
    st.write(f"Ambang spike: k = {result.get('threshold_k', 'N/A')} edit per 5 menit, p99 = {result.get('p99', 'N/A')}")
    a,b = st.columns(2)
    with a:
        st.markdown('**Top halaman idwiki**')
        st.dataframe(pd.DataFrame(result.get('top_pages_idwiki',[])), hide_index=True, use_container_width=True)
    with b:
        st.markdown('**5-minute edit spikes (top 100, snapshot)**')
        st.dataframe(pd.DataFrame(result.get('spikes_top100',[])), hide_index=True, use_container_width=True)
else:
    st.info('Snapshot analytics belum ada. Jalankan scripts/rdd_analysis.py lalu scripts/df_sql_analysis.py.')
