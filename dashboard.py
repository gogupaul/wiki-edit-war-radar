"""Live view: uv run streamlit run dashboard.py"""

import os
from pathlib import Path

import pandas as pd
import streamlit as st

from radar import report
from radar.processor import connect

DB = Path(os.environ.get("RADAR_DB", "data/radar.db"))
LINK = {"url": st.column_config.LinkColumn("history", display_text="open")}
COLUMNS = ["wiki", "title", "reverts", "users", "last edit", "url"]

st.set_page_config(page_title="Edit war radar", layout="wide")
st.title("Wikimedia edit war radar")


@st.fragment(run_every=5)
def view() -> None:
    if not DB.exists():
        st.info("No data yet")
        return
    db = connect(DB)
    try:
        actors = report.actor_totals(db)
        if not actors:
            st.info("No data yet")
            return
        edits = sum(a["edits"] for a in actors)
        by_actor = {a["actor"]: a["edits"] for a in actors}
        late = db.execute("SELECT COUNT(*) FROM late").fetchone()[0]
        wars = db.execute("SELECT COUNT(*) FROM flagged WHERE kind = 'edit_war'").fetchone()[0]
        cols = st.columns(4)
        cols[0].metric("Edits", f"{edits:,}")
        cols[1].metric("Bot share", f"{by_actor.get('bot', 0) / edits:.1%}")
        cols[2].metric("Edit war pages", wars)
        cols[3].metric("Late events", f"{late:,}")

        st.subheader("Edits per minute")
        minutes = pd.DataFrame(report.per_minute(db))
        minutes["minute (UTC)"] = pd.to_datetime(minutes["window_start"], unit="s")
        st.bar_chart(minutes, x="minute (UTC)", y="edits", color="actor")

        for kind, title in (("edit_war", "Edit wars"), ("revert_burst", "Revert bursts")):
            st.subheader(title)
            pages = report.flagged_pages(db, kind)
            for page in pages:
                page["last edit"] = report.clock(page["last_ts"])
            table = pd.DataFrame(pages, columns=COLUMNS)
            st.dataframe(table, hide_index=True, column_config=LINK)

        st.subheader("Busiest wikis")
        st.dataframe(pd.DataFrame(report.top_wikis(db)), hide_index=True)
    finally:
        db.close()


view()
