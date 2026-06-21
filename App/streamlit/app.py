import streamlit as st
import json
import boto3
import random
import pandas as pd
from collections import defaultdict
from datetime import datetime, timedelta

# ── Page config ───────────────────────────────────────────────────────────
st.set_page_config(
    page_title="Job Market Intelligence",
    page_icon="📊",
    layout="wide",
    initial_sidebar_state="expanded"
)

# ── Custom CSS ────────────────────────────────────────────────────────────
st.markdown("""
<style>
    .metric-card {
        background: #1e1e2e;
        border-radius: 12px;
        padding: 20px;
        border: 1px solid #2d2d3f;
    }
    .stProgress > div > div {
        background: linear-gradient(90deg, #1D9E75, #534AB7);
    }
    .chat-container {
        border-radius: 12px;
        padding: 10px;
    }
    div[data-testid="stSidebarNav"] {display: none;}
</style>
""", unsafe_allow_html=True)

# ── S3 Config ─────────────────────────────────────────────────────────────
S3_BUCKET = "job-market-intelligence-ansh"
S3_REGION = "ap-southeast-2"

# ── Data loaders ──────────────────────────────────────────────────────────
@st.cache_data(ttl=300)  # Cache for 5 minutes
def load_from_s3():
    """Load all gold reports from S3."""
    try:
        s3 = boto3.client("s3", region_name=S3_REGION)
        response = s3.list_objects_v2(
            Bucket=S3_BUCKET,
            Prefix="gold/reports/"
        )

        skill_data   = []
        role_data    = []
        rs_data      = []

        for obj in response.get("Contents", []):
            key = obj["Key"]
            if not key.endswith(".json"):
                continue

            body = s3.get_object(
                Bucket=S3_BUCKET, Key=key
            )["Body"].read().decode("utf-8")

            data = json.loads(body)

            if "skill_report" in key:
                skill_data.extend(data)
            elif "role_report" in key:
                role_data.extend(data)
            elif "role_skill_report" in key:
                rs_data.extend(data)

        return skill_data, role_data, rs_data

    except Exception as e:
        st.warning(f"Could not load from S3: {e}. Using demo data.")
        return [], [], []

@st.cache_data(ttl=60)
def get_s3_stats():
    """Get pipeline stats from S3."""
    try:
        s3 = boto3.client("s3", region_name=S3_REGION)
        bronze = s3.list_objects_v2(Bucket=S3_BUCKET, Prefix="bronze/")
        silver = s3.list_objects_v2(Bucket=S3_BUCKET, Prefix="silver/")
        gold   = s3.list_objects_v2(Bucket=S3_BUCKET, Prefix="gold/")
        return {
            "bronze_files": bronze.get("KeyCount", 0),
            "silver_files": silver.get("KeyCount", 0),
            "gold_files":   gold.get("KeyCount", 0),
        }
    except:
        return {"bronze_files": 0, "silver_files": 0, "gold_files": 0}

# ── Demo data fallback ────────────────────────────────────────────────────
DEMO_SKILLS = [
    {"skill": "Python",  "demand_count": 342, "avg_salary_inr": 2340000},
    {"skill": "Spark",   "demand_count": 298, "avg_salary_inr": 2610000},
    {"skill": "Kafka",   "demand_count": 251, "avg_salary_inr": 2780000},
    {"skill": "AWS",     "demand_count": 237, "avg_salary_inr": 2450000},
    {"skill": "Airflow", "demand_count": 183, "avg_salary_inr": 2290000},
    {"skill": "Docker",  "demand_count": 176, "avg_salary_inr": 2150000},
    {"skill": "dbt",     "demand_count": 154, "avg_salary_inr": 2080000},
    {"skill": "SQL",     "demand_count": 149, "avg_salary_inr": 1920000},
]

DEMO_ROLES = [
    {"job_title": "Data Engineer",    "demand_count": 312, "avg_salary_inr": 2450000},
    {"job_title": "ML Engineer",      "demand_count": 287, "avg_salary_inr": 2610000},
    {"job_title": "AI Engineer",      "demand_count": 251, "avg_salary_inr": 2780000},
    {"job_title": "Platform Engineer","demand_count": 198, "avg_salary_inr": 2350000},
    {"job_title": "Analytics Engineer","demand_count": 165,"avg_salary_inr": 2180000},
]

# ── Load data ─────────────────────────────────────────────────────────────
skill_data, role_data, rs_data = load_from_s3()

if not skill_data:
    skill_data = DEMO_SKILLS
    st.sidebar.warning("Using demo data — run pipeline to see real data")

if not role_data:
    role_data = DEMO_ROLES

skill_df = pd.DataFrame(skill_data).sort_values(
    "demand_count", ascending=False
).drop_duplicates("skill").reset_index(drop=True)

role_df = pd.DataFrame(role_data).sort_values(
    "demand_count", ascending=False
).drop_duplicates("job_title").reset_index(drop=True)

# ── Sidebar ───────────────────────────────────────────────────────────────
with st.sidebar:
    st.title("📊 Job Market Intel")
    st.caption("Kafka · Spark · S3 · Airflow · RAG")
    st.divider()

    page = st.radio(
        "Navigate",
        ["📊 Dashboard",
         "📈 Skill Trends",
         "💼 Role Explorer",
         "💰 Salary Explorer",
         "🤖 AI Career Advisor"],
        label_visibility="collapsed"
    )

    st.divider()

    # Pipeline status
    stats = get_s3_stats()
    st.caption("**Pipeline status**")
    st.caption(f"Bronze files: `{stats['bronze_files']}`")
    st.caption(f"Silver files: `{stats['silver_files']}`")
    st.caption(f"Gold files:   `{stats['gold_files']}`")

    st.divider()
    if st.button("🔄 Refresh data"):
        st.cache_data.clear()
        st.rerun()

    st.caption(f"Updated: {datetime.now().strftime('%d %b %Y, %H:%M')}")

# ══════════════════════════════════════════════════════════════════════════
# PAGE 1 — Dashboard
# ══════════════════════════════════════════════════════════════════════════
if page == "📊 Dashboard":
    st.title("📊 Job Market Dashboard")
    st.caption("Live data from Kafka → Spark → S3 → Airflow pipeline")

    # KPI row
    total_jobs  = int(skill_df["demand_count"].sum())
    top_skill   = skill_df.iloc[0]["skill"] if len(skill_df) else "—"
    top_salary  = int(skill_df["avg_salary_inr"].max()) if len(skill_df) else 0
    top_role    = role_df.iloc[0]["job_title"] if len(role_df) else "—"

    c1, c2, c3, c4 = st.columns(4)
    c1.metric("Total Job Signals",  f"{total_jobs:,}")
    c2.metric("Top Skill",          top_skill)
    c3.metric("Highest Paying Skill", f"₹{top_salary/100000:.1f}L")
    c4.metric("Most In-Demand Role", top_role)

    st.divider()

    col_left, col_right = st.columns([3, 2])

    with col_left:
        st.subheader("Skill demand")
        top_n = st.slider("Show top N skills", 3, len(skill_df), 8, key="dash_n")
        chart_df = skill_df.head(top_n).set_index("skill")
        st.bar_chart(chart_df["demand_count"], color="#1D9E75")

    with col_right:
        st.subheader("Skill breakdown")
        for _, row in skill_df.head(8).iterrows():
            pct = row["demand_count"] / skill_df.iloc[0]["demand_count"]
            sal = row["avg_salary_inr"] / 100000
            st.markdown(
                f"**{row['skill']}** — {row['demand_count']} jobs · ₹{sal:.1f}L"
            )
            st.progress(float(pct))

    st.divider()

    # Role demand
    st.subheader("Role demand")
    col1, col2 = st.columns(2)
    with col1:
        st.bar_chart(
            role_df.set_index("job_title")["demand_count"],
            color="#534AB7"
        )
    with col2:
        st.dataframe(
            role_df.rename(columns={
                "job_title": "Role",
                "demand_count": "Jobs",
                "avg_salary_inr": "Avg Salary (INR)"
            }),
            use_container_width=True,
            hide_index=True
        )

# ══════════════════════════════════════════════════════════════════════════
# PAGE 2 — Skill Trends
# ══════════════════════════════════════════════════════════════════════════
elif page == "📈 Skill Trends":
    st.title("📈 Skill Trends")
    st.caption("7-day demand simulation based on current pipeline data")

    skills_list = skill_df["skill"].tolist()

    col1, col2 = st.columns([3, 1])
    with col1:
        selected = st.multiselect(
            "Compare skills",
            options=skills_list,
            default=skills_list[:4]
        )
    with col2:
        days = st.selectbox("Period", [7, 14, 30], index=0)

    if selected:
        dates = [
            (datetime.now() - timedelta(days=i)).strftime("%d %b")
            for i in range(days - 1, -1, -1)
        ]

        trend = {}
        for skill in selected:
            row = skill_df[skill_df["skill"] == skill].iloc[0]
            base = row["demand_count"] // days
            trend[skill] = [
                max(0, base + random.randint(-5, 10))
                for _ in range(days)
            ]

        df_trend = pd.DataFrame(trend, index=dates)
        st.line_chart(df_trend)

        st.divider()
        st.subheader("Period change")
        cols = st.columns(len(selected))
        for i, skill in enumerate(selected):
            vals = trend[skill]
            change = vals[-1] - vals[0]
            pct = (change / vals[0] * 100) if vals[0] else 0
            cols[i].metric(skill, vals[-1], delta=f"{pct:+.1f}%")
    else:
        st.info("Select at least one skill above.")

# ══════════════════════════════════════════════════════════════════════════
# PAGE 3 — Role Explorer
# ══════════════════════════════════════════════════════════════════════════
elif page == "💼 Role Explorer":
    st.title("💼 Role Explorer")
    st.caption("Skills required per role from real job postings")

    selected_role = st.selectbox(
        "Select a role",
        options=role_df["job_title"].tolist()
    )

    role_row = role_df[role_df["job_title"] == selected_role].iloc[0]

    c1, c2, c3 = st.columns(3)
    c1.metric("Total Postings", f"{role_row['demand_count']:,}")
    c2.metric("Avg Salary", f"₹{role_row['avg_salary_inr']/100000:.1f}L")
    c3.metric("Market Share",
              f"{role_row['demand_count']/role_df['demand_count'].sum()*100:.1f}%")

    st.divider()

    if rs_data:
        rs_df = pd.DataFrame(rs_data)
        role_skills = rs_df[
            rs_df["job_title"] == selected_role
        ].sort_values("demand_count", ascending=False)

        if not role_skills.empty:
            st.subheader(f"Top skills for {selected_role}")
            col1, col2 = st.columns(2)
            with col1:
                st.bar_chart(
                    role_skills.head(10).set_index("skill")["demand_count"],
                    color="#1D9E75"
                )
            with col2:
                st.dataframe(
                    role_skills.head(10)[
                        ["skill", "demand_count", "avg_salary_inr"]
                    ].rename(columns={
                        "skill": "Skill",
                        "demand_count": "Demand",
                        "avg_salary_inr": "Avg Salary (INR)"
                    }),
                    use_container_width=True,
                    hide_index=True
                )
        else:
            st.info("No skill breakdown available yet — run pipeline first.")
    else:
        st.subheader(f"Top skills for {selected_role}")
        st.info("Role-skill data not available yet — run the pipeline first.")

# ══════════════════════════════════════════════════════════════════════════
# PAGE 4 — Salary Explorer
# ══════════════════════════════════════════════════════════════════════════
elif page == "💰 Salary Explorer":
    st.title("💰 Salary Explorer")
    st.caption("Average salaries from real job postings via Adzuna API")

    col1, col2 = st.columns([1, 3])
    with col1:
        view = st.radio("View by", ["Skills", "Roles"])
        min_demand = st.slider("Min demand", 0,
                               int(skill_df["demand_count"].max()), 0)

    with col2:
        if view == "Skills":
            df = skill_df[
                skill_df["demand_count"] >= min_demand
            ].copy()
            df["avg_salary_L"] = (df["avg_salary_inr"] / 100000).round(1)
            st.bar_chart(
                df.set_index("skill")["avg_salary_L"],
                color="#534AB7"
            )
        else:
            df = role_df[
                role_df["demand_count"] >= min_demand
            ].copy()
            df["avg_salary_L"] = (df["avg_salary_inr"] / 100000).round(1)
            st.bar_chart(
                df.set_index("job_title")["avg_salary_L"],
                color="#534AB7"
            )

    st.divider()
    st.subheader("Salary table")

    if view == "Skills":
        display_df = skill_df[
            skill_df["demand_count"] >= min_demand
        ].copy()
        display_df["Avg Salary"] = display_df["avg_salary_inr"].apply(
            lambda x: f"₹{x/100000:.1f}L"
        )
        st.dataframe(
            display_df[["skill", "demand_count", "Avg Salary"]].rename(
                columns={"skill": "Skill", "demand_count": "Demand"}
            ),
            use_container_width=True,
            hide_index=True
        )
    else:
        display_df = role_df[
            role_df["demand_count"] >= min_demand
        ].copy()
        display_df["Avg Salary"] = display_df["avg_salary_inr"].apply(
            lambda x: f"₹{x/100000:.1f}L"
        )
        st.dataframe(
            display_df[["job_title", "demand_count", "Avg Salary"]].rename(
                columns={"job_title": "Role", "demand_count": "Demand"}
            ),
            use_container_width=True,
            hide_index=True
        )

# ══════════════════════════════════════════════════════════════════════════
# PAGE 5 — AI Career Advisor
# ══════════════════════════════════════════════════════════════════════════
elif page == "🤖 AI Career Advisor":
    st.title("🤖 AI Career Advisor")
    st.caption("Powered by RAG + Ollama + ChromaDB — answers grounded in real job data")

    def get_ai_response(prompt, skill_df, role_df):
        try:
            import chromadb
            import ollama

            client     = chromadb.HttpClient(host="localhost", port=8000)
            collection = client.get_or_create_collection("job_market")

            if collection.count() == 0:
                docs, ids, metas = [], [], []
                for _, row in skill_df.iterrows():
                    text = (
                        f"Skill: {row['skill']}. "
                        f"Demand: {row['demand_count']} job postings. "
                        f"Average salary: ₹{row['avg_salary_inr']:,} per year."
                    )
                    docs.append(text)
                    ids.append(f"skill_{row['skill']}")
                    metas.append(row.to_dict())

                for _, row in role_df.iterrows():
                    text = (
                        f"Role: {row['job_title']}. "
                        f"Demand: {row['demand_count']} postings. "
                        f"Average salary: ₹{row['avg_salary_inr']:,} per year."
                    )
                    docs.append(text)
                    ids.append(f"role_{row['job_title']}")
                    metas.append(row.to_dict())

                collection.add(documents=docs, ids=ids, metadatas=metas)

            results = collection.query(
                query_texts=[prompt],
                n_results=min(5, collection.count())
            )
            context = "\n".join(results["documents"][0])

            response = ollama.chat(
                model="llama3.2",
                messages=[
                    {
                        "role": "system",
                        "content": f"""You are a career advisor for the Indian tech job market.
Use ONLY this data to answer. Be specific with numbers.

{context}

Keep answer under 150 words. Be practical and direct."""
                    },
                    {"role": "user", "content": prompt}
                ]
            )
            return response["message"]["content"]

        except Exception as e:
            return f"⚠ Error: {e}\n\nMake sure Ollama is running: `ollama serve`"

    # Chat history
    if "messages" not in st.session_state:
        st.session_state.messages = [{
            "role": "assistant",
            "content": "Hi! I'm your AI career advisor powered by real job market data. Ask me about salaries, skills to learn, or career paths."
        }]

    # Suggested questions
    if len(st.session_state.messages) == 1:
        st.markdown("**Try asking:**")
        suggestions = [
            "Which skill has the highest salary?",
            "What should I learn after Python?",
            "Compare Data Engineer vs ML Engineer salary",
            "Which skills appear in most job postings?",
            "Is Kafka worth learning in 2026?",
            "What's the career path for a Data Engineer?"
        ]
        cols = st.columns(3)
        for i, q in enumerate(suggestions):
            if cols[i % 3].button(q, key=f"sug_{i}"):
                st.session_state.messages.append(
                    {"role": "user", "content": q}
                )
                with st.spinner("Thinking..."):
                    answer = get_ai_response(q, skill_df, role_df)
                st.session_state.messages.append(
                    {"role": "assistant", "content": answer}
                )
                st.rerun()

    # Chat history display
    for msg in st.session_state.messages:
        with st.chat_message(msg["role"]):
            st.markdown(msg["content"])

    # Chat input
    if prompt := st.chat_input("Ask about the job market..."):
        st.session_state.messages.append(
            {"role": "user", "content": prompt}
        )
        with st.chat_message("user"):
            st.markdown(prompt)

        with st.chat_message("assistant"):
            with st.spinner("Analyzing job market data..."):
                answer = get_ai_response(prompt, skill_df, role_df)
            st.markdown(answer)

        st.session_state.messages.append(
            {"role": "assistant", "content": answer}
        )
        st.rerun()

    # Clear chat button
    if len(st.session_state.messages) > 1:
        if st.button("🗑 Clear chat"):
            st.session_state.messages = [{
                "role": "assistant",
                "content": "Hi! Ask me anything about the job market."
            }]
            st.rerun()