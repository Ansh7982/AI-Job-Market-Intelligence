import chromadb
import ollama
import json
import boto3

# ── Config ────────────────────────────────────────────────────────────────
S3_BUCKET = "job-market-intelligence-ansh"
S3_REGION = "ap-southeast-2"

# ── ChromaDB — connects to Docker container ───────────────────────────────
client     = chromadb.HttpClient(host="localhost", port=8000)
collection = client.get_or_create_collection("job_market")


def ingest_from_s3():
    """Load gold reports from S3 and ingest into ChromaDB."""

    if collection.count() > 0:
        print(f"✓ Collection already has {collection.count()} records — skipping ingest")
        return

    s3    = boto3.client("s3", region_name=S3_REGION)
    response = s3.list_objects_v2(
        Bucket=S3_BUCKET,
        Prefix="gold/reports/"
    )

    files = response.get("Contents", [])
    print(f"Found {len(files)} gold report files in S3")

    if not files:
        print("⚠ No gold reports found in S3.")
        print("  Run job_pipeline.py first to generate reports.")
        return

    docs, ids, metas = [], [], []

    for obj in files:
        key = obj["Key"]
        if not key.endswith(".json"):
            continue

        body = s3.get_object(
            Bucket=S3_BUCKET, Key=key
        )["Body"].read().decode("utf-8")

        report = json.loads(body)

        for idx, item in enumerate(report):
            try:
                # Role + Skill report
                if "job_title" in item and "skill" in item:
                    text = (
                        f"Role: {item['job_title']}. "
                        f"Skill: {item['skill']}. "
                        f"Demand: {item['demand_count']} postings. "
                        f"Avg salary: ₹{item['avg_salary_inr']:,}/year."
                    )

                # Role report
                elif "job_title" in item:
                    text = (
                        f"Role: {item['job_title']}. "
                        f"Demand: {item['demand_count']} postings. "
                        f"Avg salary: ₹{item['avg_salary_inr']:,}/year."
                    )

                # Skill report
                else:
                    text = (
                        f"Skill: {item['skill']}. "
                        f"Demand: {item['demand_count']} postings. "
                        f"Avg salary: ₹{item['avg_salary_inr']:,}/year."
                    )

                docs.append(text)
                ids.append(f"{key}_{idx}")
                metas.append({k: str(v) for k, v in item.items()})

            except Exception as e:
                print(f"  Skipped item: {e}")

    if docs:
        collection.add(documents=docs, ids=ids, metadatas=metas)
        print(f"✓ Ingested {collection.count()} records into ChromaDB")
    else:
        print("⚠ No records to ingest")


def refresh_collection():
    """Force re-ingest from S3 — call this after Airflow runs."""
    print("Clearing existing collection...")
    client.delete_collection("job_market")
    global collection
    collection = client.get_or_create_collection("job_market")
    ingest_from_s3()


def ask_advisor(question: str) -> str:
    """Query ChromaDB for context then ask Ollama."""

    if collection.count() == 0:
        return "⚠ No data in ChromaDB. Run ingest_from_s3() first."

    results = collection.query(
        query_texts=[question],
        n_results=min(10, collection.count())
    )

    context = "\n".join(results["documents"][0])

    prompt = f"""You are an AI Career Advisor for the Indian technology job market.

Use ONLY the data below to answer. Never make up numbers.

Job Market Data:
{context}

Question: {question}

Rules:
- Be practical and specific.
- Always mention demand counts and salaries from the data.
- Recommend learning paths when relevant.
- Keep answer under 200 words.
- Format with bullet points when listing multiple items.
"""

    response = ollama.chat(
        model="llama3.2",
        messages=[{"role": "user", "content": prompt}]
    )

    return response["message"]["content"]


def show_summary():
    """Print a quick summary of what's in ChromaDB."""
    print(f"\n── ChromaDB Summary ──────────────────")
    print(f"Total records: {collection.count()}")

    s3 = boto3.client("s3", region_name=S3_REGION)

    # Show top skills from S3
    try:
        response = s3.list_objects_v2(Bucket=S3_BUCKET, Prefix="gold/reports/skill_report")
        files = response.get("Contents", [])
        if files:
            latest = sorted(files, key=lambda x: x["Key"])[-1]
            body = s3.get_object(
                Bucket=S3_BUCKET, Key=latest["Key"]
            )["Body"].read().decode("utf-8")
            skills = json.loads(body)
            print(f"\n── Top 5 skills ──────────────────────")
            for item in skills[:5]:
                print(
                    f"  {item['skill']:<12} "
                    f"{item['demand_count']:>4} jobs  "
                    f"₹{item['avg_salary_inr']/100000:.1f}L avg"
                )
    except Exception as e:
        print(f"Could not load skill summary: {e}")

    print()


if __name__ == "__main__":

    print("🚀 AI Career Advisor — powered by S3 + ChromaDB + Ollama\n")

    # Ingest data from S3
    ingest_from_s3()

    # Show what's loaded
    show_summary()

    print("🤖 Ready — type your question or:\n")
    print("  'refresh' — re-ingest latest S3 data")
    print("  'summary' — show data summary")
    print("  'quit'    — exit\n")

    while True:
        q = input("Ask: ").strip()

        if not q:
            continue

        if q.lower() == "quit":
            print("Goodbye!")
            break

        elif q.lower() == "refresh":
            refresh_collection()
            show_summary()

        elif q.lower() == "summary":
            show_summary()

        else:
            print("\nThinking...\n")
            answer = ask_advisor(q)
            print(answer + "\n")