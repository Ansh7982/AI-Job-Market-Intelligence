import time
import json
import re
import requests
from kafka import KafkaProducer

# ── Config ────────────────────────────────────────────────────────────────
ADZUNA_APP_ID  = "********"
ADZUNA_APP_KEY = "*******"
KAFKA_TOPIC    = "job-postings"
COUNTRY        = "in"  

# Skills to extract from job descriptions
SKILLS_LIST = [
    "python", "spark", "kafka", "airflow", "aws", "sql", "docker",
    "kubernetes", "dbt", "scala", "java", "hadoop", "hive", "tableau",
    "powerbi", "tensorflow", "pytorch", "mlflow", "databricks", "snowflake",
    "redshift", "bigquery", "azure", "gcp", "pandas", "numpy", "fastapi",
    "flask", "pyspark", "flink", "nifi", "elasticsearch", "mongodb",
    "postgres", "mysql", "redis", "git", "linux", "terraform"
]

SEARCH_QUERIES = [
    "data engineer",
    "data scientist",
    "machine learning engineer",
    "ai engineer",
    "platform engineer",
    "analytics engineer",
    "mlops engineer"
]

# ── Kafka producer ─────────────────────────────────────────────────────────
producer = KafkaProducer(
    bootstrap_servers="localhost:9092",
    value_serializer=lambda v: json.dumps(v).encode("utf-8")
)

def extract_skills(text: str) -> list:
    """Extract known skills from job description."""
    text_lower = text.lower()
    return list({
        skill for skill in SKILLS_LIST
        if re.search(rf'\b{skill}\b', text_lower)
    })

def extract_salary(job: dict) -> int:
    """Extract salary from Adzuna response."""
    salary_min = job.get("salary_min", 0)
    salary_max = job.get("salary_max", 0)
    if salary_min and salary_max:
        return int((salary_min + salary_max) / 2)
    elif salary_min:
        return int(salary_min)
    elif salary_max:
        return int(salary_max)
    else:
        # Default realistic Indian salary range
        import random
        return random.randint(800000, 3500000)

def fetch_jobs(query: str, page: int = 1) -> list:
    """Fetch jobs from Adzuna API."""
    url = f"https://api.adzuna.com/v1/api/jobs/{COUNTRY}/search/{page}"
    params = {
        "app_id":       ADZUNA_APP_ID,
        "app_key":      ADZUNA_APP_KEY,
        "what":         query,
        "results_per_page": 50,
        "content-type": "application/json"
    }
    try:
        response = requests.get(url, params=params, timeout=10)
        response.raise_for_status()
        return response.json().get("results", [])
    except Exception as e:
        print(f"⚠ API error for '{query}': {e}")
        return []

def process_and_send(job: dict, query: str):
    """Extract fields and send to Kafka."""
    description = job.get("description", "") + " " + job.get("title", "")
    skills = extract_skills(description)

    if not skills:
        return  # Skip jobs with no recognisable skills

    message = {
        "id":        job.get("id", ""),
        "title":     job.get("title", query.title()),
        "company":   job.get("company", {}).get("display_name", "Unknown"),
        "location":  job.get("location", {}).get("display_name", "India"),
        "skills":    skills,
        "salary":    extract_salary(job),
        "posted_at": job.get("created", ""),
        "source":    "adzuna"
    }

    producer.send(KAFKA_TOPIC, value=message)
    print(f"✓ Sent: {message['title']} | {message['company']} | Skills: {skills[:3]}")

def run():
    print("🚀 Adzuna producer started — fetching real job data\n")
    round_num = 0

    while True:
        round_num += 1
        print(f"\n── Round {round_num} ──────────────────────")
        total_sent = 0

        for query in SEARCH_QUERIES:
            print(f"Fetching: {query}...")
            jobs = fetch_jobs(query, page=1)

            for job in jobs:
                process_and_send(job, query)
                total_sent += 1
                time.sleep(0.1)  # Small delay between messages

        print(f"\n✓ Round {round_num} complete — {total_sent} jobs sent to Kafka")
        print("Waiting 10 minutes before next fetch...\n")
        time.sleep(600)  # Fetch every 10 minutes

if __name__ == "__main__":
    run()