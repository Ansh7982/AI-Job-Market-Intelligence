from datetime import datetime
import json
import boto3
import time
from collections import Counter, defaultdict

S3_BUCKET    = "job-market-intelligence-ansh"
S3_REGION    = "ap-southeast-2"
ATHENA_DB    = "job_market"
ATHENA_OUTPUT = f"s3://{S3_BUCKET}/athena-results/"

def run_athena_query(query: str) -> list:
    """Run a query on Athena and return results as list of dicts."""
    athena = boto3.client("athena", region_name=S3_REGION)

    # Start query
    response = athena.start_query_execution(
        QueryString=query,
        QueryExecutionContext={"Database": ATHENA_DB},
        ResultConfiguration={"OutputLocation": ATHENA_OUTPUT}
    )

    query_id = response["QueryExecutionId"]
    print(f"  Query started: {query_id}")

    # Wait for completion
    while True:
        status = athena.get_query_execution(
            QueryExecutionId=query_id
        )["QueryExecution"]["Status"]["State"]

        if status == "SUCCEEDED":
            break
        elif status in ["FAILED", "CANCELLED"]:
            reason = athena.get_query_execution(
                QueryExecutionId=query_id
            )["QueryExecution"]["Status"]["StateChangeReason"]
            raise Exception(f"Athena query failed: {reason}")

        print(f"  Waiting... ({status})")
        time.sleep(2)

    # Get results
    results = athena.get_query_results(
        QueryExecutionId=query_id
    )

    # Parse results
    rows    = results["ResultSet"]["Rows"]
    headers = [col["VarCharValue"] for col in rows[0]["Data"]]

    return [
        {
            headers[i]: col.get("VarCharValue", "")
            for i, col in enumerate(row["Data"])
        }
        for row in rows[1:]
    ]

def generate_gold_reports():
    print("Generating gold reports via Athena...\n")

    today = str(datetime.now().date())
    s3    = boto3.client("s3", region_name=S3_REGION)

    # ── Skill report ──────────────────────────────
    print("Running skill report query...")
    skill_rows = run_athena_query("""
        SELECT
            skill,
            COUNT(*)        AS demand_count,
            AVG(salary)     AS avg_salary_inr
        FROM job_market.silver_skills
        WHERE skill IS NOT NULL
          AND skill != ''
        GROUP BY skill
        ORDER BY demand_count DESC
        LIMIT 20
    """)

    skill_report = [
        {
            "skill":          row["skill"],
            "demand_count":   int(row["demand_count"]),
            "avg_salary_inr": int(float(row["avg_salary_inr"]))
        }
        for row in skill_rows
    ]

    # ── Role report ───────────────────────────────
    print("Running role report query...")
    role_rows = run_athena_query("""
        SELECT
            title           AS job_title,
            COUNT(*)        AS demand_count,
            AVG(salary)     AS avg_salary_inr
        FROM job_market.silver_skills
        WHERE title IS NOT NULL
        GROUP BY title
        ORDER BY demand_count DESC
    """)

    role_report = [
        {
            "job_title":      row["job_title"],
            "demand_count":   int(row["demand_count"]),
            "avg_salary_inr": int(float(row["avg_salary_inr"]))
        }
        for row in role_rows
    ]

    # ── Role-skill report ─────────────────────────
    print("Running role-skill report query...")
    rs_rows = run_athena_query("""
        SELECT
            title           AS job_title,
            skill,
            COUNT(*)        AS demand_count,
            AVG(salary)     AS avg_salary_inr
        FROM job_market.silver_skills
        WHERE skill IS NOT NULL
          AND title IS NOT NULL
        GROUP BY title, skill
        ORDER BY job_title, demand_count DESC
    """)

    role_skill_report = [
        {
            "job_title":      row["job_title"],
            "skill":          row["skill"],
            "demand_count":   int(row["demand_count"]),
            "avg_salary_inr": int(float(row["avg_salary_inr"]))
        }
        for row in rs_rows
    ]

    # ── Save to S3 ────────────────────────────────
    def save_to_s3(key, data):
        s3.put_object(
            Bucket=S3_BUCKET,
            Key=key,
            Body=json.dumps(data, indent=2),
            ContentType="application/json"
        )
        print(f"✓ Saved s3://{S3_BUCKET}/{key} ({len(data)} records)")

    save_to_s3(f"gold/reports/skill_report_{today}.json",      skill_report)
    save_to_s3(f"gold/reports/role_report_{today}.json",       role_report)
    save_to_s3(f"gold/reports/role_skill_report_{today}.json", role_skill_report)

    print(f"\n── Top 5 skills ──")
    for item in skill_report[:5]:
        print(
            f"  {item['skill']:<12} "
            f"{item['demand_count']:>4} jobs  "
            f"₹{item['avg_salary_inr']/100000:.1f}L avg"
        )

    print(f"\n── Roles ──")
    for item in role_report:
        print(
            f"  {item['job_title']:<25} "
            f"{item['demand_count']:>4} jobs  "
            f"₹{item['avg_salary_inr']/100000:.1f}L avg"
        )


# ── Airflow DAG ───────────────────────────────────────────────────────────
try:
    from airflow import DAG
    from airflow.operators.python import PythonOperator

    with DAG(
        dag_id="job_market_daily_pipeline",
        start_date=datetime(2024, 1, 1),
        schedule="@daily",
        catchup=False,
        description="Queries S3 via Athena, generates gold reports"
    ) as dag:

        PythonOperator(
            task_id="generate_gold_reports",
            python_callable=generate_gold_reports
        )

except ImportError:
    pass


# ── Run directly on Windows ───────────────────────────────────────────────
if __name__ == "__main__":
    generate_gold_reports()