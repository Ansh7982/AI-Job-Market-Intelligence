# 🚀 AI Job Market Intelligence Platform

An end-to-end Data Engineering and Generative AI project that collects real-time job market data, processes it through a modern lakehouse architecture, and provides AI-powered insights through a Streamlit dashboard.

---

## 📌 Project Overview

This project analyzes job market trends by ingesting job postings from external APIs, processing them using real-time streaming technologies, storing them in a data lake, and enabling semantic search through a Retrieval-Augmented Generation (RAG) pipeline.

The platform helps users discover:

* In-demand skills
* Trending job roles
* Salary insights
* Job market trends
* AI-powered question answering on job data

---

## 🏗️ Architecture

```text
Jobs API
   ↓
Kafka
   ↓
Spark Streaming
   ↓
S3 Bronze
   ↓
S3 Silver
   ↓
S3 Gold
   ↓
Airflow
   ↓
Athena
   ↓
RAG Pipeline
      ├── ChromaDB
      └── Ollama / Llama 3.2
   ↓
Streamlit Dashboard
```

---

## ⚙️ Tech Stack

### Data Ingestion

* Python
* Jobs API
* Apache Kafka

### Data Processing

* Apache Spark Streaming

### Data Storage

* Amazon S3 Bronze Layer
* Amazon S3 Silver Layer
* Amazon S3 Gold Layer

### Workflow Orchestration

* Apache Airflow

### Analytics

* Amazon Athena

### Generative AI

* ChromaDB
* Ollama
* Llama 3.2
* RAG (Retrieval-Augmented Generation)

### Frontend

* Streamlit

---

## 📂 Data Lake Layers

### Bronze Layer

Stores raw job market data directly from APIs.

### Silver Layer

Contains cleaned, validated, and transformed datasets.

### Gold Layer

Contains business-ready datasets optimized for analytics and reporting.

---

## 🤖 RAG Pipeline

The RAG system enables users to query job market data using natural language.

### Components

* ChromaDB for vector storage
* Ollama for local LLM inference
* Llama 3.2 as the language model
* Embedding generation for semantic search

Example Questions:

* What skills are most demanded for Data Engineers?
* Which cities have the highest demand for AI Engineers?
* What are the top-paying technologies this month?

---

## 📊 Features

✅ Real-Time Data Ingestion

✅ Kafka-Based Streaming Architecture

✅ Spark Streaming Processing

✅ Lakehouse Architecture (Bronze → Silver → Gold)

✅ Automated Workflows with Airflow

✅ Athena-Based Analytics

✅ RAG-Powered AI Assistant

✅ Interactive Streamlit Dashboard

---

## 🚀 Getting Started

### Clone Repository

```bash
git clone https://github.com/yourusername/ai-job-market-intelligence.git
cd ai-job-market-intelligence
```

### Create Virtual Environment

```bash
python -m venv .venv
```

### Activate Environment

Windows:

```bash
.venv\Scripts\activate
```

### Install Dependencies

```bash
pip install -r requirements.txt
```

### Run Streamlit Dashboard

```bash
streamlit run app.py
```

---

## 🔒 Environment Variables

Create a `.env` file:

```env
ADZUNA_APP_ID=YOUR_APP_ID
ADZUNA_APP_KEY=YOUR_APP_KEY

AWS_ACCESS_KEY_ID=YOUR_ACCESS_KEY
AWS_SECRET_ACCESS_KEY=YOUR_SECRET_KEY
AWS_REGION=ap-south-1
```

---

## 📈 Future Enhancements

* Real-time dashboards with WebSockets
* Skill demand forecasting
* Salary prediction models
* Multi-source job ingestion
* Cloud deployment using AWS

---

## 👨‍💻 Author

**Ansh Singh**

Aspiring Data Engineer | AI Engineer

Passionate about building scalable data pipelines, real-time streaming systems, and Generative AI applications.

### Connect With Me

* LinkedIn: https://linkedin.com/in/your-linkedin
* GitHub: https://github.com/your-github

---

⭐ If you found this project useful, consider giving it a star!
