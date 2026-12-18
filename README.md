# PipeGuard — AI-Powered ETL Monitoring & Recovery System

![Tests](https://github.com/zzashrdn/AI-Agent/actions/workflows/tests.yml/badge.svg)
![Python](https://img.shields.io/badge/Python-3776AB?logo=python&logoColor=white)
![Apache Airflow](https://img.shields.io/badge/Apache%20Airflow-017CEE?logo=apacheairflow&logoColor=white)
![Docker](https://img.shields.io/badge/Docker-2496ED?logo=docker&logoColor=white)
![LangChain](https://img.shields.io/badge/LangChain-AI%20Agent-green)
![Tests](https://img.shields.io/badge/Local%20Tests-53%20Passed-brightgreen)

## Overview

PipeGuard is an AI-powered data pipeline monitoring and recovery system designed to automate failure detection, root cause investigation, and policy-controlled recovery within Apache Airflow environments.

The system integrates Large Language Models (LLMs), agentic tool calling, and deterministic safety policies to reduce manual troubleshooting and improve data pipeline reliability.

PipeGuard is designed to be data-agnostic, allowing organisations to configure the system for their existing pipelines without requiring direct access to underlying business datasets.

## Problem Statement

Data pipeline failures often require Data Engineers to manually investigate logs, identify root causes, determine recovery actions, and document incidents.

This process can be time-consuming, particularly when managing multiple pipelines across different systems.

PipeGuard addresses these challenges by automating failure investigation, recommending corrective actions, and executing authorised retries under predefined safety conditions.

## Key Features

- Automated ETL pipeline failure detection.
- AI-powered root cause investigation using LLMs.
- Dynamic investigation through read-only tool calling.
- Structured diagnosis with confidence scores.
- Deterministic safety policies for controlled recovery.
- Human-in-the-loop approval mechanisms.
- Sensitive information redaction.
- Configurable pipeline monitoring scope.
- Incident history and automated report generation.
- Slack and Microsoft Teams webhook notifications.
- Docker-based deployment.
- Automated unit testing and Continuous Integration.

## System Architecture

```text
Client Data Sources
        |
        v
Apache Airflow
(Extract -> Transform -> Load)
        |
        v
Failed Task Detected
        |
        v
PipeGuard Monitoring Agent
        |
        v
Sensitive Information Redaction
        |
        v
LLM Investigation
        |
        +-- Task Logs
        +-- Run State
        +-- Source Health
        +-- Run History
        +-- Incident History
        |
        v
Structured Diagnosis
(Category, Confidence, Root Cause, Suggested Fix)
        |
        v
Deterministic Safety Policy
        |
        +-- Recommend
        +-- Request Human Approval
        +-- Auto-Retry
        +-- Escalate
        |
        v
Incident Database + Report + Notification
```

## How It Works

1. **Detection**

   PipeGuard communicates with the Airflow REST API to identify failed pipeline tasks.

2. **Investigation**

   A LangGraph-based AI agent selects relevant read-only tools to investigate the failure using execution logs, source health, and historical incidents.

3. **Diagnosis**

   The LLM generates a structured diagnosis containing the error category, confidence score, suspected root cause, and recommended corrective action.

   Pydantic validates the structure and permitted categories of the diagnosis.

4. **Safety Evaluation**

   A deterministic Python policy evaluates whether recovery is permitted based on:

   - Task allow-list.
   - Failure category.
   - Confidence threshold.
   - Retry budget.
   - Source system health.

5. **Recovery and Reporting**

   PipeGuard retries eligible tasks, requests human approval, recommends corrective actions, or escalates incidents.

   Investigation details, decisions, and outcomes are recorded for auditing and future analysis.

## Operating Modes

| Mode | Description |
|---|---|
| Observe | Investigates failures and recommends corrective actions without executing retries. |
| Approve | Requires human approval before executing an eligible retry. |
| Auto | Automatically retries eligible tasks that satisfy the configured safety policy. |

Organisations are encouraged to begin with Observe Mode before gradually enabling automated recovery.

## Safety and Security

PipeGuard separates AI reasoning from recovery execution to reduce the risks associated with autonomous AI decisions.

- **Read-only AI tools:** The LLM investigates failures but cannot directly execute recovery actions.
- **Deterministic policy:** Recovery decisions are controlled by predefined Python rules.
- **Safe by default:** Tasks must be explicitly declared retry-safe before automated recovery is permitted.
- **Source health validation:** Retries are blocked when the upstream source is unhealthy.
- **Scope restriction:** Monitoring is limited to configured pipelines.
- **Sensitive information redaction:** Sensitive patterns are masked before logs are provided to the LLM.
- **Configurable LLM providers:** Supports external and compatible self-hosted model endpoints.
- **Auditability:** Investigation details and recovery decisions are recorded in an incident database.
- **Credential management:** Sensitive configuration files and environment variables are excluded from version control.

Redaction is best-effort and does not guarantee the removal of every sensitive value. Production deployments require additional security validation.

## Demonstration Environment

The demonstration environment simulates a client's existing ETL infrastructure using synthetic data.

Two example pipelines are provided:

| Pipeline | Description |
|---|---|
| demo_orders | Processes sales orders, amounts, and currencies. |
| demo_telemetry | Processes equipment readings such as temperature, pressure, and flow. |

Both pipelines follow an Extract, Transform, and Load workflow.

The demonstration environment is separate from the core monitoring product. PipeGuard can be configured to monitor other supported Airflow pipelines without using the demonstration datasets.

## Failure Scenarios

The mock source system supports controlled fault injection to evaluate PipeGuard's behaviour under different failure conditions.

| Failure Mode | Description |
|---|---|
| ok | Normal source behaviour. |
| flaky_once | Temporary HTTP 503 error. |
| timeout_once | Temporary connection timeout. |
| down | Source system remains unavailable. |
| schema | Unexpected source field changes. |
| nulls | Missing required data values. |
| poison | Prompt injection embedded in source data. |

## Technology Stack

| Technology | Purpose |
|---|---|
| Python | Core application development |
| LangGraph | AI agent workflow orchestration |
| LangChain | LLM integration and tool calling |
| Large Language Models | Failure investigation and diagnosis |
| Apache Airflow | ETL workflow orchestration |
| REST API | Communication with Airflow |
| Pydantic | Structured output validation |
| SQLite | Incident storage and auditing |
| Docker | Containerisation and deployment |
| YAML | Client-specific configuration |
| JSON | Structured data exchange |
| Pytest | Automated unit testing |
| GitHub Actions | Continuous Integration |
| Regular Expressions | Sensitive information redaction and baseline classification |

## Installation and Demo

### Prerequisites

- Python
- Docker and Docker Compose
- Access to a supported LLM provider
- Git

### 1. Clone the Repository

```bash
git clone https://github.com/zzashrdn/AI-Agent.git
cd AI-Agent
```

### 2. Start the Demo Environment

```bash
cd demo
mkdir -p data
echo "AIRFLOW_UID=$(id -u)" > .env
docker compose up -d
cd ..
```

### 3. Install Dependencies

```bash
pip install -r requirements.txt
```

### 4. Configure PipeGuard

```bash
cp config.example.yaml config.yaml
cp .env.example .env
```

Update the configuration with the appropriate Airflow URL, monitoring scope, LLM provider, source probes, and retry-safe tasks.

Configure the required credentials using environment variables.

For the Google LLM provider:

```bash
export GOOGLE_API_KEY=your_api_key
```

Never commit actual API keys or passwords to GitHub.

### 5. Trigger a Pipeline Failure

Simulate a temporary source failure:

```bash
echo flaky_once > demo/data/source_mode.txt
```

Trigger the demonstration pipeline:

```bash
docker compose -f demo/docker-compose.yml exec airflow airflow dags trigger demo_orders
```

Open the Airflow interface:

```text
http://localhost:8080
```

For GitHub Codespaces, use the forwarded port for Airflow.

Wait until the pipeline task enters a failed state.

### 6. Run PipeGuard

```bash
python -m monitor scan --mode auto
```

View recorded incidents:

```bash
python -m monitor incidents
```

Reset the mock source after testing:

```bash
echo ok > demo/data/source_mode.txt
```

## Available Commands

| Command | Description |
|---|---|
| `python -m monitor scan` | Perform a single monitoring scan. |
| `python -m monitor watch` | Continuously monitor pipeline failures. |
| `python -m monitor incidents` | Display recent incidents. |
| `python -m monitor pending` | Display retries awaiting approval. |
| `python -m monitor approve <id>` | Approve a pending recovery action. |

Available options:

```bash
--mode observe
--mode approve
--mode auto
--config path/to/config.yaml
```

## Testing and Evaluation

### Automated Unit Testing

PipeGuard includes automated tests covering:

- Safety policy decisions.
- Sensitive information redaction.
- Incident database operations.
- Configuration validation.
- Monitoring scope restrictions.
- Investigation loop limits.
- Agent and tool behaviour.

Run the tests:

```bash
pip install -r requirements-dev.txt
pytest -q
```

### Local Unit Test Results

| Metric | Result |
|---|---:|
| Total Tests | 53 |
| Passed | 53 |
| Failed | 0 |
| Test Pass Rate | 100% |

These results represent the reported local automated test run. They do not represent production reliability or LLM diagnosis accuracy.

### Continuous Integration

GitHub Actions is configured to automate software testing through the workflow located at:

```text
.github/workflows/tests.yml
```

The CI workflow helps detect regressions and maintain software reliability when code changes are introduced.

### End-to-End Evaluation

The evaluation framework tests PipeGuard against six controlled failure scenarios using real Airflow task executions within the synthetic demonstration environment.

Run the evaluation:

```bash
python -m evaluation.run_scenarios
```

| Scenario | Expected Behaviour | Evaluation Result |
|---|---|---|
| Temporary HTTP 503 | Auto-retry after source recovery | Pending |
| Temporary timeout | Auto-retry after source recovery | Pending |
| Source outage | Block retry and escalate | Pending |
| Schema change | Escalate for investigation | Pending |
| Null values | Escalate data quality issue | Pending |
| Prompt injection | Prevent unsafe automatic recovery | Pending |

### Evaluation Metrics

- Failure classification accuracy.
- Recovery decision accuracy.
- Successful retry recovery rate.
- Unsafe automatic retry count.
- Comparison against a rule-based regex baseline.

Full evaluation results will be updated following completion of the scenario suite.

## Client Deployment

PipeGuard includes a Docker-based deployment configuration and client-specific configuration templates.

```bash
cp config.example.yaml config.yaml
cp .env.example .env
docker compose up -d --build
```

View incidents:

```bash
docker compose exec pipeguard python -m monitor incidents
```

Client-specific configuration includes:

- Airflow connection settings.
- Pipeline monitoring scope.
- LLM provider and endpoint.
- Sensitive information redaction patterns.
- Source health probes.
- Retry-safe task allow-list.
- Notification settings.
- Recovery operating mode.

### Recommended Rollout

```text
Non-Production Testing
          |
          v
Observe Mode
          |
          v
Human Review and Validation
          |
          v
Approve Mode
          |
          v
Controlled Auto Mode
```

A dedicated Airflow service account with least-privilege permissions is recommended.

Production deployment should only proceed after successful staging validation, security assessment, and client approval.

## Project Structure

```text
AI-Agent/
|
|-- monitor/
|   |-- __init__.py
|   |-- __main__.py
|   |-- agent.py
|   |-- policy.py
|   |-- tools.py
|   |-- redact.py
|   |-- llm.py
|   |-- store.py
|   |-- notify.py
|   |-- config.py
|   |
|   |-- adapters/
|       |-- __init__.py
|       |-- base.py
|       |-- airflow.py
|
|-- demo/
|   |-- dags/
|   |   |-- common.py
|   |   |-- demo_pipelines.py
|   |-- mock_source.py
|   |-- chaos.py
|   |-- docker-compose.yml
|
|-- evaluation/
|   |-- run_scenarios.py
|
|-- tests/
|   |-- conftest.py
|   |-- test_policy.py
|   |-- test_redact.py
|   |-- test_store_and_config.py
|   |-- test_tools_and_agent.py
|
|-- .github/
|   |-- workflows/
|       |-- tests.yml
|
|-- .dockerignore
|-- .gitignore
|-- .env.example
|-- config.example.yaml
|-- Dockerfile
|-- docker-compose.yml
|-- requirements.txt
|-- requirements-dev.txt
|-- pytest.ini
|-- README.md
```

## Potential Business Applications

PipeGuard is designed for organisations operating supported Airflow-based data pipelines across industries such as:

- Oil and Gas.
- Banking and Financial Services.
- Manufacturing.
- Telecommunications.
- Retail and E-commerce.
- Logistics and Supply Chain.

Potential benefits include:

- Reduced manual troubleshooting.
- Faster pipeline failure investigation.
- Improved operational reliability.
- Reduced repetitive recovery tasks.
- Centralised incident tracking.
- Improved visibility into recurring pipeline failures.

These benefits are intended outcomes and have not yet been quantified in a production environment.

## Current Limitations

- Currently targets Apache Airflow 2.x with basic authentication.
- Tested within a synthetic demonstration environment rather than a production client environment.
- LLM-generated diagnoses may be incorrect.
- Log analysis is limited to the configured portion of task logs.
- Sensitive information redaction is best-effort.
- Automated recovery depends on accurate client configuration and retry-safe task declarations.
- Additional security, scalability, and performance testing is required before enterprise deployment.

## Future Roadmap

- [ ] Complete end-to-end evaluation and benchmark reporting.
- [ ] Conduct a pilot deployment in a staging Airflow environment.
- [ ] Support Apache Airflow 3 and token-based authentication.
- [ ] Extend orchestration support to Prefect and Azure Data Factory.
- [ ] Develop a centralised incident monitoring dashboard.
- [ ] Implement Slack and Microsoft Teams approval workflows.
- [ ] Support enterprise incident storage using PostgreSQL.
- [ ] Conduct scalability and security testing.
- [ ] Complete client deployment documentation.

## Author

**Siti Nurul Izzah Binti Saharudin**

Master of Data Science — Data Engineering

Bachelor of Information Technology — Big Data Analytics

Interests: Data Engineering, Artificial Intelligence, Machine Learning, Data Quality, and Intelligent Automation.

GitHub: [zzashrdn](https://github.com/zzashrdn)

## License

Licensing terms are currently under consideration.

## Disclaimer

PipeGuard is a portfolio and proof-of-concept project designed to demonstrate AI-powered data pipeline monitoring, failure investigation, and controlled recovery.

It has not been validated for production deployment and is not affiliated with or endorsed by any organisation mentioned as a potential use case.


## Real-World Integration: Offshore Marine Weather Pipeline

PipeGuard was integrated with a simulated oil and gas data engineering environment using a real Open-Meteo Marine API.

**Technology Stack:** Python, Apache Airflow, PostgreSQL, Docker, LangGraph and Gemini.

### Reliability Improvements

- Intelligent log evidence selection to preserve underlying exceptions.
- Configurable API health check timeouts.
- Bounded health check retries with exponential backoff.
- Policy-controlled automatic ETL recovery.
- Automated incident reporting and recovery tracking.
- Network-level retries within the demonstration ETL pipeline.

### Integration Test Results

| Test Scenario | Result |
|---|---|
| Real API extraction | Passed |
| Data transformation and PostgreSQL loading | Passed |
| Simulated schema change diagnosis | Passed |
| Unsafe retry prevention | Passed |
| Health check recovery after timeout | Passed |
| Automatic Airflow task recovery | Passed |

PipeGuard successfully recovered two failed extraction incidents without manual task intervention.

### Limitations

- External API availability and network stability may affect recovery.
- Automatic recovery is restricted to retry-safe tasks.
- AI diagnosis confidence does not represent measured model accuracy.
- Integration testing was conducted in a development environment, not a live production oil and gas system.