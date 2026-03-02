# Multi-Kafka Demo

Multi-agent demos showcasing different patterns for agent communication: A2A protocol, Kafka events, and Blackboard architecture.

> Presented at **Kafka Meetup - February 26, 2026**

## Architecture Overview

```
┌─────────────────────────────────────────────────────────────────────────────┐
│                           Three Communication Patterns                       │
├─────────────────────────────────────────────────────────────────────────────┤
│                                                                             │
│  1. BLACKBOARD (Kafka)           2. PURE A2A (HTTP)      3. KAFKA + A2A     │
│  ┌─────────────────────┐         ┌──────────────┐        ┌──────────────┐   │
│  │   Kafka Topic       │         │   Registry   │        │   Registry   │   │
│  │   (blackboard)      │         └──────┬───────┘        └──────┬───────┘   │
│  └──────────┬──────────┘                │                       │           │
│             │                    ┌──────┴───────┐        ┌──────┴───────┐   │
│      ┌──────┴──────┐             │  LoanDecision│        │    Kafka     │   │
│      │             │             │    Agent     │        │   Topics     │   │
│  ┌───┴───┐   ┌─────┴────┐       └──────┬───────┘        └──────┬───────┘   │
│  │Customer│   │   Loan   │         A2A │ A2A                   │           │
│  │  Info  │   │ Reviewer │       ┌─────┴─────┐          ┌──────┴──────┐    │
│  │ Agent  │   │  Agent   │       │           │          │             │    │
│  └────────┘   └──────────┘   ┌───┴───┐ ┌─────┴───┐  ┌───┴───┐  ┌──────┴──┐ │
│                              │ Risk  │ │ Credit  │  │ Risk  │  │ Credit  │ │
│                              │Assess │ │ Check   │  │Assess │  │ Check   │ │
│                              └───────┘ └─────────┘  └───────┘  └─────────┘ │
│                                                                             │
└─────────────────────────────────────────────────────────────────────────────┘
```

## Modules

| Module | Pattern | Communication | Use Case |
|--------|---------|---------------|----------|
| `customer_loan_blackboard_multipass` | Blackboard | Kafka topics | Multi-pass processing with shared state |
| `customer_loan_multi_a2a_agents` | A2A Protocol | HTTP JSON-RPC | Direct agent-to-agent calls |
| `kafka_a2a_events` | Event-Driven | Kafka + A2A Registry | Fan-out, aggregation, loose coupling |

## Quick Start

### Prerequisites

- Python 3.12+
- Docker & Docker Compose
- [uv](https://github.com/astral-sh/uv) package manager
- AWS credentials (for Bedrock LLM)

### Installation

```bash
# Clone and install dependencies
git clone <repo-url>
cd multi-kafka-demo
uv venv
source .venv/bin/activate
uv sync
```

### 1. Blackboard Pattern (Kafka)

```bash
# Start everything with Docker
docker-compose -f docker-compose.blackboard.yml up -d --build

# Test
curl -X POST http://localhost:8000/loans/submit-request -H "Content-Type: application/json" -d '{"customer_id": "CUST_001", "loan_summary": "Home loan for $50,000"}'

# View Kafka UI
open http://localhost:8090
```

### 2. Pure A2A (HTTP)

```bash
# Terminal 1: A2A Registry
uv run a2a-registry serve --port 9100

# Terminal 2-4: Start agents
PYTHONPATH=src .venv/bin/python -m customer_loan_multi_a2a_agents.run_risk_assessor
PYTHONPATH=src .venv/bin/python -m customer_loan_multi_a2a_agents.run_credit_check
PYTHONPATH=src .venv/bin/python -m customer_loan_multi_a2a_agents.run_loan_decision

# Terminal 5: Run demo
PYTHONPATH=src .venv/bin/python -m customer_loan_multi_a2a_agents.clients.demo_client
```

### 3. Kafka + A2A Events

```bash
# Start Kafka
docker-compose -f docker-compose.kafka-a2a.yml up -d

# Terminal 1: A2A Registry
uv run a2a-registry serve --port 9100

# Terminal 2-4: Start agents
PYTHONPATH=src .venv/bin/python -m kafka_a2a_events.services.risk_assessor
PYTHONPATH=src .venv/bin/python -m kafka_a2a_events.services.credit_check_agent
PYTHONPATH=src .venv/bin/python -m kafka_a2a_events.services.loan_decision

# Terminal 5: Run demo
PYTHONPATH=src .venv/bin/python -m kafka_a2a_events.demo_client
```

## Project Structure

```
multi-kafka-demo/
├── src/
│   ├── customer_loan_blackboard_multipass/  # Kafka blackboard pattern
│   ├── customer_loan_multi_a2a_agents/      # Pure A2A HTTP agents
│   └── kafka_a2a_events/                    # Kafka + A2A hybrid
├── docker-compose.blackboard.yml            # Blackboard demo (Kafka + App)
├── docker-compose.kafka.yml                 # Standalone Kafka
├── docker-compose.kafka-a2a.yml             # Kafka for A2A events demo
├── docker-compose.a2a.yml                   # Pure A2A agents (Docker)
├── Dockerfile.blackboard                    # Blackboard app image
├── Dockerfile.a2a                           # A2A agents image
└── pyproject.toml
```

## Ports Reference

| Service | Port |
|---------|------|
| Blackboard API | 8000 |
| Kafka | 9092 |
| Kafka UI | 8090 |
| A2A Registry | 9100 |
| RiskAssessor (A2A) | 9201 |
| LoanDecision (A2A) | 9202 |
| CreditCheck (A2A) | 9203 |
| RiskAssessor (Kafka) | 9300 |
| CreditCheck (Kafka) | 9301 |
| LoanDecision (Kafka) | 9302 |

## Environment Variables

| Variable | Default | Description |
|----------|---------|-------------|
| `AWS_ACCESS_KEY_ID` | - | AWS credentials for Bedrock |
| `AWS_SECRET_ACCESS_KEY` | - | AWS credentials for Bedrock |
| `AWS_REGION` | us-east-1 | AWS region |
| `LOAN_BOOTSTRAP_SERVERS` | localhost:9092 | Kafka bootstrap servers |
