# Kafka A2A Events

Hybrid architecture combining Kafka for event-driven messaging with A2A Registry for topic discovery. Demonstrates fan-out, aggregation, and loose coupling patterns.

## Use Case

This example simulates a **loan processing pipeline** where a loan application triggers parallel assessments that are aggregated into a final decision.

**The scenario:**
1. Client publishes `LoanApplicationSubmitted` event to Kafka
2. **Fan-out**: Both agents receive the same event simultaneously:
   - **RiskAssessorAgent** → publishes `RiskAssessmentCompleted`
   - **CreditCheckAgent** → publishes `CreditCheckCompleted`
3. **Aggregation**: **LoanDecisionAgent** waits for BOTH events:
   - Collects risk assessment and credit check by correlation ID
   - Once both arrive, makes final decision
4. Publishes `LoanDecisionMade` → Client receives the result

## Architecture

```
┌─────────────────┐
│   A2A Registry  │ ◄── Topic Discovery
└────────┬────────┘
         │
         ▼
┌─────────────────────────────────────────────────────────────┐
│                        Kafka Topics                          │
├──────────────────┬──────────────────┬───────────────────────┤
│ loan_applications│ risk_assessments │ credit_checks         │
│                  │                  │ loan_decisions        │
└────────┬─────────┴────────┬─────────┴───────────┬───────────┘
         │                  │                     │
    ┌────┴────┐        ┌────┴────┐          ┌────┴────┐
    │ FAN-OUT │        │         │          │AGGREGATE│
    └────┬────┘        │         │          └────┬────┘
    ┌────┴────────┐    │         │               │
    ▼             ▼    ▼         ▼               ▼
┌────────┐  ┌────────┐ │    ┌────────┐     ┌────────┐
│  Risk  │  │ Credit │ │    │  Risk  │     │  Loan  │
│Assessor│  │ Check  │ └───►│  +     │────►│Decision│
└────┬───┘  └────┬───┘      │ Credit │     └────┬───┘
     │           │          └────────┘          │
     └───────────┴──────────────────────────────┘
```

## Flow

```
Client ──publish──► LoanApplicationSubmitted
                        │
                        ├──► RiskAssessorAgent ──► RiskAssessmentCompleted
                        │                                   │
                        └──► CreditCheckAgent ──► CreditCheckCompleted
                                                            │
                                 ┌─────────────────────────┘
                                 ▼
                         LoanDecisionAgent (aggregates BOTH)
                                 │
                                 ▼
                         LoanDecisionMade ──► Client
```

## Key Features

- **Fan-Out**: One event triggers multiple consumers (Risk + Credit both receive loan application)
- **Aggregation**: LoanDecision waits for BOTH Risk and Credit before deciding
- **Loose Coupling**: Agents don't know each other's addresses, only topics
- **Topic Discovery**: Topics are discovered from A2A Registry, not hardcoded
- **Durability**: Events persist in Kafka

## Running

```bash
# Terminal 1: Start Kafka
docker-compose -f docker-compose.kafka-a2a.yml up -d

# Terminal 2: A2A Registry (for topic discovery)
lsof -ti:9100 | xargs kill -9 2>/dev/null; uv run a2a-registry serve --port 9100

# Terminal 3: RiskAssessorAgent
lsof -ti:9300 | xargs kill -9 2>/dev/null; PYTHONPATH=src .venv/bin/python -m kafka_a2a_events.services.risk_assessor

# Terminal 4: CreditCheckAgent
lsof -ti:9301 | xargs kill -9 2>/dev/null; PYTHONPATH=src .venv/bin/python -m kafka_a2a_events.services.credit_check_agent

# Terminal 5: LoanDecisionAgent
lsof -ti:9302 | xargs kill -9 2>/dev/null; PYTHONPATH=src .venv/bin/python -m kafka_a2a_events.services.loan_decision

# Terminal 6: Run demo client
PYTHONPATH=src .venv/bin/python -m kafka_a2a_events.demo_client
```

## Kafka Topics

| Topic | Publisher | Subscribers |
|-------|-----------|-------------|
| `a2a.events.loan_applications` | Client | RiskAssessor, CreditCheck |
| `a2a.events.risk_assessments` | RiskAssessor | LoanDecision |
| `a2a.events.credit_checks` | CreditCheck | LoanDecision |
| `a2a.events.loan_decisions` | LoanDecision | Client |

## Events

### LoanApplicationSubmitted
```json
{
  "correlation_id": "uuid",
  "customer_id": "CUST_001",
  "loan_amount": 50000,
  "annual_income": 120000,
  "employment_years": 5,
  "existing_debt": 10000,
  "credit_score": 780
}
```

### RiskAssessmentCompleted
```json
{
  "correlation_id": "uuid",
  "customer_id": "CUST_001",
  "recommendation": "APPROVE",
  "risk_score": 15,
  "confidence": "HIGH",
  "risk_factors": ["No significant risk factors"]
}
```

### CreditCheckCompleted
```json
{
  "correlation_id": "uuid",
  "customer_id": "CUST_001",
  "credit_score": 780,
  "credit_rating": "EXCELLENT",
  "recommendation": "APPROVE",
  "confidence": "HIGH"
}
```

### LoanDecisionMade
```json
{
  "correlation_id": "uuid",
  "customer_id": "CUST_001",
  "loan_amount": 50000,
  "final_decision": "APPROVED",
  "reasoning": "Both risk and credit assessments are positive.",
  "risk_recommendation": "APPROVE",
  "credit_recommendation": "APPROVE"
}
```

## Configuration

Environment variables (prefix `KAFKA_A2A_`):

| Variable | Default | Description |
|----------|---------|-------------|
| `KAFKA_A2A_KAFKA_BOOTSTRAP_SERVERS` | localhost:9092 | Kafka servers |
| `KAFKA_A2A_REGISTRY_URL` | http://127.0.0.1:9100 | A2A Registry URL |
| `KAFKA_A2A_RISK_ASSESSOR_PORT` | 9300 | RiskAssessor port |
| `KAFKA_A2A_CREDIT_CHECK_PORT` | 9301 | CreditCheck port |
| `KAFKA_A2A_LOAN_DECISION_PORT` | 9302 | LoanDecision port |

## Files

```
kafka_a2a_events/
├── config.py              # Settings
├── events.py              # Event models (Pydantic)
├── agent_card.py          # A2A agent card with topic mappings
├── base_agent.py          # BaseKafkaAgent with discovery
├── demo_client.py         # Demo client
└── services/
    ├── risk_assessor.py       # Risk assessment agent
    ├── credit_check_agent.py  # Credit check agent
    └── loan_decision.py       # Aggregator agent
```
