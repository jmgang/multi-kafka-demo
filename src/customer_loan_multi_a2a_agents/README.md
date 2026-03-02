# Customer Loan Multi A2A Agents

Pure A2A (Agent-to-Agent) protocol implementation using HTTP JSON-RPC for direct agent communication. Uses A2A Registry for service discovery.

## Use Case

This example simulates a **loan decision system** where a client requests a loan and an orchestrator agent calls two specialist agents to make a decision.

**The scenario:**
1. Client sends loan application to **LoanDecisionAgent** (customer ID, income, loan amount, credit score)
2. **LoanDecisionAgent** makes two A2A calls:
   - Calls **RiskAssessorAgent** → analyzes debt-to-income ratio, employment history → returns APPROVE/DENY with risk score
   - Calls **CreditCheckAgent** → evaluates credit score → returns APPROVE/DENY with credit rating
3. **LoanDecisionAgent** aggregates both recommendations:
   - Both APPROVE → APPROVED
   - Both DENY → DENIED
   - Mixed → MANUAL_REVIEW

## Architecture

```
                         ┌─────────────────┐
                         │   A2A Registry  │
                         │   (port 9100)   │
                         └────────┬────────┘
                                  │ Discovery
        ┌─────────────────────────┼─────────────────────────┐
        │                         │                         │
        ▼                         ▼                         ▼
┌───────────────┐       ┌─────────────────┐       ┌───────────────┐
│ RiskAssessor  │       │ LoanDecision    │       │ CreditCheck   │
│   Agent       │◄──A2A─┤    Agent        ├─A2A──►│    Agent      │
│  (port 9201)  │       │  (port 9202)    │       │  (port 9203)  │
└───────────────┘       └────────┬────────┘       └───────────────┘
                                 │
                                 ▼
                         ┌───────────────┐
                         │  Demo Client  │
                         └───────────────┘
```

## Flow

```
Client ──HTTP──► LoanDecisionAgent ══A2A══► RiskAssessorAgent
                                   ══A2A══► CreditCheckAgent
```

1. **Client** calls `LoanDecisionAgent` via HTTP
2. **LoanDecisionAgent** makes 2 A2A calls:
   - Calls `RiskAssessorAgent` for risk assessment
   - Calls `CreditCheckAgent` for credit evaluation
3. **LoanDecisionAgent** aggregates results and returns final decision

## Running

### Local Development

```bash
# Terminal 1: Start A2A Registry
uv run a2a-registry serve --port 9100

# Terminal 2: RiskAssessorAgent
lsof -ti:9201 | xargs kill -9 2>/dev/null; PYTHONPATH=src .venv/bin/python -m customer_loan_multi_a2a_agents.run_risk_assessor

# Terminal 3: CreditCheckAgent
lsof -ti:9203 | xargs kill -9 2>/dev/null; PYTHONPATH=src .venv/bin/python -m customer_loan_multi_a2a_agents.run_credit_check

# Terminal 4: LoanDecisionAgent
lsof -ti:9202 | xargs kill -9 2>/dev/null; PYTHONPATH=src .venv/bin/python -m customer_loan_multi_a2a_agents.run_loan_decision

# Terminal 5: Run demo client
PYTHONPATH=src .venv/bin/python -m customer_loan_multi_a2a_agents.clients.demo_client
```

### With Docker

```bash
docker-compose -f docker-compose.a2a.yml up -d --build
```

## Agents

### RiskAssessorAgent (port 9201)

Evaluates loan application risk based on:
- Debt-to-income ratio
- Loan-to-income ratio
- Employment history
- Income level

**Skills:** `assess_risk`

### CreditCheckAgent (port 9203)

Evaluates creditworthiness based on:
- Credit score
- Credit rating (EXCELLENT/GOOD/FAIR/POOR)

**Skills:** `check_credit`

### LoanDecisionAgent (port 9202)

Orchestrates the loan decision by:
1. Calling RiskAssessorAgent
2. Calling CreditCheckAgent
3. Aggregating both recommendations

**Skills:** `process_loan_application`

## Configuration

Environment variables (prefix `MULTI_A2A_`):

| Variable | Default | Description |
|----------|---------|-------------|
| `MULTI_A2A_HOST` | 127.0.0.1 | Agent host |
| `MULTI_A2A_REGISTRY_PORT` | 9100 | A2A Registry port |
| `MULTI_A2A_RISK_ASSESSOR_PORT` | 9201 | RiskAssessor port |
| `MULTI_A2A_LOAN_DECISION_PORT` | 9202 | LoanDecision port |
| `MULTI_A2A_CREDIT_CHECK_PORT` | 9203 | CreditCheck port |

## Files

```
customer_loan_multi_a2a_agents/
├── config.py                    # Settings
├── registry.py                  # A2A Registry client
├── run_risk_assessor.py         # Entry point
├── run_credit_check.py          # Entry point
├── run_loan_decision.py         # Entry point
├── services/
│   ├── risk_assessor_agent.py   # Risk assessment logic
│   ├── credit_check_agent.py    # Credit check logic
│   └── loan_decision_agent.py   # Orchestrator
└── clients/
    └── demo_client.py           # Demo client
```
