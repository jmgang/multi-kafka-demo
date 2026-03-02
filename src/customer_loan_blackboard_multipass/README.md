# Customer Loan Blackboard Multipass

Kafka-based blackboard pattern for multi-pass loan processing. Agents communicate through a shared Kafka topic, reading and writing to a common "blackboard" state.

## Use Case

This example simulates a **loan underwriting system** where a customer submits a loan application and multiple agents collaborate to make a decision.

**The scenario:**
1. Customer submits a loan request (e.g., "Home loan for $50,000")
2. **CustomerInfoRetriever** gathers customer data (income, employment, credit history)
3. **LoanReviewerAgent** analyzes the data and either:
   - Requests more information (triggers another pass)
   - Makes a final APPROVE/DENY decision
4. The process loops until the reviewer has enough information to decide

## Architecture

```
                    ┌─────────────────────────────────┐
                    │      Kafka Topic                │
                    │    (blackboard.loans)           │
                    └─────────────┬───────────────────┘
                                  │
              ┌───────────────────┼───────────────────┐
              │                   │                   │
              ▼                   ▼                   ▼
    ┌─────────────────┐  ┌─────────────────┐  ┌─────────────────┐
    │  CustomerInfo   │  │  LoanReviewer   │  │   LoanProcessed │
    │    Retriever    │  │     Agent       │  │    (Output)     │
    └─────────────────┘  └─────────────────┘  └─────────────────┘
              │                   │
              └───────────────────┘
                   Multi-pass loop
```

## Flow

1. **API Request** → Publishes `LoanEvent` to Kafka with key `CustomerInfoRetriever_{id}`
2. **CustomerInfoRetriever** → Gathers customer data, publishes to `LoanReviewerAgent_{id}`
3. **LoanReviewerAgent** → Reviews loan, may request more info (loop back) or make decision
4. **Final Decision** → Published with key `LoanProcessed_{customer_id}`

## Running

### With Docker (Recommended)

```bash
# Start everything
docker-compose -f docker-compose.blackboard.yml up -d --build

# Test
curl -X POST http://localhost:8000/loans/submit-request -H "Content-Type: application/json" -d '{"customer_id": "CUST_001", "loan_summary": "Home loan for $50,000"}'

# View logs
docker-compose -f docker-compose.blackboard.yml logs -f blackboard-app

# Stop
docker-compose -f docker-compose.blackboard.yml down
```

### Local Development

```bash
# Start Kafka only
docker-compose -f docker-compose.kafka.yml up -d

# Run the app
PYTHONPATH=src .venv/bin/python -m uvicorn customer_loan_blackboard_multipass.app:app --reload --port 8000
```

## API Endpoints

| Method | Endpoint | Description |
|--------|----------|-------------|
| POST | `/loans/submit-request` | Submit a loan application |
| GET | `/healthz` | Health check |

### Submit Loan Request

```bash
curl -X POST http://localhost:8000/loans/submit-request \
  -H "Content-Type: application/json" \
  -d '{
    "customer_id": "CUST_001",
    "loan_summary": "Home loan request for $50,000",
    "payload": {},
    "context": [],
    "pending_requests": []
  }'
```

**Response:**
```json
{
  "correlation_id": "loan-CUST_001-1234567890",
  "stage": "info_needed"
}
```

## Configuration

Environment variables (prefix `LOAN_`):

| Variable | Default | Description |
|----------|---------|-------------|
| `LOAN_BOOTSTRAP_SERVERS` | localhost:9092 | Kafka bootstrap servers |
| `LOAN_TOPIC` | blackboard.loans | Kafka topic name |
| `LOAN_GROUP_PREFIX` | loan_blackboard | Consumer group prefix |
| `LOAN_BEDROCK_MODEL` | anthropic.claude-sonnet-4-5-20250929-v1:0 | Bedrock model ID |
| `LOAN_BEDROCK_REGION` | us-east-1 | AWS region |

## Files

```
customer_loan_blackboard_multipass/
├── app.py                 # FastAPI app with Kafka router
├── core/
│   ├── config.py          # Settings
│   ├── kafka_io.py        # Kafka utilities
│   ├── message.py         # LoanEvent model
│   └── retrieval.py       # Context retrieval
├── agents/
│   ├── customer_info_agent.py
│   └── loan_reviewer_agent.py
├── services/
│   ├── customer_info_service.py
│   └── loan_reviewer_service.py
├── middleware/
│   └── loan_middleware.py
└── data/
    └── customer_profiles.txt
```
