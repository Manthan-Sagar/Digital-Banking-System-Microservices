# ApexBank · Digital Banking System

ApexBank is a local banking application built with **Java 25, Spring Boot 4.1.1 and React**. Create accounts, send money and follow a transfer from the initial debit through fraud screening to the recipient’s balance.

[Try the dashboard](#try-the-dashboard) · [Run the backend](#run-the-backend) · [Trace a transfer](#how-transfers-work) · [Benchmark results](benchmark/RESULTS.md) · [API reference](#api-reference)

![ApexBank demo dashboard showing an INR balance, quick transfers, recent transactions and spending over seven days](docs/dashboard.png)

## Why Kafka?

What happens when the bank debits the sender **while fraud screening is offline**? ApexBank includes a synchronous HTTP version of the transfer flow so you can run the same experiment with and without Kafka carrying the transfer events.

| Fraud service offline | Kafka, the default | Synchronous HTTP, benchmark only |
| --- | --- | --- |
| Submit eight transfers | All eight returned `201 PROCESSING` | All eight returned `503` |
| While screening was unavailable | Eight transfers queued for screening | All eight senders received refunds |
| After restart | All eight recipients were credited and consumer lag returned to zero | The original requests stayed failed |
| Four new transfers after recovery | Four completed | Four completed |

In the [local benchmark](benchmark/RESULTS.md), the runner confirmed all eight Kafka credits within **18.28 seconds** of starting recovery, including JVM startup. Across six separate k6 load runs, all **2,527 transfers** reconciled against individual sender and recipient balances.

Kafka had a lower median API response time in all three workloads, but a higher p95 at normal load. The two APIs respond at different points in the transfer. These measurements show how long the client waits for a response. They do not establish which path settles money faster.

## Try the dashboard

Use Node.js 22.12+ and npm. The demo runs entirely in the browser. You can explore it without Docker, Java or Razorpay credentials.

```bash
git clone https://github.com/Manthan-Sagar/Digital-Banking-System-Microservices.git
cd Digital-Banking-System-Microservices/frontend
npm ci
npm run dev
```

Open the URL Vite prints, usually [localhost:5173](http://localhost:5173). Select a recipient under **Quick transfer**, enter an amount and review the transfer. The balance, recent activity and spending chart update together. Reloading clears simulated activity.

> [!IMPORTANT]
> This project is for local development with test data. Account lookup uses a 12-digit number without authentication. The notification service prints OTPs to its log, and the payment webhook does not verify signatures. Keep the services private and use test credentials only.

## Run the backend

Start with **JDK 25**, **Maven 3.9+** and **Docker Compose v2**. Run the commands below from the repository root. Leave Vite running in its own terminal.

### 1. Start MySQL, Redis and Kafka

Use the example environment file on a fresh checkout. If you already have a `.env`, keep it and check the port settings.

```bash
cp .env.example .env
docker compose up -d
docker compose ps
```

In PowerShell, use `Copy-Item .env.example .env` for the first command. The example sets MySQL to **3388**, Redis to **6379** and Kafka to **29092**. The Spring services expect these ports. On first startup, MySQL runs [init.sql](init.sql) to create three databases. Compose also starts ZooKeeper for Kafka.

### 2. Start the Spring services

Run each command in a separate terminal. The five processes below support account creation, transfers and OTP verification. Payments are optional.

```bash
mvn -f account-service/pom.xml spring-boot:run
mvn -f fraud-detection-service/pom.xml spring-boot:run
mvn -f notification-service/pom.xml spring-boot:run
mvn -f transaction-service/pom.xml spring-boot:run
mvn -f api-gateway/pom.xml spring-boot:run
```

| Service | Port | Responsibility |
| --- | ---: | --- |
| [API gateway](api-gateway/) | 8080 | Routes requests and limits traffic by IP using Redis |
| [Account](account-service/) | 8081 | Owns both accounts, balances and account status in `account_db` |
| [Transaction](transaction-service/) | 8082 | Records transfers in `transaction_db`, manages OTPs and issues refunds |
| [Payment](payment-service/) | 8083 | Stores Razorpay orders and webhook outcomes in `payment_db` |
| [Fraud detection](fraud-detection-service/) | 8084 | Checks transfer frequency, amount history and remaining balance |
| [Notification](notification-service/) | 8085 | Consumes Kafka events and logs alerts and verification codes |

Check [gateway health](http://localhost:8080/actuator/health). Each service also exposes `/actuator/health` on its own port. Vite proxies `/api/v1` to `http://127.0.0.1:8080`. Set `APEX_GATEWAY` before starting Vite to change that destination.

### 3. Verify a transfer in the dashboard

1. Under **Accounts → Create account**, create a recipient with ₹10,000. Copy the generated account number.
2. Create a sender with a different email and ₹10,000. The dashboard switches to the new account.
3. Use **Send money** to transfer ₹100 to the recipient. Wait for completion, then send ₹500 to the same account. The second transfer exceeds three times the first amount and should ask for an OTP.
4. Read the six-digit code in the notification service terminal and enter it in the pending transfer. After the credit settles, the sender should have **₹9,400**. Use **Accounts → Connect account** to confirm the recipient has **₹10,600**.

The history API returns outgoing transfers only. The dashboard remembers the connected account number in session storage. Use the account menu to return to demo mode.

### Optional Razorpay checkout

Set `RAZORPAY_KEY_ID`, `RAZORPAY_KEY_SECRET` and `RAZORPAY_WEBHOOK_SECRET` in the payment service’s process environment or IDE run configuration. Docker Compose reads `.env` for its containers. Maven processes started separately need their own environment variables.

```bash
mvn -f payment-service/pom.xml spring-boot:run
```

**Payments → Make payment** creates an INR order and opens Razorpay Checkout. The browser shows checkout activity for the current session. The payment service updates its record only when it receives a `payment.captured` or `payment.failed` webhook. A remote provider cannot deliver directly to localhost. Payment events generate notifications and do not credit the account balance.

### Stop the application

Stop Vite and the Spring processes with Ctrl+C, then run `docker compose down` in the repository root. The named MySQL volume retains local accounts and transactions.

## How transfers work

The transfer follows a choreography-based saga. The transaction service calls the account service synchronously through OpenFeign to debit the sender. Kafka carries the screening decision and the instructions to credit the receiver. A failed OTP check triggers a compensating credit to the sender.

```mermaid
sequenceDiagram
    participant UI as Dashboard via gateway
    participant TX as Transaction
    participant AC as Account
    participant K as Kafka
    participant FD as Fraud detection
    participant N as Notification

    UI->>TX: Submit transfer
    TX->>AC: Debit sender
    AC-->>TX: Debit confirmed
    TX->>TX: Save PROCESSING
    TX->>K: transaction.initiated
    TX-->>UI: 201 PROCESSING with transfer ID
    K->>FD: Screen transfer
    FD->>AC: Read remaining balance
    alt Screening passes
        FD->>K: fraud.check.clean
        K->>TX: Approve transfer
    else Verification required
        FD->>K: verification.required
        K->>TX: Request OTP
        TX->>TX: Store OTP in Redis for 5 minutes
        TX->>K: transaction.otp.generated
        K->>N: Log verification code
        UI->>TX: Submit OTP
    end
    alt Approved or correct OTP
        TX->>TX: Save COMPLETED
        TX->>K: transaction.completed
        K->>AC: Credit recipient
        K->>N: Log completion
    else Wrong or expired OTP
        TX->>AC: Refund sender
        TX->>K: transaction.refunded
        K->>N: Log refund
    end
```

**A `COMPLETED` record can appear before the recipient receives the funds.** The account service applies the credit when it consumes `transaction.completed`. The benchmark checks both balances independently to catch missing or duplicate credits.

### Fraud checks and compensation

The [fraud service](fraud-detection-service/src/main/java/com/banking/frauddetectionservice/service/FraudDetectionService.java) requests an OTP when a transfer crosses any [configured threshold](fraud-detection-service/src/main/resources/application.yml).

- A sender exceeds five transfers in a 60-second window.
- The amount exceeds three times the sender’s stored average. Each update gives equal weight to the previous average and the latest amount.
- The amount exceeds 90% of the sender’s positive **post-debit** balance.

A wrong OTP triggers a refund and a `fraud.detected` event that blocks the sender’s account. Redis expires the code after five minutes. A verification attempt after expiry triggers the refund. Expiry alone does not run a cancellation job. Replaying verification after the transfer has left the pending state returns `409`.

## Reproduce the benchmark

The isolated runner needs Python 3.10+, Java 25, Maven and Docker Compose. It builds the services, starts disposable infrastructure on separate ports, warms each mode, checks individual balances and removes its containers on exit. It bypasses the gateway so the IP limiter does not cap the load. You can leave the regular banking stack stopped.

```bash
# Quick comparison
python benchmark/scripts/run_suite.py

# Matched load profiles, fraud outage, consumer scaling and dashboards
python benchmark/scripts/run_suite.py --http-first --profiles normal heavy spike --outage --scaling --observe --hold
```

The load profiles use a local k6 installation or its Docker image. With `--observe`, open [Grafana](http://127.0.0.1:33000/d/banking-kafka-benchmark) to compare API latency, credit rates, consumer lag and JVM resource usage. With `--hold`, press Enter when you finish inspecting the dashboard.

- [Benchmark guide](benchmark/README.md) covers prerequisites, ports, workloads and interpretation.
- [Measured results](benchmark/RESULTS.md) includes response percentiles, outage recovery and the one-versus-three consumer trial.
- Each run writes a comparison and JSON reports under `benchmark/results/<run ID>/`. Raw logs and manifests stay out of Git.

## API reference

The gateway base URL is `http://localhost:8080/api/v1`. Send JSON bodies with `Content-Type: application/json`. Keep account numbers as strings to preserve leading zeroes.

| Method | Path | Result |
| --- | --- | --- |
| POST | `/accounts` | Create a savings, current or fixed deposit account |
| GET | `/accounts/{number}` | Look up account details |
| GET | `/accounts/{number}/balance` | Read the current balance in INR |
| POST | `/transactions/transfer` | Start a transfer and return its ID |
| GET | `/transactions/{id}` | Check status, reference number and failure reason |
| GET | `/transactions/account/{number}` | List outgoing transfers, newest first |
| POST | `/transactions/{id}/verify?otp={code}` | Verify a pending transfer |
| POST | `/payments/create-order` | Create a Razorpay order |
| POST | `/payments/webhook` | Receive a payment event |

<details>
<summary>Example request bodies</summary>

**Create an account** with `POST /accounts`. The supported types are `SAVINGS`, `CURRENT` and `FIXED_DEPOSIT`.

```json
{
  "accountHolderName": "Aarav Mehta",
  "email": "aarav@example.com",
  "phone": "9000000000",
  "accountType": "SAVINGS",
  "initialDeposit": 10000
}
```

**Send money** with `POST /transactions/transfer`. Substitute the two account numbers returned by the account service.

```json
{
  "senderAccountNumber": "001234567890",
  "receiverAccountNumber": "009876543210",
  "amount": 100,
  "description": "Dinner"
}
```

**Create a payment order** with `POST /payments/create-order`. The service converts rupees to paise before calling Razorpay.

```json
{
  "accountNumber": "001234567890",
  "amount": 499.50,
  "description": "Test checkout"
}
```

</details>

The account service also accepts `PUT` requests at `/accounts/{number}/block`, `/accounts/{number}/deduct?amount=…` and `/accounts/{number}/credit?amount=…` for orchestration. Direct balance changes bypass the transfer workflow. The gateway allows 10 requests/s per IP on each account and transaction route, with a burst of 20. Payments allow 5 requests/s with a burst of 10.

## Tests

Run the focused backend and benchmark tests from the repository root.

```bash
mvn -f account-service/pom.xml -Dtest=AccountCreditMetricsTest test
mvn -f transaction-service/pom.xml -Dtest=TransactionServiceHttpModeTest test
python -m unittest discover -s benchmark/tests -v
```

The [Playwright tests](frontend/tests/dashboard.spec.js) use an installed copy of Google Chrome, simulated account responses and a stubbed checkout. They cover transfers, search, mobile layout, connection failures and Razorpay order creation.

```bash
cd frontend
npm ci
npm test
npm run build
```

## Known limits

- **Concurrent transfers.** Balance updates use read-modify-write operations without row locking or version checks. The benchmark uses separate account pairs, so its results do not cover multiple simultaneous debits from the same account.
- **Message delivery.** Some Kafka listeners catch errors and log them. A handler failure can leave a transfer unresolved even though a stopped consumer can catch up after restart. Retry handling, dead-letter topics and idempotent credits remain open work.
- **Access control.** Authentication, account ownership checks and signed webhook verification are still needed before exposing the API. The current notification service logs messages locally instead of delivering email or SMS.

Built by [Manthan Sagar](https://github.com/Manthan-Sagar). Demo portraits from [Random User Generator](https://randomuser.me/photos).
