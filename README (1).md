Near-Real-Time Fraud Detection Pipeline for Financial Transactions

This repository contains my AWS Data Engineering Portfolio

Project 2:
A near real time fraud detection pipeline built using AWS streaming and machine learning technologies. The pipeline ingests, enriches, scores, and audits financial transactions to enable sub 30 second fraud detection, automated decisioning, and 7-year regulatory compliant data storage.

Objective:
Build a near real-time fraud detection pipeline leveraging AWS services to:

Detect potentially fraudulent transactions and route decisions in under 30 seconds
	•	MSK ingests ~1,000 transactions/minute via a Python producer with IAM authentication
	•	Flink SQL computes rolling 5-minute behavioral features per user in real time
	•	Lambda enriches features, scores every transaction against a SageMaker XGBoost model
	•	Step Functions routes BLOCK transactions to SNS + DynamoDB, REVIEW to SQS, APPROVE pass-through
	•	End-to-end latency from produce to decision is under 30 seconds

Replace batch fraud rules with automated ML-based decisioning
	•	SageMaker XGBoost model trained on 50,000 labeled transactions (~0.997 validation AUC)
	•	Lambda applies decision thresholds automatically on every scored transaction
	•	No manual rule review needed — BLOCK/REVIEW/APPROVE routing fires within seconds

Enable historical fraud analytics for compliance and investigation teams
	•	All scored transactions streamed to S3 via Kinesis Firehose, partitioned by year/month/day
	•	Athena external table queries the audit trail directly with no separate data warehouse
	•	5 Athena saved queries for fraud review and rule performance analysis

Build audit-compliant data storage for regulatory reporting
	•	DynamoDB stores every scored transaction and all blocked transactions
	•	S3 stores the full audit trail with a 7-year retention lifecycle policy
	•	All data partitioned and queryable via Athena
	•	Full audit trail from ingestion through final decision

Key Outcomes:
Fraud detection window reduced from a theoretical 4-hour batch cycle to under 30 seconds
48,000+ live transactions processed and scored end-to-end
Scalable serverless architecture using AWS MSK, Kinesis Data Analytics (Flink), Lambda, SageMaker, Step Functions, and Athena

Deliverables:
Working MSK → Flink → Lambda → SageMaker → DynamoDB pipeline
Flink SQL feature engineering application
SageMaker XGBoost training notebook + deployed real-time endpoint
Step Functions decision workflow (BLOCK / REVIEW / APPROVE)
Athena schema + 5 saved queries
Architecture diagram
README with setup instructions

System Architecture:
(architecture.png)


Prerequisites:
AWS account with access to MSK, Kinesis Data Analytics, Lambda, SageMaker, DynamoDB, Step Functions, SNS, SQS, Firehose, S3, Athena, and IAM
Python 3.11+ for the transaction producer and data generation scripts
confluent-kafka and aws-msk-iam-sasl-signer-python Python libraries
AWS CLI configured with non-root IAM credentials
Single region used throughout: ca-central-1

Data Ingestion: Amazon MSK
MSK cluster: fraud-detection-cluster (Standard, kafka.m5.large, 3 brokers across 3 AZs)
IAM role-based authentication with TLS encryption in transit and at rest
Topics: transactions-raw and transactions-enriched (3 partitions, replication factor 3)
Python producer: producer.py sends simulated transactions every second for a 1,000 transactions/minute rate across 1,000 simulated users, with a 2% synthetic fraud rate

Stream Processing: Kinesis Data Analytics (Apache Flink)
Flink SQL application running in a Zeppelin Studio notebook
Reads from transactions-raw in real time
Computes rolling 5-minute window features per user: transaction count, total amount, average amount
Writes enriched records to transactions-enriched

Fraud Scoring: AWS Lambda + SageMaker
Lambda function: fraud-scorer triggered via MSK event source mapping (not Kinesis)
Looks up account_age_days and previous_fraud_flags per user from CustomerRiskProfiles in DynamoDB
Invokes a SageMaker real-time inference endpoint (XGBoost, ~0.997 validation AUC)
Applies decision thresholds and writes results to DynamoDB FraudScores
Requires VPC Interface Endpoints (Lambda, STS) for the MSK trigger to reach AWS APIs from inside the VPC

Decisioning: Step Functions + SNS + SQS
Step Functions Express workflow: fraud-decision-workflow
BLOCK → parallel SNS fraud alert (email/SMS) + DynamoDB BlockedTransactions write
REVIEW → SQS manual review queue (fraud-manual-review)
APPROVE → pass-through, logged to audit trail only

Audit Trail: Kinesis Firehose + S3 + Athena
Lambda writes every scored transaction to Firehose: fraud-audit-firehose
GZIP-compressed JSON delivered to S3, partitioned by year/month/day
S3 Lifecycle policy: Standard → S3-IA at 90 days → Glacier Deep Archive at 1 year, 7-year total retention
Athena external table (JSON SerDe) queries the audit trail directly from S3
5 saved queries: blocked transactions, fraud score distribution, high-risk users, rule version performance, audit completeness

Data Flow:
1. Ingestion: Python producer streams simulated transactions via Kafka to MSK (transactions-raw)
2. Processing: Flink SQL reads the stream in real time, computes rolling behavioral features, writes to transactions-enriched
3. Scoring: Lambda enriches with customer risk data, invokes the SageMaker endpoint, writes scores to DynamoDB
4. Decisioning: Step Functions routes the transaction to SNS, SQS, or pass-through based on the fraud score
5. Storage: Lambda streams every scored transaction to S3 via Firehose, partitioned by year/month/day
6. Analytics: Athena queries the S3 audit trail directly with SQL — no separate data warehouse required

Fraud Score Decision Thresholds:
Score > 0.85 : BLOCK — SNS alert + DynamoDB BlockedTransactions write
Score 0.60–0.85 : REVIEW — sent to SQS manual review queue
Score < 0.60 : APPROVE — pass-through, logged to audit trail only

Security & Compliance:
Encryption: MSK cluster uses TLS in transit (broker-to-broker and client-to-broker) and AWS-managed KMS encryption at rest; S3 buckets use SSE-S3
IAM Roles: Least-privilege dedicated roles per service (MSK producer, Flink, Lambda scoring, Step Functions, Firehose, SageMaker)
Network Isolation: MSK deployed across 3 private subnets with a dedicated security group; VPC Interface Endpoints used for Lambda/STS connectivity instead of public internet routing
Access Control: MSK uses IAM role-based authentication exclusively — no unauthenticated or SASL/SCRAM access
Audit Trail: 7-year regulatory retention enforced via S3 Lifecycle policy

Monitoring & Data Quality:
CloudWatch: Centralized logging for Lambda invocations, including score, decision, and any scoring pipeline exceptions
Basic MSK Monitoring: Cluster and broker-level CloudWatch metrics
Data Validation: Lambda includes fallback handling for missing customer risk profile lookups to avoid invocation failures
Athena Audit Completeness Query: Cross-checks total records against distinct transaction IDs to catch duplicate or missing audit writes

Environment Variables:
ENDPOINT_NAME: fraud-detection-endpoint
SCORES_TABLE: FraudScores
REGION: ca-central-1
BOOTSTRAP_SERVERS: your-msk-bootstrap-servers (IAM)
AWS_REGION: ca-central-1

Running the Producer:
bash
pip install confluent-kafka aws-msk-iam-sasl-signer-python boto3
python producer.py

Results
	•	Reduced fraud detection window from a theoretical 4-hour batch cycle to under 30 seconds
	•	Processed and scored 48,000+ live transactions end-to-end with clean BLOCK / REVIEW / APPROVE separation (APPROVE avg score 0.0024, REVIEW avg 0.7773, BLOCK avg 0.9476)
	•	Achieved ~0.997 validation AUC on the trained XGBoost fraud model
	•	Diagnosed and resolved multiple real-world AWS integration issues, including MSK-vs-Kinesis trigger mismatches, VPC connectivity for MSK-triggered Lambda, IAM permission gaps across SageMaker/DynamoDB/Firehose, and Parquet-vs-JSON format mismatches in Athena
	•	Delivered a serverless, cost-conscious architecture suitable for both portfolio demonstration and as a reference pattern for production-grade fraud detection systems

Cost Estimate:
Amazon MSK (3 brokers, kafka.m5.large): ~$0.24/hr per broker
Kinesis Data Analytics Studio: ~$0.44/DPU-hr while running
Amazon SageMaker Endpoint (ml.m5.large): ~$0.115/hr
AWS Lambda: Near free tier at this volume
AWS Step Functions (Express): $0.00001 per state transition
Amazon MSK Storage (10 GiB per broker): ~$0.10/GB/month
Amazon S3 + Glacier: $0.023/GB (Standard) down to $0.00099/GB (Glacier Deep Archive)
Amazon DynamoDB: Near free tier at this volume
Amazon SNS: ~$0.50/month
Amazon SQS: Near free tier at this volume
Amazon Athena: ~$5.00/TB scanned

Lessons Learned:
MSK event source mappings for Lambda run inside the cluster's VPC and require explicit outbound connectivity (via VPC endpoints or NAT Gateway) to reach Lambda and STS APIs — this surfaces as a vague "connection error" rather than a clear networking message
Flink's TIMESTAMP(3) type requires ISO-8601 formatted strings without a trailing Z UTC designator, unlike many other AWS services that expect full Z-suffixed timestamps
Firehose does not natively convert to Parquet — Athena table definitions must match the actual file format being written (JSON SerDe in this case), not the format assumed during initial architecture planning
IAM permission errors surface one at a time, in the order the code executes each downstream call — a useful signal for narrowing down exactly which action needs to be granted next
