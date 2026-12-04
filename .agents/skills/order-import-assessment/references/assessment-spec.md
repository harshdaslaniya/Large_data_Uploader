# Backend Engineering Assessment Specification

**Role:** Software Engineer  
**Tech Stack:** Node.js, PostgreSQL, Google Cloud Platform  
**Estimated Time:** 24 Hours

## 1. Objective
Evaluate the ability to design and implement a scalable backend system that ingests a large dataset, stores it efficiently in a sharded PostgreSQL setup, and integrates with Google Cloud Storage using Application Default Credentials (ADC).

## 2. Problem Statement
Build a Node.js application that:
1. Accepts an orders file (~10,000 records).
2. Uploads the file to a Google Cloud Storage (GCS) bucket using Google ADC.
3. Parses and validates the data efficiently.
4. Stores the data in PostgreSQL, designed to be horizontally scalable using sharding.

## 3. Functional Requirements

### 3.1 File Upload
- Accept an orders file in CSV or Excel format (candidate's choice).
- Store the uploaded file in a Google Cloud Storage bucket.
- Authenticate using Google Application Default Credentials (ADC).
- No service account key files committed to the repository.

### 3.2 Order Data
Minimum fields per order record:
- `order_id`: String / UUID
- `customer_id`: String
- `order_date`: Timestamp
- `order_amout` (note: assessment prompt typo for `order_amount`): Decimal
- `status`: String

Additional fields may be added if required. Invalid or malformed rows must be handled gracefully (skipped, logged, or stored separately).

## 4. Database Requirements (PostgreSQL)

### 4.1 Schema Design
- Design appropriate PostgreSQL schema(s) for storing orders.
- Use correct data types and indexes.
- Ensure the schema supports high-volume inserts and queries.

### 4.2 Sharding Requirement
Acceptable approaches:
- Application-level sharding (recommended)
- PostgreSQL table partitioning
- Multiple PostgreSQL databases with routing logic

Shard key examples:
- `customer_id`
- Hash of `order_id`
- Time-based sharding using `order_date`

Requirements:
- Clearly explain the chosen sharding strategy.
- Implement shard routing logic in the application.
- Ensure data is inserted into the correct shard.

## 5. Performance & Scalability Expectations
- Handle ~10,000 records efficiently.
- Avoid inserting records one-by-one.
- Use batch inserts, transactions, and streaming file processing.
- Do not load the full file into memory at once.

## 6. API Requirements

### Required Endpoint
- `POST /upload-orders`: Accepts the orders file, uploads file to GCS, processes and stores data in PostgreSQL, returns a success or processing status response.

### Optional (Bonus) Endpoints
- `GET /orders/:orderId`
- `GET /orders?customerId=`

## 7. Google Cloud Requirements
- Use Google Cloud Storage for file uploads.
- Authenticate using Application Default Credentials (`gcloud auth application-default login` or workload identity if deployed).
- No hardcoded credentials or secrets.

## 8. Error Handling & Logging
- Handle errors for file upload failures, parsing errors, and database insert failures.
- Meaningful logging: upload start/end, processing status, failed records.
- Bonus: health check or basic metrics endpoint.

## 9. Deliverables
1. Source code (Git repository)
2. `README.md` containing:
   - Setup and run instructions
   - How Google ADC is configured
   - Explanation of sharding strategy
   - Design decisions and trade-offs
3. SQL schema or migration scripts
4. `.env.example` file

## 10. Evaluation Criteria
- **Node.js:** Async handling, streams, clean structure
- **PostgreSQL:** Schema design, indexing, batch inserts
- **Sharding:** Correct implementation and explanation
- **GCP:** Proper ADC usage and GCS integration
- **Code Quality:** Readability, modularity, maintainability

### Bonus Points
- Background processing (workers / queues)
- Retry and idempotency handling
- Dockerized setup
- Unit or integration tests
- Clear separation of concerns
