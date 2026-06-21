# Real-Time Patient Monitoring Pipeline

A simulated real-time patient monitoring pipeline built with **Python, Apache Kafka, Apache Spark Structured Streaming, Docker, and Kubernetes**.

The project demonstrates how streaming patient vital signs can be generated, sent through Kafka, processed in Spark, classified as `NORMAL`, `WARNING`, or `CRITICAL`, and stored in MongoDB as historical medical logs.

> This is an educational simulation, not a production medical device or hospital-grade clinical system.

## Architecture

```mermaid
flowchart LR
    A[Python Patient Data Generator] --> B[Kafka Topic: patient-health]
    B --> C[Spark Structured Streaming Processor]
    C --> D[Console Alert Output]
    C --> E[MongoDB: patient_monitoring.medical_logs]
```

## Tech Stack

- **Python**: generates simulated patient vital signs
- **Apache Kafka**: receives and buffers streaming events
- **Apache Spark Structured Streaming**: processes Kafka events in near real time
- **MongoDB**: stores processed patient medical logs and alert history
- **Docker**: packages the generator and processor applications
- **Kubernetes / Minikube**: runs the distributed components locally

## Simulated Patient Data

Each generated event contains:

```json
{
  "patient_id": 101,
  "heart_rate": 115,
  "systolic_bp": 150,
  "diastolic_bp": 95,
  "oxygen_saturation": 93,
  "temperature_c": 38.2,
  "timestamp": 1710000000
}
```

## Alert Logic

The Spark processor classifies each reading as:

- `NORMAL`: no abnormal vital sign
- `WARNING`: mildly abnormal heart rate, blood pressure, oxygen saturation, or temperature
- `CRITICAL`: severe abnormal value requiring urgent attention

Example rules:

- Heart rate `< 50` or `> 120` → `CRITICAL`
- Heart rate `< 60` or `> 100` → `WARNING`
- Systolic BP `> 180` → `CRITICAL`
- Oxygen saturation `< 90` → `CRITICAL`
- Temperature `>= 39.0°C` → `CRITICAL`

## Folder Structure

```text
patient-monitoring-system/
├── data-generator/
│   ├── Dockerfile
│   └── generator.py
├── spark-processor/
│   ├── Dockerfile
│   └── processor.py
├── k8s/
│   ├── apps-deployment.yaml
│   ├── kafka-deployment.yaml
│   └── mongodb-deployment.yaml
├── results/
│   ├── generator_v2_output.txt
│   ├── processor_v2_output.txt
│   ├── processor_mongodb_output.txt
│   ├── mongodb_count.txt
│   ├── mongodb_sample_document.txt
│   ├── pods_status.txt
│   └── pods_status_mongodb.txt
├── .gitignore
└── README.md
```

## How to Run Locally with Minikube

### 1. Start Minikube

```bash
minikube start
```

### 2. Use Minikube Docker Environment

```bash
eval $(minikube docker-env)
```

### 3. Build Docker Images

```bash
docker build -t patient-generator:v1 ./data-generator
docker build -t patient-processor:v1 ./spark-processor
```

### 4. Deploy Kafka and Zookeeper

```bash
kubectl apply -f k8s/kafka-deployment.yaml
```

Check pods:

```bash
kubectl get pods
```

Wait until Kafka and Zookeeper are running.

### 5. Deploy Generator and Processor

```bash
kubectl apply -f k8s/apps-deployment.yaml
```

### 6. Check Running Pods

```bash
kubectl get pods
```

### 7. View Generator Logs

```bash
kubectl logs -l app=patient-generator -f
```

### 8. View Spark Processor Logs

```bash
kubectl logs -l app=patient-processor -f
```

You should see structured streaming output with patient readings and alert statuses.

## Example Output

```text
+----------+----------+-----------+------------+-----------------+-------------+----------+-------------+----------------------+
|patient_id|heart_rate|systolic_bp|diastolic_bp|oxygen_saturation|temperature_c|timestamp |health_status|alert_reason          |
+----------+----------+-----------+------------+-----------------+-------------+----------+-------------+----------------------+
|101       |122       |135        |82          |97               |36.8         |1710000000|CRITICAL     |very high heart rate  |
|104       |88        |145        |94          |96               |37.1         |1710000001|WARNING      |high systolic BP      |
|102       |76        |120        |78          |99               |36.6         |1710000002|NORMAL       |no abnormal reading   |
+----------+----------+-----------+------------+-----------------+-------------+----------+-------------+----------------------+
```

## What This Project Demonstrates

- Event-driven architecture
- Real-time data ingestion with Kafka
- Stream processing with Spark Structured Streaming
- Containerization with Docker
- Local Kubernetes deployment with Minikube
- Rule-based alert classification for simulated healthcare data
- Storage of processed medical logs in MongoDB

## Limitations

This project is intentionally simplified. It does not include:

- Real medical sensors
- Doctor or nurse dashboard
- SMS/email alert delivery
- Authentication or authorization
- Encryption
- Clinical validation
- Healthcare compliance such as HIPAA/GDPR-grade controls

## Future Improvements

- Add persistent volumes for MongoDB data durability
- Add a Streamlit or FastAPI dashboard
- Send critical alerts to a separate Kafka topic
- Add email/SMS notifications
- Add unit tests for alert rules
- Add monitoring with Prometheus and Grafana
- Add Helm charts for cleaner Kubernetes deployment



## Sample Results

Sample execution logs are included in the `results/` folder:

- `pods_status.txt`: shows Kafka, Zookeeper, generator, and processor pods running in Kubernetes
- `generator_v2_output.txt`: shows simulated patient vital-sign events being produced
- `processor_v2_output.txt`: shows Spark Structured Streaming output with `NORMAL`, `WARNING`, and `CRITICAL` classifications
- `processor_mongodb_output.txt`: shows processed alerts being inserted into MongoDB
- `mongodb_count.txt`: shows the number of stored medical log documents
- `mongodb_sample_document.txt`: shows one stored MongoDB medical log document
- `pods_status_mongodb.txt`: shows Kafka, Zookeeper, MongoDB, generator, and processor pods running

## Project Status

The project is fully runnable as a local educational simulation using Minikube. It demonstrates a complete streaming pipeline from data generation to Kafka ingestion, Spark-based processing, real-time alert classification, and MongoDB-based storage of processed medical logs.
