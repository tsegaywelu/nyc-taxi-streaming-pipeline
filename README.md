# NYC Taxi Streaming Pipeline

A local data engineering project that streams NYC yellow taxi trips through Apache Kafka into a Neo4j graph database. Kubernetes runs the infrastructure, while a Python producer filters historical trip records and publishes them as JSON events.

The project demonstrates container orchestration, event streaming, data preparation, and graph modeling in one end-to-end workflow.

## Architecture

```text
NYC TLC Parquet data
        |
        v
Python producer: filter Bronx trips and publish JSON
        |
        v
Kafka topic: nyc_taxicab_data  <-- ZooKeeper coordinates the broker
        |
        v
Kafka Connect + Neo4j sink
        |
        v
Neo4j: (:Location)-[:TRIP]->(:Location)
```

- **Kubernetes and Minikube** host the local services.
- **Apache Kafka and ZooKeeper** provide the single-broker streaming infrastructure.
- **Python, pandas, and PyArrow** read and filter the Parquet dataset.
- **Kafka Connect and Neo4j** ingest events into a queryable graph. The Helm configuration also enables the Neo4j Graph Data Science plugin.

The producer selects trips whose pickup and dropoff zones are both in the Bronx, with a distance greater than 0.1 miles and a fare greater than $2.50. It sends pickup and dropoff location IDs, distance, and fare to Kafka. The sink merges `Location` nodes and `TRIP` relationships with `distance` and `fare` properties. Because the sink uses `MERGE`, trips with identical endpoints and properties can map to the same relationship.

## Run locally

### Prerequisites

- Docker, Minikube, `kubectl`, and Helm
- Python 3 and `pip`
- Enough local resources to run Kafka, ZooKeeper, Neo4j, and the connector
- The [March 2022 NYC TLC yellow taxi trip dataset](https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page)

The connector deployment references an **ARM64** image. On another architecture, build and publish a compatible connector image using the Dockerfiles and configuration in `Step-3 Refs/`, then update `kafka-neo4j-connector.yaml`. The image must include the sink configuration and initialization script.

### 1. Prepare the environment

Run these commands from the project directory:

```bash
python3 -m venv .venv
source .venv/bin/activate
python -m pip install confluent-kafka pyarrow pandas neo4j

curl -L -o yellow_tripdata_2022-03.parquet \
  https://d37ci6vzurychx.cloudfront.net/trip-data/yellow_tripdata_2022-03.parquet

minikube start --driver=docker
helm repo add neo4j https://helm.neo4j.com/neo4j
helm repo update
```

### 2. Deploy the pipeline

```bash
kubectl apply -f zookeeper-setup.yaml
kubectl apply -f kafka-setup.yaml
kubectl rollout status deployment/zookeeper-deployment --timeout=180s
kubectl rollout status deployment/kafka-deployment --timeout=180s

helm install my-neo4j-release neo4j/neo4j -f neo4j-values.yaml
kubectl apply -f neo4j-service.yaml
```

Wait for Neo4j to become ready with `kubectl get pods`, then deploy the connector:

```bash
kubectl apply -f kafka-neo4j-connector.yaml
kubectl rollout status deployment/kafka-neo4j-connector --timeout=180s
kubectl logs deployment/kafka-neo4j-connector
```

Check the connector logs for `Neo4j sink connector and tasks are running.` Pod readiness alone does not confirm that the sink has started successfully.

### 3. Stream the trips

Keep each port forward running in a separate terminal:

```bash
kubectl port-forward svc/kafka-service 9092:9092
```

```bash
kubectl port-forward svc/neo4j-service 7474:7474 7687:7687
```

In another terminal, activate the Python environment and run:

```bash
python data_producer.py
```

The producer waits for delivery confirmation and pauses for 0.25 seconds per event, so a full run can take time. Neo4j Browser is available at <http://localhost:7474> using username `neo4j` and the local development password in `neo4j-values.yaml`.

### 4. Verify the graph

After the producer finishes and the connector has had time to ingest the events, run:

```bash
python tester.py
```

The test suite checks deployments and connectivity, samples Kafka events, and looks for matching trips in Neo4j. You can also inspect the graph in Neo4j Browser:

```cypher
MATCH (pickup:Location)-[trip:TRIP]->(dropoff:Location)
RETURN pickup.name AS pickup_zone, dropoff.name AS dropoff_zone,
       trip.distance AS distance, trip.fare AS fare
LIMIT 25;
```

## Project files

| File | Purpose |
| --- | --- |
| `zookeeper-setup.yaml` | ZooKeeper deployment and service |
| `kafka-setup.yaml` | Kafka broker, listeners, and service |
| `neo4j-values.yaml` and `neo4j-service.yaml` | Neo4j Helm settings and service |
| `kafka-neo4j-connector.yaml` | Kafka Connect sink deployment |
| `Step-3 Refs/` | Connector image definitions, startup script, and sink configuration |
| `data_producer.py` | Parquet filtering and Kafka event production |
| `tester.py` | Infrastructure and end-to-end validation |

## Scope and limitations

This is a local learning and portfolio project: Kafka and ZooKeeper each run as a single replica, Kafka uses plaintext listeners, and the Neo4j password is configured in project files. Replace these settings with appropriate secrets, authentication, persistence, and resilient deployments before any production use. The producer reads the entire dataset into memory and flushes each event individually; it prioritizes a clear demonstration over throughput.

The NYC taxi data is published by the [NYC Taxi and Limousine Commission](https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page).
