# Grading Env-ish

This file will give a very brief overview of what steps will be performed by the grading environment to give you a better idea of how the test cases will be run.

> We will have some things installed and in the PATH variable already. Keep an eye out for those.
> Multiple terminals are to be used at certain places in this code file

## Startup

We already have minikube in the machine and the grading script will perform the following steps:

> These commands are run in the same or different terminal instances as required.

The reference grading environment is Ubuntu 22.04. Run Minikube on the host, or use WSL2 with a working Docker engine on Windows. Use the same environment for kubectl, Helm, port forwards, and Python. The commands below are examples for Ubuntu; snap is optional and a separate Ubuntu Docker container is not required.

```bash
curl -LO https://storage.googleapis.com/minikube/releases/latest/minikube-linux-amd64

sudo install minikube-linux-amd64 /usr/local/bin/minikube

sudo snap install helm --classic

sudo snap install kubectl --classic

helm repo add neo4j https://helm.neo4j.com/neo4j

helm repo update

helm search repo neo4j

python3 -m pip install confluent-kafka pyarrow pandas neo4j

wget https://d37ci6vzurychx.cloudfront.net/trip-data/yellow_tripdata_2022-03.parquet

minikube start --driver=docker
```

Useful Command:

```bash
kubectl get pods

kubectl get services

kubectl logs kafka-deployment-**

kubectl delete -f ***.yaml --ignore-not-found
```

## Step 1

Here we will test your deployment of Zookeeper and Kafka. We will run the following commands:

```bash
kubectl apply -f ./zookeeper-setup.yaml
kubectl apply -f ./kafka-setup.yaml
```

## Step 2

Here we will test your deployment of Neo4j:

> helm is already installed in the setup and the neo4j helm chart available

```bash
helm install my-neo4j-release neo4j/neo4j -f neo4j-values.yaml
kubectl apply -f neo4j-service.yaml
```

Use Helm release name `my-neo4j-release` and `neo4j.name: neo4j-standalone` in your values. Apply the supplied `neo4j-service.yaml` unchanged. The connector uses `neo4j-service:7687` inside the cluster.

## Step 3

The penultimate step is to test your deployment of the Kafka-Neo4j connection. We will run the following commands:

```bash
kubectl apply -f kafka-neo4j-connector.yaml
```

## Step 4

Use a clean deployment and wait for the pods to become ready. The connector should report that the sink and its tasks are running. Keep each port forward active in a separate terminal. Run both Python commands from a third terminal in the directory containing the supplied dataset, producer, and tester.

```bash
kubectl port-forward svc/neo4j-service 7474:7474 7687:7687
kubectl port-forward svc/kafka-service 9092:9092
python3 data_producer.py
```

After the producer finishes and the connector has had time to ingest the records, run the tester:
```bash
python3 tester.py
```

The published tester matches the 100-point rubric: infrastructure (30), Neo4j (15), connector (15), data preparation (20), and end-to-end pipeline (20). The dataset, producer, and tester are provided in the grading environment; submit only the four YAML files listed in the project document.
