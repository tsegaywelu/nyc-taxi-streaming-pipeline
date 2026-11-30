#!/usr/bin/env python3
"""
Comprehensive Test Suite for Kafka-Neo4j Pipeline
Tests each component according to grader.md workflow
"""

import subprocess
import time
import json
import math
from uuid import uuid4
from typing import Dict, List, Tuple
from confluent_kafka import Producer, Consumer
from neo4j import GraphDatabase, Query
import pyarrow.parquet as pq


class PipelineTestSuite:
    """Test suite with rubric-based scoring"""

    def __init__(self):
        self.results = {}
        self.total_score = 0
        self.max_score = 100
        self.kafka_bootstrap = 'localhost:9092'
        self.neo4j_uri = 'bolt://localhost:7687'
        self.neo4j_user = 'neo4j'
        self.neo4j_password = 'processingpipeline'
        self.topic_name = 'nyc_taxicab_data'
        self.kafka_samples = []

    def print_header(self, text: str):
        """Print formatted test section header"""
        print("\n" + "="*70)
        print(f"  {text}")
        print("="*70)

    def print_test(self, name: str, status: str, points: int, max_points: int, details: str = ""):
        """Print individual test result"""
        symbol = "✓" if status == "PASS" else "✗"
        print(f"\n{symbol} {name}")
        print(f"   Score: {points}/{max_points} points")
        if details:
            print(f"   Details: {details}")

    def run_kubectl_command(self, cmd: List[str], timeout: int = 30) -> Tuple[bool, str]:
        """Execute kubectl command and return success status"""
        try:
            result = subprocess.run(
                cmd,
                capture_output=True,
                text=True,
                timeout=timeout,
                check=False
            )
            if result.returncode == 0:
                return True, result.stdout
            return False, result.stderr or result.stdout
        except subprocess.TimeoutExpired:
            return False, "Command timeout"
        except Exception as e:
            return False, str(e)

    @staticmethod
    def wait_for(check, timeout):
        deadline = time.monotonic() + timeout
        last_error = "timed out"
        while True:
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                raise RuntimeError(f"Not ready after {timeout} seconds: {last_error}")
            try:
                return check(min(5, remaining))
            except Exception as error:
                last_error = str(error)
            time.sleep(max(0, min(2, deadline - time.monotonic())))

    def neo4j_driver(self, timeout):
        return GraphDatabase.driver(
            self.neo4j_uri, auth=(self.neo4j_user, self.neo4j_password),
            connection_timeout=timeout, connection_acquisition_timeout=timeout,
        )

    # ========================================================================
    # STEP 1: KUBERNETES INFRASTRUCTURE TESTS (30 points)
    # ========================================================================

    def test_step1_zookeeper_deployment(self) -> Dict:
        """Test Zookeeper deployment (10 points)"""
        self.print_header("STEP 1.1: Testing Zookeeper Deployment")
        score = 0
        max_score = 10

        # Test 1.1: Zookeeper deployment exists
        success, output = self.run_kubectl_command(['kubectl', 'get', 'deployment', 'zookeeper-deployment'])
        if success:
            score += 3
            self.print_test("Zookeeper Deployment Exists", "PASS", 3, 3)
        else:
            self.print_test("Zookeeper Deployment Exists", "FAIL", 0, 3, output)

        # Test 1.2: Zookeeper service exists
        success, output = self.run_kubectl_command(['kubectl', 'get', 'service', 'zookeeper-service'])
        if success:
            score += 3
            self.print_test("Zookeeper Service Exists", "PASS", 3, 3)
        else:
            self.print_test("Zookeeper Service Exists", "FAIL", 0, 3, output)

        # Test 1.3: Zookeeper pod is running
        success, output = self.run_kubectl_command(
            ['kubectl', 'rollout', 'status', 'deployment/zookeeper-deployment', '--timeout=60s'], timeout=65
        )
        if success:
            score += 4
            self.print_test("Zookeeper Pod Ready", "PASS", 4, 4)
        else:
            self.print_test("Zookeeper Pod Ready", "FAIL", 0, 4, output)

        return {"score": score, "max_score": max_score, "details": "Zookeeper infrastructure"}

    def test_step1_kafka_deployment(self) -> Dict:
        """Test Kafka deployment (10 points)"""
        self.print_header("STEP 1.2: Testing Kafka Deployment")
        score = 0
        max_score = 10

        # Test 1.4: Kafka deployment exists
        success, output = self.run_kubectl_command(['kubectl', 'get', 'deployment', 'kafka-deployment'])
        if success:
            score += 3
            self.print_test("Kafka Deployment Exists", "PASS", 3, 3)
        else:
            self.print_test("Kafka Deployment Exists", "FAIL", 0, 3, output)

        # Test 1.5: Kafka service exists
        success, output = self.run_kubectl_command(['kubectl', 'get', 'service', 'kafka-service'])
        if success:
            score += 3
            self.print_test("Kafka Service Exists", "PASS", 3, 3)
        else:
            self.print_test("Kafka Service Exists", "FAIL", 0, 3, output)

        # Test 1.6: Kafka pod is running
        success, output = self.run_kubectl_command(
            ['kubectl', 'rollout', 'status', 'deployment/kafka-deployment', '--timeout=60s'], timeout=65
        )
        if success:
            score += 4
            self.print_test("Kafka Pod Ready", "PASS", 4, 4)
        else:
            self.print_test("Kafka Pod Ready", "FAIL", 0, 4, output)

        return {"score": score, "max_score": max_score, "details": "Kafka infrastructure"}

    def test_step1_kafka_connectivity(self) -> Dict:
        """Test Kafka connectivity (10 points)"""
        self.print_header("STEP 1.3: Testing Kafka Connectivity")
        score = 0
        max_score = 10

        def kafka_ready(timeout):
            producer = Producer({'bootstrap.servers': self.kafka_bootstrap})
            metadata = producer.list_topics(timeout=timeout)
            if not metadata or not metadata.brokers:
                raise RuntimeError("No Kafka brokers returned in metadata")
            return f"Found {len(metadata.topics)} topics"

        try:
            details = self.wait_for(kafka_ready, timeout=30)
            score = 10
            self.print_test("Kafka Connection Successful", "PASS", 10, 10, details)
        except RuntimeError as e:
            self.print_test("Kafka Connection Successful", "FAIL", 0, 10,
                            f"{e}. Check the Kafka port forward on localhost:9092.")

        return {"score": score, "max_score": max_score, "details": "Kafka connectivity"}

    # ========================================================================
    # STEP 2: NEO4J TESTS (15 points)
    # ========================================================================

    def test_step2_neo4j_deployment(self) -> Dict:
        """Test Neo4j deployment (8 points)"""
        self.print_header("STEP 2.1: Testing Neo4j Deployment")
        score = 0
        max_score = 8

        # Test 2.1: Neo4j helm release exists
        success, output = self.run_kubectl_command(
            ['helm', 'list', '--filter', '^my-neo4j-release$', '-o', 'json']
        )
        try:
            releases = json.loads(output) if success else []
        except json.JSONDecodeError:
            releases = []
        if any(release.get('name') == 'my-neo4j-release'
               and release.get('status') == 'deployed' for release in releases):
            score += 4
            self.print_test("Neo4j Helm Release Exists", "PASS", 4, 4)
        else:
            self.print_test("Neo4j Helm Release Exists", "FAIL", 0, 4, output)

        # Test 2.2: Neo4j service exists
        success, output = self.run_kubectl_command(['kubectl', 'get', 'service', 'neo4j-service'])
        if success:
            score += 4
            self.print_test("Neo4j Service Exists", "PASS", 4, 4)
        else:
            self.print_test("Neo4j Service Exists", "FAIL", 0, 4, output)

        return {"score": score, "max_score": max_score, "details": "Neo4j deployment"}

    def test_step2_neo4j_connectivity(self) -> Dict:
        """Test Neo4j connectivity (7 points)"""
        self.print_header("STEP 2.2: Testing Neo4j Connectivity")
        score = 0
        max_score = 7

        def neo4j_ready(timeout):
            with self.neo4j_driver(timeout) as driver, driver.session() as session:
                result = session.run(Query("RETURN 1 AS test", timeout=timeout)).single()
                if not result or result["test"] != 1:
                    raise RuntimeError("The authenticated query did not return 1")

        try:
            self.wait_for(neo4j_ready, timeout=30)
            score = 7
            self.print_test("Neo4j Connection Successful", "PASS", 7, 7)
        except RuntimeError as e:
            self.print_test("Neo4j Connection Successful", "FAIL", 0, 7,
                            f"{e}. Check the Neo4j Bolt port forward on localhost:7687.")

        return {"score": score, "max_score": max_score, "details": "Neo4j connectivity"}

    # ========================================================================
    # STEP 3: KAFKA-NEO4J CONNECTOR TESTS (15 points)
    # ========================================================================

    def test_step3_connector_deployment(self) -> Dict:
        """Test Kafka-Neo4j connector deployment (15 points)"""
        self.print_header("STEP 3: Testing Kafka-Neo4j Connector")
        score = 0
        max_score = 15

        # Test 3.1: Connector deployment exists
        success, output = self.run_kubectl_command(['kubectl', 'get', 'deployment', 'kafka-neo4j-connector'])
        if success:
            score += 7
            self.print_test("Connector Deployment Exists", "PASS", 7, 7)
        else:
            self.print_test("Connector Deployment Exists", "FAIL", 0, 7, output)

        # Test 3.2: Connector pod is running
        success, output = self.run_kubectl_command(
            ['kubectl', 'rollout', 'status', 'deployment/kafka-neo4j-connector', '--timeout=60s'], timeout=65
        )
        if success:
            score += 8
            self.print_test("Connector Pod Ready", "PASS", 8, 8)
        else:
            self.print_test("Connector Pod Ready", "FAIL", 0, 8, output)

        return {"score": score, "max_score": max_score, "details": "Kafka-Neo4j connector"}

    # ========================================================================
    # STEP 4: DATA LOADING TESTS (20 points)
    # ========================================================================

    def test_step4_data_file(self) -> Dict:
        """Test data file exists and is valid (5 points)"""
        self.print_header("STEP 4.1: Testing Data File")
        score = 0
        max_score = 5

        try:
            # Check if parquet file exists
            trips = pq.read_table('yellow_tripdata_2022-03.parquet')
            trips_df = trips.to_pandas()

            if len(trips_df) > 0:
                score += 5
                self.print_test("Parquet File Valid", "PASS", 5, 5,
                              f"Contains {len(trips_df)} rows")
            else:
                self.print_test("Parquet File Valid", "FAIL", 0, 5, "File is empty")

        except Exception as e:
            self.print_test("Parquet File Valid", "FAIL", 0, 5, str(e))

        return {"score": score, "max_score": max_score, "details": "Data file validation"}

    def test_step4_data_producer_structure(self) -> Dict:
        """Test data_producer.py structure (15 points)"""
        self.print_header("STEP 4.2: Testing Data Producer Script")
        score = 0
        max_score = 15

        try:
            with open('data_producer.py', 'r') as f:
                content = f.read()

            # Test 4.2: Imports are correct
            required_imports = ['confluent_kafka', 'Producer', 'pyarrow']
            if all(imp in content for imp in required_imports):
                score += 3
                self.print_test("Required Imports Present", "PASS", 3, 3)
            else:
                self.print_test("Required Imports Present", "FAIL", 0, 3)

            # Test 4.3: Kafka producer configuration
            if 'bootstrap.servers' in content and 'localhost:9092' in content:
                score += 3
                self.print_test("Kafka Configuration Correct", "PASS", 3, 3)
            else:
                self.print_test("Kafka Configuration Correct", "FAIL", 0, 3)

            # Test 4.4: Topic name is correct
            if 'nyc_taxicab_data' in content:
                score += 3
                self.print_test("Topic Name Correct", "PASS", 3, 3)
            else:
                self.print_test("Topic Name Correct", "FAIL", 0, 3)

            # Test 4.5: Bronx filtering logic
            if 'bronx' in content.lower() and 'PULocationID' in content and 'DOLocationID' in content:
                score += 3
                self.print_test("Bronx Filtering Present", "PASS", 3, 3)
            else:
                self.print_test("Bronx Filtering Present", "FAIL", 0, 3)

            # Test 4.6: Message production logic
            if 'producer.produce' in content and 'producer.flush' in content:
                score += 3
                self.print_test("Message Production Logic", "PASS", 3, 3)
            else:
                self.print_test("Message Production Logic", "FAIL", 0, 3)

        except Exception as e:
            self.print_test("Data Producer Script", "FAIL", 0, max_score, str(e))

        return {"score": score, "max_score": max_score, "details": "Data producer validation"}

    # ========================================================================
    # STEP 5: END-TO-END PIPELINE TEST (20 points)
    # ========================================================================

    @staticmethod
    def parse_taxi_event(value):
        """Normalize the four fields the supplied connector writes to Neo4j."""
        event = json.loads(value)
        if not isinstance(event, dict):
            raise ValueError("Expected a JSON object")
        pickup, dropoff, distance, fare = (
            event[key] for key in ('PULocationID', 'DOLocationID', 'trip_distance', 'fare_amount')
        )
        if any(type(v) not in (int, float) or not math.isfinite(v) or v <= 0
               for v in (pickup, dropoff, distance, fare)):
            raise ValueError("Expected positive finite taxi fields")
        if pickup != int(pickup) or dropoff != int(dropoff):
            raise ValueError("Location IDs must be integers")
        return {'pickup': int(pickup), 'dropoff': int(dropoff),
                'distance': float(distance), 'fare': float(fare)}

    def test_step5_kafka_messages(self) -> Dict:
        """Check for valid taxi events in the course topic (10 points)."""
        self.print_header("STEP 5.1: Testing Kafka Message Production")
        self.kafka_samples = []
        invalid = 0
        last_error = ""
        consumer = None
        try:
            consumer = Consumer({
                'bootstrap.servers': self.kafka_bootstrap,
                'group.id': f'cse511-tester-{uuid4().hex}',
                'enable.auto.commit': False,
                'auto.offset.reset': 'earliest',
            })
            consumer.subscribe([self.topic_name])
            deadline = time.monotonic() + 20
            while len(self.kafka_samples) < 5:
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    break
                message = consumer.poll(timeout=min(1.0, remaining))
                if message is None:
                    continue
                if message.error():
                    last_error = str(message.error())
                    continue
                try:
                    sample = self.parse_taxi_event(message.value())
                except (TypeError, ValueError, KeyError, OverflowError):
                    invalid += 1
                    continue
                self.kafka_samples.append(sample)
        except Exception as e:
            last_error = str(e)
        finally:
            if consumer is not None:
                consumer.close()

        if self.kafka_samples:
            score = 10
            self.print_test("Valid taxi messages in Kafka", "PASS", 10, 10,
                            f"Sampled {len(self.kafka_samples)} valid events; ignored {invalid} invalid events.")
        else:
            score = 0
            self.print_test("Valid taxi messages in Kafka", "FAIL", 0, 10,
                            f"No valid events on {self.topic_name}. Invalid events: {invalid}. "
                            f"Check the port forward and run data_producer.py. {last_error}".strip())
        return {"score": score, "max_score": 10, "details": "Kafka message validation"}

    def test_step5_neo4j_data(self) -> Dict:
        """Check the graph for the trips sampled from Kafka (10 points)."""
        self.print_header("STEP 5.2: Testing Neo4j Data Ingestion")
        samples = self.kafka_samples
        query = """
            UNWIND range(0, size($events) - 1) AS i
            WITH i, $events[i] AS event
            MATCH (p:Location)-[trip:TRIP]->(d:Location)
            WHERE p.name = event.pickup AND d.name = event.dropoff
              AND abs(trip.distance - event.distance) <= 0.000001
              AND abs(trip.fare - event.fare) <= 0.000001
            RETURN count(DISTINCT i) AS matched
        """

        def trips_visible(timeout):
            with self.neo4j_driver(timeout) as driver, driver.session() as session:
                matched = session.run(Query(query, timeout=timeout), events=samples).single()["matched"]
            if matched != len(samples):
                raise RuntimeError(f"Found {matched}/{len(samples)} sampled Kafka trips in Neo4j")
            return matched

        score = 0
        if not samples:
            self.print_test("Sampled trips in Neo4j", "FAIL", 0, 10,
                            "Cannot verify ingestion without a valid Kafka sample. Check step 5.1 first.")
        else:
            try:
                matched = self.wait_for(trips_visible, timeout=60)
                score = 10
                self.print_test("Sampled trips in Neo4j", "PASS", 10, 10,
                                f"Matched all {matched} sampled trips and their properties.")
            except RuntimeError as e:
                self.print_test("Sampled trips in Neo4j", "FAIL", 0, 10,
                                f"{e}. Check the connector status and its first error in the logs.")
        return {"score": score, "max_score": 10, "details": "Neo4j data validation"}

    # ========================================================================
    # MAIN TEST RUNNER
    # ========================================================================

    def run_all_tests(self):
        """Run all tests and generate report"""
        self.print_header("NYC TAXI DATA PIPELINE - COMPREHENSIVE TEST SUITE")
        print("This test suite validates all components according to grader.md")

        test_results = []

        # Step 1: Infrastructure (30 points)
        test_results.append(self.test_step1_zookeeper_deployment())
        test_results.append(self.test_step1_kafka_deployment())
        test_results.append(self.test_step1_kafka_connectivity())

        # Step 2: Neo4j (15 points)
        test_results.append(self.test_step2_neo4j_deployment())
        test_results.append(self.test_step2_neo4j_connectivity())

        # Step 3: Connector (15 points)
        test_results.append(self.test_step3_connector_deployment())

        # Step 4: Data Loading (20 points)
        test_results.append(self.test_step4_data_file())
        test_results.append(self.test_step4_data_producer_structure())

        # Step 5: End-to-End (20 points)
        test_results.append(self.test_step5_kafka_messages())
        test_results.append(self.test_step5_neo4j_data())

        # Generate final report
        self.generate_report(test_results)

    def generate_report(self, test_results: List[Dict]):
        """Generate final test report with rubric"""
        self.print_header("FINAL TEST REPORT & RUBRIC")

        total_score = sum(r["score"] for r in test_results)
        total_max = sum(r["max_score"] for r in test_results)
        percentage = (total_score / total_max * 100) if total_max > 0 else 0

        print("\n📊 SCORE BREAKDOWN:")
        print("-" * 70)

        categories = {
            "Infrastructure (Zookeeper + Kafka)": test_results[0:3],
            "Neo4j Deployment": test_results[3:5],
            "Kafka-Neo4j Connector": test_results[5:6],
            "Data Loading": test_results[6:8],
            "End-to-End Pipeline": test_results[8:10]
        }

        for category, results in categories.items():
            cat_score = sum(r["score"] for r in results)
            cat_max = sum(r["max_score"] for r in results)
            print(f"\n{category}:")
            print(f"  Score: {cat_score}/{cat_max} points")
            for r in results:
                print(f"    - {r['details']}: {r['score']}/{r['max_score']}")

        print("\n" + "=" * 70)
        print(f"TOTAL SCORE: {total_score}/{total_max} ({percentage:.1f}%)")
        print("=" * 70)

        # Grade assignment
        if percentage >= 90:
            grade = "A"
        elif percentage >= 80:
            grade = "B"
        elif percentage >= 70:
            grade = "C"
        elif percentage >= 60:
            grade = "D"
        else:
            grade = "F"

        print(f"\nFINAL GRADE: {grade}")

        # Recommendations
        print("\n📋 RECOMMENDATIONS:")
        if total_score < total_max:
            print("\nAreas needing attention:")
            for i, result in enumerate(test_results):
                if result["score"] < result["max_score"]:
                    print(f"  - {result['details']}")
        else:
            print("  ✓ All published checks passed.")

        return total_score, total_max


def main():
    """Main entry point"""
    print("""
╔═══════════════════════════════════════════════════════════════════╗
║     NYC TAXI DATA PIPELINE - AUTOMATED TEST SUITE                 ║
║     Tests infrastructure, data flow, and end-to-end pipeline      ║
╚═══════════════════════════════════════════════════════════════════╝
    """)

    print("\n⚠️  PREREQUISITES:")
    print("   1. Minikube must be running")
    print("   2. All deployments must be applied:")
    print("      - kubectl apply -f zookeeper-setup.yaml")
    print("      - kubectl apply -f kafka-setup.yaml")
    print("      - helm install my-neo4j-release neo4j/neo4j -f neo4j-values.yaml")
    print("      - kubectl apply -f neo4j-service.yaml")
    print("      - kubectl apply -f kafka-neo4j-connector.yaml")
    print("   3. Port forwarding must be active in separate terminals:")
    print("      - kubectl port-forward svc/kafka-service 9092:9092")
    print("      - kubectl port-forward svc/neo4j-service 7474:7474 7687:7687")
    print("\n")

    # Run tests
    suite = PipelineTestSuite()
    suite.run_all_tests()


if __name__ == "__main__":
    main()
