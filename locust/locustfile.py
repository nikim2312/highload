from locust import HttpUser, task, between
import random
import time

class GoServiceUser(HttpUser):
    wait_time = between(0, 0.001)  # Tight wait to push RPS

    @task(5)
    def ingest(self):
        now = int(time.time() * 1000)
        payload = {
            "timestamp": now,
            "cpu": random.uniform(10, 90),
            "rps": random.uniform(800, 1200)  # synthetic traffic peaks
        }
        self.client.post("/ingest", json=payload)

    @task(1)
    def analyze(self):
        self.client.get("/analyze")