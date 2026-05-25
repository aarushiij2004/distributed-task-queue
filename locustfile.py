"""
Load test with Locust.

Install: pip install locust
Run:     locust -f locustfile.py --host http://localhost:8000
Then open http://localhost:8089 and ramp up to 200 users.

Record p99 latency and req/sec from the Locust UI — those go on your resume.
"""
import random
from locust import HttpUser, task, between


class TaskQueueUser(HttpUser):
    wait_time = between(0.1, 0.5)
    headers = {"X-API-Key": "dev-secret-key"}

    def on_start(self):
        self.submitted_ids = []

    @task(3)
    def submit_job(self):
        job_type = random.choice(["noop", "send_email", "resize_image"])
        payload = {"type": job_type}
        if job_type == "send_email":
            payload.update({"to": "test@example.com", "subject": "Load test"})
        elif job_type == "resize_image":
            payload.update({"url": "https://example.com/img.jpg", "width": 800, "height": 600})

        with self.client.post(
            "/jobs",
            json={"payload": payload, "priority": random.randint(1, 10)},
            headers=self.headers,
            catch_response=True,
        ) as resp:
            if resp.status_code == 201:
                self.submitted_ids.append(resp.json()["id"])
                resp.success()
            else:
                resp.failure(f"Submit failed: {resp.status_code}")

    @task(2)
    def poll_job_status(self):
        if not self.submitted_ids:
            return
        job_id = random.choice(self.submitted_ids)
        self.client.get(f"/jobs/{job_id}", headers=self.headers)

    @task(1)
    def list_jobs(self):
        self.client.get("/jobs?limit=20", headers=self.headers)

    @task(1)
    def health_check(self):
        self.client.get("/health")
