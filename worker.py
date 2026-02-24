import os
import time
import json
import random
import datetime
from celery import Celery
import redis
import cv2
from database import SessionLocal
from models import MeasurementJob, JobStatus

REDIS_URL = os.getenv("REDIS_URL", "redis://localhost:6379/0")

celery_app = Celery(
    "worker",
    broker=REDIS_URL,
    backend=REDIS_URL
)

redis_client = redis.from_url(REDIS_URL)

@celery_app.task(name="process_image")
def process_image(job_id: str):
    db = SessionLocal()
    job = db.query(MeasurementJob).filter(MeasurementJob.id == job_id).first()
    
    if not job:
        db.close()
        return
    
    try:
        job.status = JobStatus.PROCESSING
        db.commit()

        # Update via redis pub/sub for WebSocket
        redis_client.publish(f"job_updates", json.dumps({"job_id": job_id, "status": "PROCESSING"}))

        # Simulate heavy computer vision task
        # 1. Load image (using OpenCV)
        image_path = job.image_path
        if os.path.exists(image_path):
            img = cv2.imread(image_path)
            # Just do a minor shape check if valid
            if img is not None:
                height, width, _ = img.shape
            else:
                raise Exception("Failed to read image via OpenCV")
        else:
             raise Exception("Image file not found")
        
        # 2. Simulate processing time (Pose Estimation, etc.)
        time.sleep(5)
        
        # 3. Dummy results
        results = {
            "shoulder_width_cm": round(random.uniform(40.0, 50.0), 1),
            "inseam_cm": round(random.uniform(70.0, 90.0), 1),
            "chest_cm": round(random.uniform(90.0, 110.0), 1)
        }

        job.status = JobStatus.COMPLETED
        job.results = results
        job.completed_at = datetime.datetime.utcnow()
        db.commit()
        
        # Publish completion
        redis_client.publish(f"job_updates", json.dumps({"job_id": job_id, "status": "COMPLETED", "results": results}))

    except Exception as e:
        db.rollback()
        job.status = JobStatus.FAILED
        job.error_message = str(e)
        job.completed_at = datetime.datetime.utcnow()
        db.commit()
        
        redis_client.publish(f"job_updates", json.dumps({"job_id": job_id, "status": "FAILED", "error": str(e)}))
    finally:
        db.close()
