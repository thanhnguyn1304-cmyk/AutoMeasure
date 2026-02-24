import os
import uuid
import json
import asyncio
from fastapi import FastAPI, Depends, File, UploadFile, HTTPException, WebSocket, WebSocketDisconnect
from fastapi.responses import HTMLResponse
from sqlalchemy.orm import Session
import redis.asyncio as aioredis
from celery import Celery

from database import engine, get_db
import models
from worker import celery_app

# Create tables
models.Base.metadata.create_all(bind=engine)

app = FastAPI(title="AI Uniform Measurement System API")

UPLOAD_DIR = os.getenv("UPLOAD_DIR", "uploads")
REDIS_URL = os.getenv("REDIS_URL", "redis://localhost:6379/0")

# Ensure upload directory exists
os.makedirs(UPLOAD_DIR, exist_ok=True)

@app.get("/", response_class=HTMLResponse)
async def get_index():
    with open("index.html", "r") as f:
        return f.read()

@app.get("/upload-url")
def get_upload_url():
    """Simulates generating a presigned URL for S3 direct upload"""
    file_id = str(uuid.uuid4())
    # In a real app, this would be an S3 presigned URL
    upload_url = f"/upload/{file_id}"
    return {"file_id": file_id, "upload_url": upload_url}

@app.post("/upload/{file_id}")
async def upload_file(file_id: str, file: UploadFile = File(...)):
    """Simulates direct upload to S3 using the generated URL"""
    file_extension = file.filename.split('.')[-1] if '.' in file.filename else 'jpg'
    file_path = os.path.join(UPLOAD_DIR, f"{file_id}.{file_extension}")
    
    with open(file_path, "wb") as buffer:
        content = await file.read()
        buffer.write(content)
        
    return {"message": "File uploaded successfully", "file_path": file_path}

@app.post("/jobs")
def create_job(file_path: str, db: Session = Depends(get_db)):
    """Triggers the measurement job processing in Celery"""
    if not os.path.exists(file_path):
        raise HTTPException(status_code=400, detail="Image file not found")
        
    job = models.MeasurementJob(image_path=file_path)
    db.add(job)
    db.commit()
    db.refresh(job)
    
    # Send task to celery
    celery_app.send_task("process_image", args=[job.id])
    
    return {"job_id": job.id, "status": job.status, "message": "Job queued"}

@app.get("/jobs/{job_id}")
def get_job_status(job_id: str, db: Session = Depends(get_db)):
    """Polling endpoint for job status (optional, frontend might use WS instead)"""
    job = db.query(models.MeasurementJob).filter(models.MeasurementJob.id == job_id).first()
    if not job:
        raise HTTPException(status_code=404, detail="Job not found")
        
    return {
        "job_id": job.id,
        "status": job.status,
        "results": job.results,
        "error": job.error_message
    }

@app.websocket("/ws/{job_id}")
async def websocket_endpoint(websocket: WebSocket, job_id: str):
    await websocket.accept()
    
    # Connect to Redis
    redis = aioredis.from_url(REDIS_URL)
    pubsub = redis.pubsub()
    await pubsub.subscribe("job_updates")
    
    try:
        # Check initial database state first
        db = next(get_db())
        job = db.query(models.MeasurementJob).filter(models.MeasurementJob.id == job_id).first()
        if job and job.status in [models.JobStatus.COMPLETED, models.JobStatus.FAILED]:
             await websocket.send_json({
                 "job_id": job.id, 
                 "status": job.status, 
                 "results": job.results,
                 "error": job.error_message
             })
             return # Job is already done
             
        # Wait for updates from Redis
        while True:
            # Check for disconnect
            try:
                 message = await asyncio.wait_for(pubsub.get_message(ignore_subscribe_messages=True), timeout=1.0)
                 if message:
                     data = json.loads(message["data"])
                     if data.get("job_id") == job_id:
                         await websocket.send_json(data)
                         if data.get("status") in ["COMPLETED", "FAILED"]:
                             break # Job finished
            except asyncio.TimeoutError:
                 # Standard timeout, let's keep waiting. Also allows checking if client disconnected.
                 continue
                 
    except WebSocketDisconnect:
        print(f"Client disconnected for job {job_id}")
    except Exception as e:
        print(f"WebSocket Error: {str(e)}")
    finally:
        await pubsub.unsubscribe("job_updates")
        await redis.close()
