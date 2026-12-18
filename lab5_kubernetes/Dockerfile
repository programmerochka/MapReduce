FROM python:3.12-slim
WORKDIR /app
COPY lab5_kubernetes/requirements.txt /app/requirements.txt
RUN pip install --no-cache-dir -r requirements.txt
COPY jobs /app/jobs
COPY step_mapreduce.py /app/step_mapreduce.py
COPY lab5_kubernetes/worker.py /app/worker.py
ENV PYTHONUNBUFFERED=1 PYTHONPATH=/app
ENTRYPOINT ["python", "/app/worker.py"]
