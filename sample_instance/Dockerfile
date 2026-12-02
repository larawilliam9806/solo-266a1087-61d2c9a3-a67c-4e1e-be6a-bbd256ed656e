FROM python:3.11-slim

WORKDIR /app

COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY app.py batches.py ./

EXPOSE 8000
# uvicorn 单进程：重启模拟依赖进程内状态，多 worker 会使故障/计数器语义混乱
CMD ["uvicorn", "app:app", "--host", "0.0.0.0", "--port", "8000"]
