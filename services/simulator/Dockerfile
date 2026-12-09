FROM python:3.11-slim

WORKDIR /app
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY main.py .

# jalankan sebagai non-root user (security best practice)
RUN useradd --system --uid 10001 appuser
USER appuser

CMD ["python", "-u", "main.py"]
