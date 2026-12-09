FROM python:3.11-slim

WORKDIR /app
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY main.py .

RUN useradd --system --uid 10001 appuser
USER appuser

EXPOSE 8000
CMD ["python", "-u", "main.py"]
