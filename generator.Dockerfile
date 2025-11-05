FROM python:3.12.12

WORKDIR /app

RUN pip install faker requests pandas

COPY scripts/web_log_generater.py .

CMD ["python", "web_log_generater.py"]


