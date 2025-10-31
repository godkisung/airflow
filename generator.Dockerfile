FROM python:3.12.12

WORKDIR /app

RUN pip install kafka faker pandas

COPY scripts/generater.py .

CMD ["python", "generater.py"]

