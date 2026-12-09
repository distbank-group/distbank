FROM python:3.12-slim

WORKDIR /app
ENV PYTHONUNBUFFERED=1 PYTHONDONTWRITEBYTECODE=1

COPY bank/ /app/bank/

EXPOSE 8000 9000
CMD ["python", "-m", "bank.node"]
