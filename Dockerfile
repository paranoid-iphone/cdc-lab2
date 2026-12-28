FROM python:3.13-alpine
WORKDIR /app
COPY node.py .
ENV PYTHONUNBUFFERED=1
USER nobody
CMD ["python", "node.py"]
