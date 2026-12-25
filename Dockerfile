FROM python:3.13-slim
WORKDIR /app
COPY node.py .
ENV PYTHONUNBUFFERED=1
EXPOSE 8000
USER nobody
CMD ["python", "node.py"]
