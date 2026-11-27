# Relay AoW2 Peru — Railway
# Python stdlib saja, tanpa dependensi.
FROM python:3.12-slim
WORKDIR /app
COPY relay_server.py .
EXPOSE 19199
CMD ["python3", "relay_server.py", "--host", "0.0.0.0", "--port", "19199"]
