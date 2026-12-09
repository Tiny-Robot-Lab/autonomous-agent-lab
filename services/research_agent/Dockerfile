FROM python:3.12-slim@sha256:5b5fe805d367f8f5a359ded6ab2652b7f9a206453ee6ee789c0045ba6ec15016
ENV PYTHONDONTWRITEBYTECODE=1 PYTHONUNBUFFERED=1 PYTHONPATH=/app/src:/app/contracts:/app/policy:/app/infrastructure
WORKDIR /app
COPY services/research_agent/requirements.lock .
RUN python -m pip install --no-cache-dir --require-hashes --only-binary :all: -r requirements.lock
RUN groupadd --system --gid 10001 app && useradd --system --uid 10001 --gid app --home-dir /nonexistent --shell /usr/sbin/nologin app
COPY scripts/container/redis_secret_entrypoint.py /usr/local/bin/redis-secret-entrypoint.py
COPY --chown=10001:10001 packages/contracts/src /app/contracts
COPY --chown=10001:10001 packages/policy/src /app/policy
COPY --chown=10001:10001 packages/infrastructure/src /app/infrastructure
COPY --chown=10001:10001 services/research_agent/src /app/src
RUN find /app/contracts /app/policy /app/infrastructure /app/src -type d -exec chmod 0750 {} + \
    && find /app/contracts /app/policy /app/infrastructure /app/src -type f -exec chmod 0640 {} +
ENTRYPOINT ["python", "/usr/local/bin/redis-secret-entrypoint.py"]
CMD ["python", "-m", "research_agent.main"]
