# =============================================================================
# TelcoPay Lakehouse - Dagster Container Image (Multi-Stage Build)
# Builder stage compiles wheels with build-essential
# Runtime stage drops compiler tooling to keep production image slim
# =============================================================================

FROM python:3.11-slim AS builder

RUN apt-get update \
  && apt-get install -y --no-install-recommends \
         build-essential \
         curl \
         git \
  && apt-get clean \
  && rm -rf /var/lib/apt/lists/*

WORKDIR /install
COPY requirements.runtime.txt ./
RUN pip install --no-cache-dir --require-hashes --prefix=/install/prefix -r requirements.runtime.txt

# ---------------------------------------------------------------------------
# Final Runtime Stage
# ---------------------------------------------------------------------------
FROM python:3.11-slim

RUN apt-get update \
  && apt-get install -y --no-install-recommends \
         curl \
         git \
  && apt-get autoremove -yqq --purge \
  && apt-get clean \
  && rm -rf /var/lib/apt/lists/*

COPY --from=builder /install/prefix /usr/local

ENV DAGSTER_HOME=/opt/dagster/dagster_home
RUN mkdir -p ${DAGSTER_HOME} /opt/dagster/app

RUN groupadd -g 10001 telcopay \
  && useradd -m -u 10001 -g telcopay -s /bin/bash telcopay \
  && chown -R telcopay:telcopay /opt/dagster

WORKDIR /opt/dagster/app

COPY --chown=telcopay:telcopay . .

USER telcopay

CMD ["dagster-webserver", "-h", "0.0.0.0", "-p", "3000", "-m", "telcopay_orchestration"]
