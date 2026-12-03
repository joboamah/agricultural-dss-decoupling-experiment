# Bench image: load generator, samplers, orchestrator and analysis.
FROM python:3.12-slim
WORKDIR /bench
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY *.py ./
ENTRYPOINT ["python", "run_experiment.py"]
