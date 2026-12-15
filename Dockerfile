FROM python:3.12-slim

# System deps for RDKit (libGL, libX11) and curl for Vina download
RUN apt-get update && apt-get install -y --no-install-recommends \
    curl ca-certificates libgl1 libglib2.0-0 libxrender1 libxext6 \
    && rm -rf /var/lib/apt/lists/*

# Install AutoDock Vina static binary (official release, x86_64)
RUN mkdir -p /opt/vina \
    && curl -fsSL -o /opt/vina/vina \
       https://github.com/ccsb-scripps/AutoDock-Vina/releases/download/v1.2.5/vina_1.2.5_linux_x86_64 \
    && chmod +x /opt/vina/vina \
    && ln -s /opt/vina/vina /usr/local/bin/vina \
    && vina --version

WORKDIR /app
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY main.py .
COPY app ./app

ENV PORT=10000
EXPOSE 10000
CMD ["uvicorn", "main:app", "--host", "0.0.0.0", "--port", "10000"]
