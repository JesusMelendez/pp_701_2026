FROM apache/spark:3.5.3

USER root

# La imagen trae Python 3.8. El repo usa list[str] y pide Python >= 3.11.
RUN ln -sfn /opt/spark /usr/local/spark \
    && ls /usr/local/spark/python/lib/py4j-0.10.9.7-src.zip \
    && apt-get update \
    && apt-get install -y --no-install-recommends ca-certificates curl \
    && rm -rf /var/lib/apt/lists/* \
    && curl -LsSf https://astral.sh/uv/install.sh | env UV_INSTALL_DIR=/usr/local/bin sh \
    && uv python install 3.11 \
    && ln -sfn "$(uv python find 3.11)" /usr/local/bin/python3.11 \
    && python3.11 --version

ENV SPARK_HOME=/usr/local/spark
ENV PATH="/opt/venv/bin:${SPARK_HOME}/bin:${PATH}"
ENV PYTHONPATH=/opt/app
ENV PYSPARK_PYTHON=/opt/venv/bin/python
ENV PYSPARK_DRIVER_PYTHON=/opt/venv/bin/python
ENV SPARK_DRIVER_MEMORY=3g

WORKDIR /opt/app
COPY requirements.txt .
RUN uv venv /opt/venv --python /usr/local/bin/python3.11 \
    && uv pip install --python /opt/venv/bin/python -r requirements.txt

COPY bronze_layer bronze_layer
COPY silver_layer silver_layer
COPY gold_layer gold_layer
COPY main.py observatorio_cuidados.py enasic_esquema.txt ./
COPY entrypoint.sh /entrypoint.sh
RUN sed -i 's/\r$//' /entrypoint.sh && chmod +x /entrypoint.sh \
    && mkdir -p /home/joyvan/work/cuidados_observatorio/datasets

WORKDIR /home/joyvan/work/cuidados_observatorio
ENTRYPOINT ["/entrypoint.sh"]
