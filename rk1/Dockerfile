FROM apache/spark:4.0.1-python3
USER root
RUN python3 -m pip install --no-cache-dir --target /opt/rkdeps pyarrow==17.0.0 "numpy<2"
ENV PYTHONPATH=/opt/rkdeps:/opt/spark/python:/opt/spark/python/lib/py4j-0.10.9.9-src.zip:/work
ENV SPARK_HOME=/opt/spark
USER 185
WORKDIR /work/rk1
ENTRYPOINT ["python3","run.py"]
