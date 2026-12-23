# Image Spark untuk analysis_hdfs.py: image resmi + numpy (dibutuhkan Spark MLlib).
#   docker build -t weatherpulse-spark spark/
FROM spark:3.5.8-python3

USER root
RUN pip install --no-cache-dir numpy==1.26.4

# Berjalan sebagai root supaya user HDFS sama dengan consumer (root) dan bisa
# menulis ke /data/weather/hasil serta dashboard/data di folder yang di-mount.
ENV HADOOP_USER_NAME=root
WORKDIR /app
