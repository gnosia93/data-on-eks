ARG SPARK_VERSION=3.5.6
FROM apache/spark:${SPARK_VERSION}-scala2.12-java17-python3-ubuntu

USER root

# S3A 커넥터 (Spark 3.5 번들 Hadoop 3.3.4 와 버전을 맞춘다)
ARG HADOOP_AWS_VERSION=3.3.4
ARG AWS_SDK_BUNDLE_VERSION=1.12.262
ADD https://repo1.maven.org/maven2/org/apache/hadoop/hadoop-aws/${HADOOP_AWS_VERSION}/hadoop-aws-${HADOOP_AWS_VERSION}.jar /opt/spark/jars/
ADD https://repo1.maven.org/maven2/com/amazonaws/aws-java-sdk-bundle/${AWS_SDK_BUNDLE_VERSION}/aws-java-sdk-bundle-${AWS_SDK_BUNDLE_VERSION}.jar /opt/spark/jars/
RUN chmod 644 /opt/spark/jars/*.jar

COPY jobs/ /opt/spark/work-dir/jobs/

USER spark
