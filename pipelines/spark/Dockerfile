ARG SPARK_VERSION=4.3.0
FROM apache/spark:${SPARK_VERSION}-scala2.13-java17-python3-ubuntu

USER root

# S3A 커넥터: Spark 4.3 에 번들된 Hadoop 3.5.0 과 버전을 맞추고, Hadoop 이 요구하는 AWS SDK v2 bundle 을 넣는다
ARG HADOOP_AWS_VERSION=3.5.0
ARG AWS_SDK_V2_VERSION=2.35.4
# hadoop-aws 3.5 는 S3 Analytics Accelerator 라이브러리도 필요하다 (없으면 NoClassDefFoundError: .../ObjectClient)
ARG S3_ANALYTICS_ACCELERATOR_VERSION=1.3.1
ADD https://repo1.maven.org/maven2/org/apache/hadoop/hadoop-aws/${HADOOP_AWS_VERSION}/hadoop-aws-${HADOOP_AWS_VERSION}.jar /opt/spark/jars/
ADD https://repo1.maven.org/maven2/software/amazon/awssdk/bundle/${AWS_SDK_V2_VERSION}/bundle-${AWS_SDK_V2_VERSION}.jar /opt/spark/jars/
ADD https://repo1.maven.org/maven2/software/amazon/s3/analyticsaccelerator/analyticsaccelerator-s3/${S3_ANALYTICS_ACCELERATOR_VERSION}/analyticsaccelerator-s3-${S3_ANALYTICS_ACCELERATOR_VERSION}.jar /opt/spark/jars/
RUN chmod 644 /opt/spark/jars/*.jar

COPY jobs/ /opt/spark/work-dir/jobs/

USER spark
