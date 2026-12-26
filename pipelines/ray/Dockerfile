# Ray CPU 이미지: head / CPU worker / RayJob submitter 공용
ARG RAY_VERSION=2.47.1
FROM rayproject/ray:${RAY_VERSION}-py311

RUN pip install --no-cache-dir \
      "xgboost==2.1.4" \
      "boto3>=1.35" \
      "s3fs>=2024.6.0"

COPY --chown=ray:users jobs/ /home/ray/pipelines/
WORKDIR /home/ray/pipelines
