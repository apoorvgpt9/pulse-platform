# PULSE Flink image (Tier B): the upstream image plus the Hadoop client (Iceberg's FileIO configuration needs it,
# as at Tier A) and every PULSE job jar under usrlib (FlinkDeployment jarURI local:///opt/flink/usrlib/...).
FROM flink:2.3.0-java21
COPY lib/ /opt/flink/lib/
COPY usrlib/ /opt/flink/usrlib/
