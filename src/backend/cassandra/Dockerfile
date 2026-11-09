# Low-latency serving store for BR1 alerts, BR2 submission status, and BR5 risk scores.
FROM cassandra:5.0.9

# Single-node dev cluster; cap the heap so the whole stack fits on a laptop.
ENV CASSANDRA_CLUSTER_NAME=oulad \
    CASSANDRA_DC=dc1 \
    CASSANDRA_ENDPOINT_SNITCH=GossipingPropertyFileSnitch \
    MAX_HEAP_SIZE=1G \
    HEAP_NEWSIZE=256M

COPY schema.cql /opt/oulad/schema.cql
COPY init-schema.sh /opt/oulad/init-schema.sh
RUN chmod 755 /opt/oulad/init-schema.sh
