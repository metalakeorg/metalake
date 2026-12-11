# Byte counters on Polaris's TCP traffic to PostgreSQL and S3; run with --network container:<polaris> --cap-add NET_ADMIN
FROM alpine:3.22
RUN apk add --no-cache nftables python3
COPY entry.sh serve.py /opt/q5/
RUN chmod +x /opt/q5/entry.sh
ENV Q5_PG_PORT=5432 Q5_S3_PORT=443 Q5_COUNTERS_PORT=9100
ENTRYPOINT ["/opt/q5/entry.sh"]
