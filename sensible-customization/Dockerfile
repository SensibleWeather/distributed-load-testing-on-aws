FROM public.ecr.aws/aws-solutions/distributed-load-testing-on-aws-load-tester:v4.1.0

USER root

COPY load-test.sh /load-test.sh
COPY k6-shim /usr/local/bin/k6-shim

RUN chmod +x /load-test.sh /usr/local/bin/k6-shim

ENTRYPOINT ["/load-test.sh"]
