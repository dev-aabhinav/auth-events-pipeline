# The simulator uses only Python's standard library, so the image needs no
# pip install: copy the package and run it.
FROM python:3.12-slim

# Print log lines immediately instead of buffering them (docker logs -f).
ENV PYTHONUNBUFFERED=1
WORKDIR /app
COPY simulator/ simulator/

# Do not run as root inside the container.
USER nobody

ENTRYPOINT ["python", "-m", "simulator"]
CMD ["forever"]
