FROM python:3.12.12-slim-bookworm

COPY requirements.txt /tmp/upa-requirements.txt
RUN python -m pip install --no-cache-dir -r /tmp/upa-requirements.txt

WORKDIR /project
