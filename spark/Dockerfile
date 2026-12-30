FROM spark:4.1.1-python3
USER root
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
USER spark