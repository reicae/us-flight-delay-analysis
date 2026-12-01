# lightweight Python image
FROM python:3.10-slim

# Install Java
RUN apt-get update && \
    apt-get install -y default-jre && \
    rm -rf /var/lib/apt/lists/*

# Set the working directory inside the container
WORKDIR /app

# Copy requirements and install them
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

# Copy your pipeline code into the container
COPY flight_pipeline.py .

# Run the pipeline when the container starts
CMD ["python", "flight_pipeline.py"]