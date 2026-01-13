FROM python:3.9-slim

WORKDIR /app

# Copy requirements and install dependencies
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

# Copy application code
COPY sensor_simulator.py .

# Run the simulator
CMD ["python", "sensor_simulator.py"]
