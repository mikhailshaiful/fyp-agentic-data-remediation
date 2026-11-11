FROM python:3.11-slim

WORKDIR /app

# Copy the executor and library
COPY executor.py transformation_library.py /app/

# Install pandas for data manipulation
RUN pip install pandas

# Set the executor as the entrypoint
ENTRYPOINT ["python", "executor.py"]
