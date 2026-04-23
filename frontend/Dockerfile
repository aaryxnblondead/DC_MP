FROM python:3.11-slim

WORKDIR /app

# Install dependencies
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

# Copy the Streamlit app code
COPY app.py .

# Expose the Streamlit port
EXPOSE 8501

# Command to run the app
# The shared volume will be mounted at /shared
CMD ["streamlit", "run", "app.py", "--server.address=0.0.0.0"]
