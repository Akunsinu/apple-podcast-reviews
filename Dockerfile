FROM python:3.11-slim

WORKDIR /app

# Install dependencies
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

# Copy application files
COPY app.py .
COPY scrape_reviews.py .

# Create data directory for SQLite database
RUN mkdir -p /data

# Set environment variables
ENV DATA_DIR=/data
ENV PORT=7000
ENV SYNC_HOUR=3
ENV SYNC_MINUTE=0

# Expose the web port
EXPOSE 7000

# Run the web GUI
CMD ["python", "app.py"]
