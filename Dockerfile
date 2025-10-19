# Use Python base image
FROM python:3.12-slim

# Set working directory inside container
WORKDIR /app

# Copy all project files
COPY . .

# Install dependencies
RUN pip install --no-cache-dir -r requirements.txt

# Default command (keeps container running)
CMD ["tail", "-f", "/dev/null"]
