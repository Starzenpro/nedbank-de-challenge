FROM nedbank-de-challenge/base:1.0

WORKDIR /app

# Copy your pipeline code
COPY pipeline/ ./pipeline/
COPY config/ ./config/

# Set Python path (no $ sign here - we're setting the variable, not using it)
ENV PYTHONPATH="/app"

# Run the pipeline
CMD ["python", "-m", "pipeline.run_all"]
