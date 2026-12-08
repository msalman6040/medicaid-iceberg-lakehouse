"""spark-submit entry point (EMR Serverless). Ship the lakehouse package with --py-files."""
from lakehouse.pipeline import main

if __name__ == "__main__":
    main()
