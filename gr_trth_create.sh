#!/bin/bash

# Usage: ./run_grep.sh "grep_pattern" /path/to/logs /path/to/output

#if [ "$#" -ne 3 ]; then
#    echo "Usage: $0 \"<grep_command>\" <log_folder> <output_folder>"
#    exit 1
#fi

#GREP_CMD="-i "301""
GREP_CMD="131.212.143.27"

LOG_DIR="/d/Masters/Fall 25/Distributed Systems/MP1/code/dlq-g33/src/logs/"
OUTPUT_DIR="/d/Masters/Fall 25/Distributed Systems/MP1/code/dlq-g33/src/ground_truth/"

# Create output folder if it doesn't exist
mkdir -p "$OUTPUT_DIR"

# Loop over all log files
for log_file in "$LOG_DIR"/*.log; do
    # Use quotes to handle spaces in filenames
    filename=$(basename "$log_file")

    # Remove .log extension
    base="${filename%.log}"

#    output_file="$OUTPUT_DIR/$filename"
    output_file="$OUTPUT_DIR/${base}_truth.log"

    # Run grep safely with quotes
    grep $GREP_CMD "$log_file" > "$output_file"

    echo "Saved grep output for $filename -> $output_file"
done
