#!/bin/bash

# Usage: ./generate_files.sh <number_of_files> <size_in_bytes>
if [ $# -ne 2 ]; then
    echo "Usage: $0 <number_of_files> <size_in_bytes>"
    exit 1
fi

N=$1
SIZE=$2

for i in $(seq 101 $N); do
    FILENAME="test_file_large_100KB_${i}.txt"
    # Create a file of size $SIZE filled with random data
    head -c $SIZE </dev/urandom > "$FILENAME"
    echo "Generated $FILENAME of size $SIZE bytes"
done
