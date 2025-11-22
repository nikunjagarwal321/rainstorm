#!/bin/bash

SERVER_ADDR="127.0.0.1:5000"

# Loop 100 times
for i in $(seq 101 200); do
    SOURCE_FILE="test_file_large_100KB_$i.txt"
    TARGET_FILE="test_file_large_hydfs_$i.txt"

    # Build the command string
    CMD="create $SOURCE_FILE $TARGET_FILE"

    # Call your existing send_command.sh script
    ./send_command.sh $SERVER_ADDR "$CMD"

    # Optional: wait a little to avoid overwhelming the server
    sleep 0.1
done
