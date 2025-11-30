# RainStorm Usage Examples

This document provides examples of how to use the Filter and Transform executables with RainStorm.

## Prerequisites

1. **Build the executables**:
   ```bash
   # Build filter executable
   cd task_executable/filter
   go build -o filter filter.go
   
   # Build transform executable
   cd ../transform
   go build -o transform transform.go
   
   # Or build from the rainstorm root directory:
   go build -o task_executable/filter/filter ./task_executable/filter/filter.go
   go build -o task_executable/transform/transform ./task_executable/transform/transform.go
   ```

2. **Ensure executables are in the correct location** or use absolute paths in the command.

## RainStorm Command Format

```
RainStorm <Nstages> <Ntasks_per_stage> <op1_exe> <op2_exe> ... <opNstages_exe> <hydfs_src_directory> <hydfs_dest_filename> <exactly_once> <autoscale_enabled> <INPUT_RATE> <LW> <HW>
```

Where:
- `Nstages`: Number of processing stages (stages 1 to N)
- `Ntasks_per_stage`: Number of tasks per stage
- `op1_exe`, `op2_exe`, ...: Executable paths for each processing stage
- `hydfs_src_directory`: HyDFS source directory (stage 0 reads from here)
- `hydfs_dest_filename`: HyDFS output file (final stage writes here)
- `exactly_once`: true/false
- `autoscale_enabled`: true/false
- `INPUT_RATE`: Tuples per second for source stage
- `LW`: Lower watermark
- `HW`: Higher watermark

## Example 1: Using Transform Only (1 Stage)

**Scenario**: Read data from HyDFS, transform to extract first 3 comma-separated fields, write to output.

```bash
RainStorm 1 2 ./task_executable/transform/transform /path/to/source/dir /path/to/output.txt false false 100 10 20
```

**Explanation**:
- `1`: 1 processing stage (stage 1 uses transform)
- `2`: 2 tasks per stage
- `./task_executable/transform/transform`: Transform executable for stage 1
- `/path/to/source/dir`: Source directory (stage 0 reads from here)
- `/path/to/output.txt`: Output file (final stage writes here)
- `false false`: exactly_once=false, autoscale_enabled=false
- `100 10 20`: Input rate=100, LW=10, HW=20

**Flow**:
- Stage 0: Reads files from `/path/to/source/dir`, creates tuples
- Stage 1: Transform stage - extracts fields 1-3 from comma-separated values
- Final output: Written to `/path/to/output.txt`

## Example 2: Using Filter Only (1 Stage)

**Note**: The filter executable requires a pattern argument. Currently, the CLI doesn't support passing arguments to executables directly. You have two options:

### Option A: Create a wrapper script (Recommended)
Create a wrapper script that calls filter with the pattern:

```bash
#!/bin/bash
# filter_wrapper.sh
/Users/nikunjagarwal/Desktop/uiuc_mcs/CS425/rainstorm/task_executable/filter/filter "ERROR" "$@"
```

Make it executable:
```bash
chmod +x filter_wrapper.sh
```

Then use:
```bash
RainStorm 1 2 ./filter_wrapper.sh /path/to/source/dir /path/to/output.txt false false 100 10 20
```

### Option B: Use absolute path with wrapper
You can also use the absolute path directly in a wrapper:

```bash
#!/bin/bash
# filter_error.sh - filters tuples containing "ERROR"
/Users/nikunjagarwal/Desktop/uiuc_mcs/CS425/rainstorm/task_executable/filter/filter "ERROR" "$@"
```

**Direct usage example** (for testing):
```bash
# Test filter directly
echo '{"ID":"1","Key":"k1","Value":"This is an ERROR message","Timestamp":"2024-01-01T00:00:00Z"}' | /Users/nikunjagarwal/Desktop/uiuc_mcs/CS425/rainstorm/task_executable/filter/filter "ERROR"
```

## Example 3: Filter Then Transform (2 Stages)

**Scenario**: Filter tuples containing "ERROR", then transform to extract first 3 fields.

```bash
# Create wrapper script first (see Example 2, Option A)
# Then use:
RainStorm 2 2 ./filter_wrapper.sh ./task_executable/transform/transform /path/to/source/dir /path/to/output.txt false false 100 10 20

# Or with absolute paths:
RainStorm 2 2 /absolute/path/to/filter_wrapper.sh /absolute/path/to/task_executable/transform/transform /path/to/source/dir /path/to/output.txt false false 100 10 20
```

**Explanation**:
- `2`: 2 processing stages
- `2`: 2 tasks per stage
- `./filter_wrapper.sh`: Stage 1 - Filter operation (filters tuples with "ERROR")
- `./task_executable/transform/transform`: Stage 2 - Transform operation (extracts fields 1-3)
- `/path/to/source/dir`: Source directory
- `/path/to/output.txt`: Output file
- `false false`: exactly_once=false, autoscale_enabled=false
- `100 10 20`: Input rate=100, LW=10, HW=20

**Flow**:
- Stage 0: Reads files from source directory
- Stage 1: Filter stage - only passes tuples containing "ERROR"
- Stage 2: Transform stage - extracts fields 1-3 from remaining tuples
- Final output: Written to `/path/to/output.txt`

## Example 4: Transform Then Filter (2 Stages)

**Scenario**: Transform first, then filter the transformed data.

```bash
# Assuming you have a wrapper script for filter with pattern "admin"
RainStorm 2 3 ./task_executable/transform/transform ./filter_wrapper.sh /path/to/source/dir /path/to/output.txt false false 50 5 15
```

**Explanation**:
- `2`: 2 processing stages
- `3`: 3 tasks per stage
- `./task_executable/transform/transform`: Stage 1 - Transform operation
- `./filter_wrapper.sh`: Stage 2 - Filter operation (filters tuples with "admin")
- `/path/to/source/dir`: Source directory
- `/path/to/output.txt`: Output file
- `false false`: exactly_once=false, autoscale_enabled=false
- `50 5 15`: Input rate=50, LW=5, HW=15

## Example 5: Multiple Transform Stages (3 Stages)

**Scenario**: Apply transform multiple times (though this may not be practical, it demonstrates the pattern).

```bash
RainStorm 3 2 ./task_executable/transform/transform ./task_executable/transform/transform ./task_executable/transform/transform /path/to/source/dir /path/to/output.txt false false 100 10 20
```

## Important Notes

1. **Executable Paths**: Use absolute paths or paths relative to where RainStorm is executed. The executables are resolved relative to the current working directory.

2. **Filter Pattern**: The filter executable requires a pattern argument. Example direct usage:
   ```bash
   /Users/nikunjagarwal/Desktop/uiuc_mcs/CS425/rainstorm/task_executable/filter/filter "ERROR"
   ```
   
   To use it with RainStorm, create a wrapper script:
   ```bash
   #!/bin/bash
   /Users/nikunjagarwal/Desktop/uiuc_mcs/CS425/rainstorm/task_executable/filter/filter "ERROR" "$@"
   ```
   
   Then use the wrapper script as the executable path in the RainStorm command.

3. **Stage Numbering**: 
   - Stage 0: Source stage (reads from HyDFS)
   - Stages 1 to N: Processing stages (use the provided executables)
   - Final stage (stage N): Writes to output file

4. **Tuple Format**: All executables expect JSON tuples on stdin and output JSON tuples on stdout. The tuple structure matches the `Tuple` struct in `task.go`.

5. **Comma-Separated Values**: The transform executable assumes the `Value` field contains comma-separated data and extracts the first 3 fields.

## Testing Locally

Before running a full RainStorm job, you can test the executables directly:

```bash
# Test transform
echo '{"ID":"1","Key":"k1","Value":"field1,field2,field3,field4,field5","Timestamp":"2024-01-01T00:00:00Z","BatchID":"","SenderID":"","TaskID":""}' | ./task_executable/transform/transform

# Test filter (with pattern "ERROR")
echo '{"ID":"1","Key":"k1","Value":"This is an ERROR message","Timestamp":"2024-01-01T00:00:00Z","BatchID":"","SenderID":"","TaskID":""}' | ./task_executable/filter/filter "ERROR"
```

