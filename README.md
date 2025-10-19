# MapReduce Distributed Framework

## Overview

This project implements a distributed MapReduce framework inspired by Google's MapReduce paper. The system consists of a coordinator process that manages task distribution and a set of worker processes that execute map and reduce tasks in parallel. This implementation provides fault tolerance through task reassignment when workers fail or time out.
Features

- Distributed Processing: Coordinator-worker architecture for parallel data processing
- Fault Tolerance: Automatic reassignment of tasks after worker failures
- Dynamic Scheduling: Workers pull tasks from the coordinator as they become available
- Atomic Output: Uses temporary files and atomic renaming to ensure output consistency

## Architecture

- Coordinator: Manages the task queue, tracks task status, and handles worker communication
- Workers: Fetch tasks, process data, and report completion to the coordinator
- RPC Interface: Communication between coordinator and workers using Go's RPC mechanism

## Components

- coordinator.go: Manages task distribution, tracking, and failure handling
- worker.go: Implements the worker process that executes map and reduce functions
- rpc.go: Defines the RPC interfaces for coordinator-worker communication
- mrcoordinator.go: Entry point for starting the coordinator process
- mrworker.go: Entry point for starting worker processes

## Usage

Build the MapReduce application:
```
   go build -buildmode=plugin ../mrapps/wc.go  
```

2. Start the coordinator with input files:
```
   go run mrcoordinator.go pg-*.txt
```

3. Start multiple worker processes:
```
   go run mrworker.go wc.so
```
Check output in mr-out-* files after completion.

## Implementation Details

- Map tasks process input files and produce intermediate files sharded by reduce task
- Reduce tasks process intermediate files and produce final output
- Task timeout mechanism detects worker failures and reassigns tasks
- Atomic file operations ensure data consistency during crashes