# Database Sharding: Modulo vs. Consistent Hashing Benchmark

## Overview
This repository benchmarks database migration efficiency when scaling from 4 to 5 database shards. It compares two routing strategies: Modulo Hashing and Consistent Hashing. The system routes 1000 simulated users to MySQL instances, executes data insertion, and measures the record movement and time cost of adding a new node.

## Implementation Details

### 1. Database Infrastructure
The data layer utilizes five separate MySQL 8.0 containers orchestrated via Docker Compose. Each container represents an independent database shard. An initialization script (`init.sql`) automatically provisions two tables on each shard:
* `users_mod`: Stores records routed via Modulo Hashing.
* `users_ch`: Stores records routed via Consistent Hashing.

### 2. Modulo Hashing Routing
Calculates the target node using the modulo operator on the numeric user ID: `userID % nodeCount`. 

**Example:** With 4 nodes, User ID 10 is stored on Node 2 (`10 % 4 = 2`). 
When scaled to 5 nodes, User ID 10 belongs on Node 0 (`10 % 5 = 0`). The record must be migrated. This strategy typically requires moving the majority of records across the entire cluster when the node count changes.

### 3. Consistent Hashing Routing
Maps both the node identifiers and user identifiers to a deterministic 32-bit integer ring using SHA256 hashing. 
* Virtual Nodes: Each physical shard is assigned 100 replicas (virtual nodes) on the hash ring to ensure uniform data distribution.
* Routing Logic: A user ID is hashed to a position on the ring. A binary search locates the first node hash on the ring that is greater than or equal to the user hash.

**Example:**
Imagine a hash ring from 0 to 99. Node A is at 20, Node B is at 60. User X hashes to 40. User X routes to Node B (the next highest node). 
When Node C is added at position 50, User X now routes to Node C. However, User Y, who hashed to 75, still routes to Node A (wrapping around the ring). Only the data strictly falling into Node C's new range is migrated.

### 4. Migration Execution
The Go application handles concurrent migrations using goroutines restricted by a semaphore (limit: 15 concurrent operations). During migration from 4 to 5 nodes, the system compares the old routing destination with the new destination for every user. If a mismatch occurs, it inserts the record into the new shard and deletes it from the old shard.

## Setup Instructions

### Prerequisites
* Docker and Docker Compose
* Go 1.20+

### 1. Environment Configuration
Create a `.env` file in the root directory with the following variables:

```bash
DBUSER=root
DBPASS=secretpassword
DBNAME=sharding_db
DBHOST=localhost
SHARD_PORTS=3301,3302,3303,3304,3305
SHARD1_PORT=3301
SHARD2_PORT=3302
SHARD3_PORT=3303
SHARD4_PORT=3304
SHARD5_PORT=3305
```

### 2. Initialize Database Shards
Start the MySQL containers in detached mode.

```bash
docker-compose up -d
```

Check the logs to ensure all databases are ready to accept connections.

```bash
docker-compose logs -f
```

### 3. Install Go Dependencies
Initialize the module and install the required MySQL driver and environment variable loader.

```bash
go mod init db-sharding-migration-benchmark
go get [github.com/go-sql-driver/mysql](https://github.com/go-sql-driver/mysql)
go get [github.com/joho/godotenv](https://github.com/joho/godotenv)
go mod tidy
```

### 4. Execute Benchmark
Run the main Go application. The application includes retry logic to wait for MySQL initialization.

```bash
go run main.go
```

### 5. Cleanup
To stop and remove the database containers and their volumes.

```bash
docker-compose down -v
```

## Benchmark Output
The execution will yield terminal output similar to the following, demonstrating the efficiency of consistent hashing over modulo hashing during cluster scaling operations.

```text
databases connected
Total Records: 1000
Modulo Hashing Migration (4 to 5 nodes): 800 records moved (80.00%)
Modulo Hashing Migration (4 to 5 nodes): Time taken to move the records: 712.467138ms
Consistent Hashing Migration (4 to 5 nodes): 201 records moved (20.10%)
Consistent Hashing Migration (4 to 5 nodes): Time taken to move the records: 224.251787ms
```